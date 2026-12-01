//
//  HomeAssistantBridge.swift
//  CaffeineHA
//
//  Created by Remy Sharp in 2025.
//

import Foundation
import OSLog

/// Exposes Caffeine to Home Assistant as an MQTT switch.
///
/// Home Assistant cannot reach into a Mac — the companion app has no inbound
/// command path on macOS — so Caffeine is the client. It connects out to the
/// broker, announces itself through MQTT discovery and listens on its own
/// command topic. Nothing needs configuring in Home Assistant: discovery
/// creates the entity, and the last will marks it unavailable when this Mac
/// sleeps or drops off the network.
@MainActor
final class HomeAssistantBridge: ObservableObject {
    // MARK: - Types

    enum Status: Equatable {
        case disabled
        case notConfigured
        case connecting
        case connected
        case failed(String)
    }

    struct Settings {
        var isEnabled = false
        var host = ""
        var port: UInt16 = 1883
        var useTLS = false
        var username = ""
        var baseTopic = HomeAssistantBridge.defaultBaseTopic

        var isConfigured: Bool {
            !self.host.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty && !self.baseTopic.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        }
    }

    // MARK: - Constants

    static let defaultBaseTopic = "caffeine"

    /// Home Assistant's own default. Changing it there is rare enough that it is
    /// not worth a preference; the broker's birth topic follows the same prefix.
    private static let discoveryPrefix = "homeassistant"

    // MARK: - Published Properties

    @Published private(set) var status: Status = .disabled

    // MARK: - Public Properties

    /// Called when Home Assistant asks for a state change. The bridge does not
    /// assume the request was honoured — it reports whatever state it is given
    /// through `publish(isActive:)`.
    var onCommand: ((Bool) -> Void)?

    // MARK: - Private Properties

    private let logger = Logger(subsystem: "net.domzilla.caffeine", category: "HomeAssistant")

    private var client: MQTTClient?
    private var settings = Settings()
    private var isActive = false

    // MARK: - Initialization

    init() {
        self.settings = Self.loadSettings()
    }

    // MARK: - Public Methods

    /// Starts, restarts or stops the connection to match the saved settings.
    /// Safe to call repeatedly; call it after changing any preference.
    func reload() {
        // Tear down first, so the "offline" message goes to the topic the old
        // settings were using rather than the new one.
        self.disconnect(publishingOffline: true)
        self.settings = Self.loadSettings()

        guard self.settings.isEnabled else {
            self.status = .disabled
            return
        }

        guard self.settings.isConfigured else {
            self.status = .notConfigured
            return
        }

        self.connect()
    }

    /// Mirrors Caffeine's state to Home Assistant.
    func publish(isActive: Bool) {
        self.isActive = isActive
        self.client?.publish(MQTTClient.Message(
            topic: self.stateTopic,
            string: isActive ? Self.payloadOn : Self.payloadOff,
            retain: true
        ))
    }

    /// Publishes `offline` and disconnects, blocking briefly so the packets get
    /// out before the process exits. For use from `applicationWillTerminate`.
    func shutdown() {
        guard let client else { return }

        client.publish(MQTTClient.Message(
            topic: self.availabilityTopic,
            string: Self.payloadNotAvailable,
            retain: true
        ))

        let finished = DispatchSemaphore(value: 0)
        client.stop { finished.signal() }
        _ = finished.wait(timeout: .now() + 0.5)

        self.client = nil
        self.status = .disabled
    }

    // MARK: - Private Methods

    private func connect() {
        let configuration = MQTTClient.Configuration(
            host: self.settings.host.trimmingCharacters(in: .whitespacesAndNewlines),
            port: self.settings.port,
            useTLS: self.settings.useTLS,
            username: self.settings.username.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : self.settings.username.trimmingCharacters(in: .whitespacesAndNewlines),
            password: KeychainStore.password(),
            clientID: "caffeine-\(Self.deviceIdentifier)",
            keepAlive: 60,
            will: MQTTClient.Message(
                topic: self.availabilityTopic,
                string: Self.payloadNotAvailable,
                retain: true
            )
        )

        let client = MQTTClient(configuration: configuration)

        client.onStatusChange = { [weak self, weak client] status in
            Task { @MainActor in
                guard let self, let client, self.client === client else { return }
                self.handleClientStatus(status)
            }
        }

        client.onConnect = { [weak self, weak client] in
            Task { @MainActor in
                guard let self, let client, self.client === client else { return }
                self.announce()
            }
        }

        client.onMessage = { [weak self, weak client] topic, payload in
            Task { @MainActor in
                guard let self, let client, self.client === client else { return }
                self.handleMessage(topic: topic, payload: payload)
            }
        }

        self.client = client
        self.status = .connecting

        client.subscribe(to: self.commandTopic)
        client.subscribe(to: Self.birthTopic)
        client.start()
    }

    private func disconnect(publishingOffline: Bool) {
        guard let client else { return }

        if publishingOffline {
            client.publish(MQTTClient.Message(
                topic: self.availabilityTopic,
                string: Self.payloadNotAvailable,
                retain: true
            ))
        }

        client.stop()
        self.client = nil
    }

    private func handleClientStatus(_ status: MQTTClient.Status) {
        switch status {
        case .disconnected:
            // Reaching here means the live client dropped, and it retries on its
            // own — a deliberate teardown detaches the callback first.
            self.status = .connecting

        case .connecting:
            self.status = .connecting

        case .connected:
            self.status = .connected

        case let .failed(reason):
            self.status = .failed(reason)
        }
    }

    /// Publishes the discovery config, availability and current state.
    ///
    /// Everything is retained so the entity survives a broker restart, and it is
    /// all republished whenever Home Assistant announces itself on the birth
    /// topic, which is what the MQTT discovery docs recommend.
    private func announce() {
        guard let client else { return }

        client.publish(MQTTClient.Message(
            topic: self.availabilityTopic,
            string: Self.payloadAvailable,
            retain: true
        ))

        if let discovery = self.discoveryPayload() {
            client.publish(MQTTClient.Message(
                topic: self.discoveryTopic,
                payload: discovery,
                retain: true
            ))
        } else {
            self.logger.error("Could not encode the discovery payload")
        }

        self.publish(isActive: self.isActive)
    }

    private func handleMessage(topic: String, payload: Data) {
        let value = String(decoding: payload, as: UTF8.self)

        switch topic {
        case self.commandTopic:
            switch value {
            case Self.payloadOn:
                self.onCommand?(true)
            case Self.payloadOff:
                self.onCommand?(false)
            default:
                self.logger.notice("Ignoring unknown command payload")
            }

        case Self.birthTopic:
            // Home Assistant has restarted and forgotten every discovered
            // entity with a unique ID, so say who we are again.
            if value == Self.payloadAvailable {
                self.announce()
            }

        default:
            break
        }
    }

    private func discoveryPayload() -> Data? {
        let uniqueID = Self.uniqueIdentifier

        let configuration: [String: Any] = [
            // `null` marks this as the device's main feature, so the entity
            // takes the device's name rather than being "Caffeine Caffeine".
            "name": NSNull(),
            "unique_id": uniqueID,
            "command_topic": self.commandTopic,
            "state_topic": self.stateTopic,
            "availability_topic": self.availabilityTopic,
            "payload_on": Self.payloadOn,
            "payload_off": Self.payloadOff,
            "payload_available": Self.payloadAvailable,
            "payload_not_available": Self.payloadNotAvailable,
            "optimistic": false,
            "qos": 0,
            "retain": false,
            "icon": "mdi:coffee",
            "device": [
                "identifiers": [uniqueID],
                "name": Self.deviceName,
                "manufacturer": "Domzilla",
                "model": "Caffeine",
                "sw_version": Self.applicationVersion,
            ],
            "origin": [
                "name": "Caffeine",
                "sw_version": Self.applicationVersion,
                "support_url": "https://github.caffeine-app.net",
            ],
        ]

        return try? JSONSerialization.data(withJSONObject: configuration)
    }

    // MARK: - Topics

    private var topicRoot: String {
        "\(self.settings.baseTopic.trimmingCharacters(in: .whitespacesAndNewlines))/\(Self.deviceIdentifier)"
    }

    private var stateTopic: String { "\(self.topicRoot)/state" }
    private var commandTopic: String { "\(self.topicRoot)/set" }
    private var availabilityTopic: String { "\(self.topicRoot)/availability" }

    private var discoveryTopic: String {
        "\(Self.discoveryPrefix)/switch/\(Self.uniqueIdentifier)/config"
    }

    private static let birthTopic = "\(HomeAssistantBridge.discoveryPrefix)/status"

    // MARK: - Payloads

    private static let payloadOn = "ON"
    private static let payloadOff = "OFF"
    private static let payloadAvailable = "online"
    private static let payloadNotAvailable = "offline"

    // MARK: - Identity

    /// A stable per-install identifier. Generated once and kept in preferences
    /// rather than derived from the computer name, so renaming the Mac does not
    /// orphan the entity in Home Assistant.
    static var deviceIdentifier: String {
        if let existing = UserDefaults.standard.string(forKey: PreferenceKeys.homeAssistantDeviceID),
           !existing.isEmpty
        {
            return existing
        }

        let identifier = UUID().uuidString
            .replacingOccurrences(of: "-", with: "")
            .prefix(12)
            .lowercased()

        UserDefaults.standard.set(String(identifier), forKey: PreferenceKeys.homeAssistantDeviceID)
        return String(identifier)
    }

    /// Discovery object IDs and unique IDs may only use `[a-zA-Z0-9_-]`.
    static var uniqueIdentifier: String {
        "caffeine_\(self.deviceIdentifier)"
    }

    static var deviceName: String {
        guard let computerName = Host.current().localizedName, !computerName.isEmpty else {
            return "Caffeine"
        }

        return "Caffeine (\(computerName))"
    }

    private static var applicationVersion: String {
        Bundle.main.object(forInfoDictionaryKey: "CFBundleShortVersionString") as? String ?? "0"
    }

    // MARK: - Settings

    static func loadSettings() -> Settings {
        let defaults = UserDefaults.standard
        let port = defaults.integer(forKey: PreferenceKeys.mqttPort)
        let baseTopic = defaults.string(forKey: PreferenceKeys.mqttBaseTopic) ?? ""

        return Settings(
            isEnabled: defaults.bool(forKey: PreferenceKeys.homeAssistantEnabled),
            host: defaults.string(forKey: PreferenceKeys.mqttHost) ?? "",
            port: port > 0 && port <= Int(UInt16.max) ? UInt16(port) : 1883,
            useTLS: defaults.bool(forKey: PreferenceKeys.mqttUseTLS),
            username: defaults.string(forKey: PreferenceKeys.mqttUsername) ?? "",
            baseTopic: baseTopic.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? self.defaultBaseTopic : baseTopic
        )
    }
}
