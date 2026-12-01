//
//  MQTTClient.swift
//  CaffeineHA
//
//  Created by Remy Sharp in 2025.
//

import Foundation
import Network
import OSLog

/// A minimal MQTT 3.1.1 client built on `NWConnection`.
///
/// The scope is deliberately small — everything Caffeine needs to appear in
/// Home Assistant through MQTT discovery, and nothing more. Publishes are QoS 0
/// with an optional retain flag, subscriptions are QoS 0, and the only session
/// feature used is the last will, which lets Home Assistant mark the entity
/// unavailable when this Mac drops off the network.
///
/// All callbacks are delivered on the client's own serial queue, so observers
/// that touch UI must hop to the main actor themselves.
final class MQTTClient {
    // MARK: - Types

    enum Status: Equatable {
        case disconnected
        case connecting
        case connected
        case failed(String)
    }

    struct Message {
        let topic: String
        let payload: Data
        let retain: Bool

        init(topic: String, payload: Data, retain: Bool = false) {
            self.topic = topic
            self.payload = payload
            self.retain = retain
        }

        init(topic: String, string: String, retain: Bool = false) {
            self.init(topic: topic, payload: Data(string.utf8), retain: retain)
        }
    }

    struct Configuration {
        var host: String
        var port: UInt16 = 1883
        var useTLS = false
        var username: String?
        var password: String?
        var clientID: String
        /// Seconds between pings. The broker drops the session after 1.5x this.
        var keepAlive: UInt16 = 60
        /// Published by the broker on our behalf if the connection dies.
        var will: Message?
    }

    private enum PacketType: UInt8 {
        case connect = 1
        case connack = 2
        case publish = 3
        case puback = 4
        case subscribe = 8
        case suback = 9
        case pingreq = 12
        case pingresp = 13
        case disconnect = 14
    }

    // MARK: - Callbacks

    /// Called once the broker has accepted the connection.
    var onConnect: (() -> Void)?
    /// Called for every inbound PUBLISH, with its topic and payload.
    var onMessage: ((String, Data) -> Void)?
    /// Called whenever `status` changes.
    var onStatusChange: ((Status) -> Void)?

    // MARK: - Private Properties

    private let configuration: Configuration
    private let queue = DispatchQueue(label: "net.domzilla.caffeine.mqtt")
    private let logger = Logger(subsystem: "net.domzilla.caffeine", category: "MQTT")

    private var connection: NWConnection?
    private var isConnectionReady = false
    private var receiveBuffer: [UInt8] = []
    private var pingTimer: DispatchSourceTimer?
    private var reconnectTimer: DispatchSourceTimer?
    private var subscriptions: Set<String> = []
    private var nextPacketIdentifier: UInt16 = 1
    private var reconnectAttempts = 0
    private var isStopped = true
    private var lastInboundPacket = Date.distantPast

    private var status: Status = .disconnected {
        didSet {
            guard self.status != oldValue else { return }
            self.onStatusChange?(self.status)
        }
    }

    // MARK: - Initialization

    init(configuration: Configuration) {
        self.configuration = configuration
    }

    deinit {
        self.connection?.forceCancel()
        self.pingTimer?.cancel()
        self.reconnectTimer?.cancel()
    }

    // MARK: - Public Methods

    /// Connects, and keeps reconnecting with backoff until `stop()` is called.
    func start() {
        self.queue.async {
            guard self.isStopped else { return }
            self.isStopped = false
            self.reconnectAttempts = 0
            self.openConnection()
        }
    }

    /// Sends DISCONNECT where possible, then tears the connection down for good.
    ///
    /// `completion` runs on the client's queue once every packet already queued
    /// — including the DISCONNECT — has been handed to the network stack.
    func stop(completion: (() -> Void)? = nil) {
        self.queue.async {
            self.isStopped = true
            self.cancelReconnect()
            self.stopPinging()

            let wasConnected = self.status == .connected
            if wasConnected {
                self.write(self.makePacket(type: .disconnect)) {
                    self.finishStop(completion: completion)
                }
                return
            }

            self.finishStop(completion: completion)
        }
    }

    private func finishStop(completion: (() -> Void)?) {
        self.subscriptions.removeAll()
        self.teardownConnection()
        self.status = .disconnected
        completion?()
    }

    /// Publishes at QoS 0. Safe to call while disconnected — the message is
    /// dropped rather than queued, because every topic Caffeine publishes is
    /// retained and republished on connect.
    func publish(_ message: Message) {
        self.queue.async {
            guard self.status == .connected else { return }
            self.write(self.makePublishPacket(message))
        }
    }

    /// Subscribes at QoS 0. The topic is remembered and resubscribed on reconnect.
    func subscribe(to topic: String) {
        self.queue.async {
            self.subscriptions.insert(topic)
            guard self.status == .connected else { return }
            self.write(self.makeSubscribePacket(topic: topic))
        }
    }

    // MARK: - Connection Lifecycle

    private func openConnection() {
        self.teardownConnection()
        self.status = .connecting

        let tcpOptions = NWProtocolTCP.Options()
        tcpOptions.connectionTimeout = 10
        tcpOptions.enableKeepalive = true
        tcpOptions.keepaliveIdle = 30

        let parameters = NWParameters(
            tls: self.configuration.useTLS ? NWProtocolTLS.Options() : nil,
            tcp: tcpOptions
        )

        guard let port = NWEndpoint.Port(rawValue: self.configuration.port) else {
            self.status = .failed(String(localized: "The MQTT port is not valid."))
            return
        }

        let endpoint = NWEndpoint.hostPort(
            host: NWEndpoint.Host(self.configuration.host),
            port: port
        )

        let connection = NWConnection(to: endpoint, using: parameters)
        self.connection = connection

        connection.stateUpdateHandler = { [weak self] state in
            guard let self else { return }

            switch state {
            case .ready:
                self.isConnectionReady = true
                self.receiveBuffer.removeAll()
                self.lastInboundPacket = Date()
                self.write(self.makeConnectPacket())
                self.receiveNext()

            case let .failed(error):
                self.logger.error("Connection failed: \(error.localizedDescription, privacy: .public)")
                self.handleDisconnect(reason: error.localizedDescription)

            case .cancelled:
                break

            case let .waiting(error):
                // Network is unreachable or the host is refusing connections.
                // Drop out and let our own backoff decide when to try again.
                self.logger.notice("Connection waiting: \(error.localizedDescription, privacy: .public)")
                self.handleDisconnect(reason: error.localizedDescription)

            default:
                break
            }
        }

        connection.start(queue: self.queue)
    }

    private func teardownConnection() {
        self.isConnectionReady = false
        self.connection?.stateUpdateHandler = nil
        self.connection?.cancel()
        self.connection = nil
        self.receiveBuffer.removeAll()
    }

    private func handleDisconnect(reason: String?) {
        self.stopPinging()
        self.teardownConnection()

        guard !self.isStopped else {
            self.status = .disconnected
            return
        }

        if let reason {
            self.status = .failed(reason)
        } else {
            self.status = .disconnected
        }

        self.scheduleReconnect()
    }

    private func scheduleReconnect() {
        self.cancelReconnect()

        // 1, 2, 4, 8, 16, 32, capped at 60 seconds.
        let delay = min(pow(2.0, Double(self.reconnectAttempts)), 60.0)
        self.reconnectAttempts += 1

        let timer = DispatchSource.makeTimerSource(queue: self.queue)
        timer.schedule(deadline: .now() + delay)
        timer.setEventHandler { [weak self] in
            guard let self, !self.isStopped else { return }
            self.openConnection()
        }
        timer.resume()
        self.reconnectTimer = timer
    }

    private func cancelReconnect() {
        self.reconnectTimer?.cancel()
        self.reconnectTimer = nil
    }

    // MARK: - Keep Alive

    private func startPinging() {
        self.stopPinging()

        let interval = Double(self.configuration.keepAlive) / 2.0
        let timer = DispatchSource.makeTimerSource(queue: self.queue)
        timer.schedule(deadline: .now() + interval, repeating: interval)
        timer.setEventHandler { [weak self] in
            guard let self, self.status == .connected else { return }

            // Nothing from the broker for two whole keep-alive periods means
            // the socket is up but the session is gone. Start over.
            let silence = Date().timeIntervalSince(self.lastInboundPacket)
            if silence > Double(self.configuration.keepAlive) * 2.0 {
                self.logger.notice("No response from broker, reconnecting")
                self.handleDisconnect(reason: nil)
                return
            }

            self.write(self.makePacket(type: .pingreq))
        }
        timer.resume()
        self.pingTimer = timer
    }

    private func stopPinging() {
        self.pingTimer?.cancel()
        self.pingTimer = nil
    }

    // MARK: - Reading

    private func receiveNext() {
        self.connection?.receive(minimumIncompleteLength: 1, maximumLength: 65536) { [weak self] data, _, isComplete, error in
            guard let self else { return }

            if let error {
                self.handleDisconnect(reason: error.localizedDescription)
                return
            }

            if let data, !data.isEmpty {
                self.lastInboundPacket = Date()
                self.receiveBuffer.append(contentsOf: data)
                self.drainReceiveBuffer()
            }

            if isComplete {
                self.handleDisconnect(reason: nil)
                return
            }

            // `handleDisconnect` clears `connection`, so this stops the loop
            // rather than reading from a socket we have given up on.
            if self.connection != nil {
                self.receiveNext()
            }
        }
    }

    /// Pulls every complete packet out of the buffer, leaving any partial tail.
    private func drainReceiveBuffer() {
        while true {
            guard self.receiveBuffer.count >= 2 else { return }

            guard let length = Self.decodeRemainingLength(self.receiveBuffer, from: 1) else {
                // Either not enough bytes yet, or a malformed header.
                if self.receiveBuffer.count > 5 {
                    self.handleDisconnect(reason: "Malformed packet from broker")
                }
                return
            }

            let headerSize = 1 + length.byteCount
            let total = headerSize + length.value
            guard self.receiveBuffer.count >= total else { return }

            let header = self.receiveBuffer[0]
            let body = Array(self.receiveBuffer[headerSize ..< total])
            self.receiveBuffer.removeFirst(total)

            self.handlePacket(header: header, body: body)
        }
    }

    private func handlePacket(header: UInt8, body: [UInt8]) {
        guard let type = PacketType(rawValue: header >> 4) else { return }

        switch type {
        case .connack:
            self.handleConnack(body: body)

        case .publish:
            self.handlePublish(header: header, body: body)

        case .pingresp, .suback, .puback:
            break

        default:
            break
        }
    }

    private func handleConnack(body: [UInt8]) {
        guard body.count >= 2 else {
            self.handleDisconnect(reason: "Truncated CONNACK")
            return
        }

        let returnCode = body[1]
        guard returnCode == 0 else {
            let reason = Self.connackMessage(for: returnCode)
            self.logger.error("Broker refused connection: \(reason, privacy: .public)")

            // Bad credentials or an unacceptable client ID will not fix
            // themselves, so stop rather than hammering the broker.
            if returnCode == 4 || returnCode == 5 {
                self.isStopped = true
                self.teardownConnection()
                self.status = .failed(reason)
            } else {
                self.handleDisconnect(reason: reason)
            }
            return
        }

        self.reconnectAttempts = 0
        self.status = .connected
        self.startPinging()

        for topic in self.subscriptions {
            self.write(self.makeSubscribePacket(topic: topic))
        }

        self.onConnect?()
    }

    private func handlePublish(header: UInt8, body: [UInt8]) {
        let qos = (header >> 1) & 0x03

        guard let topic = Self.decodeString(body, at: 0) else { return }
        var offset = topic.byteCount

        var packetIdentifier: UInt16?
        if qos > 0 {
            guard body.count >= offset + 2 else { return }
            packetIdentifier = (UInt16(body[offset]) << 8) | UInt16(body[offset + 1])
            offset += 2
        }

        let payload = Data(body[offset...])

        // QoS 1 needs acknowledging even though we only ever subscribe at QoS 0,
        // because a broker may deliver a queued message at its original QoS.
        if qos == 1, let packetIdentifier {
            var ack: [UInt8] = []
            ack.append(UInt8(packetIdentifier >> 8))
            ack.append(UInt8(packetIdentifier & 0xFF))
            self.write(self.makePacket(type: .puback, body: ack))
        }

        self.onMessage?(topic.value, payload)
    }

    // MARK: - Writing

    private func write(_ packet: Data, completion: (() -> Void)? = nil) {
        guard let connection, self.isConnectionReady else {
            completion?()
            return
        }

        connection.send(content: packet, completion: .contentProcessed { [weak self] error in
            defer { completion?() }
            guard let self, let error else { return }
            self.handleDisconnect(reason: error.localizedDescription)
        })
    }

    // MARK: - Packet Construction

    private func makePacket(type: PacketType, flags: UInt8 = 0, body: [UInt8] = []) -> Data {
        var packet = Data()
        packet.append((type.rawValue << 4) | flags)
        packet.append(contentsOf: Self.encodeRemainingLength(body.count))
        packet.append(contentsOf: body)
        return packet
    }

    private func makeConnectPacket() -> Data {
        var flags: UInt8 = 0x02 // clean session

        if let will = configuration.will {
            flags |= 0x04
            if will.retain {
                flags |= 0x20
            }
        }
        if self.configuration.username != nil {
            flags |= 0x80
        }
        if self.configuration.password != nil {
            flags |= 0x40
        }

        var body: [UInt8] = []
        body.append(contentsOf: Self.encodeString("MQTT"))
        body.append(4) // protocol level 4 == MQTT 3.1.1
        body.append(flags)
        body.append(UInt8(self.configuration.keepAlive >> 8))
        body.append(UInt8(self.configuration.keepAlive & 0xFF))

        body.append(contentsOf: Self.encodeString(self.configuration.clientID))

        if let will = configuration.will {
            body.append(contentsOf: Self.encodeString(will.topic))
            body.append(contentsOf: Self.encodeData(will.payload))
        }
        if let username = configuration.username {
            body.append(contentsOf: Self.encodeString(username))
        }
        if let password = configuration.password {
            body.append(contentsOf: Self.encodeString(password))
        }

        return self.makePacket(type: .connect, body: body)
    }

    private func makePublishPacket(_ message: Message) -> Data {
        var body: [UInt8] = []
        body.append(contentsOf: Self.encodeString(message.topic))
        body.append(contentsOf: message.payload)

        return self.makePacket(
            type: .publish,
            flags: message.retain ? 0x01 : 0x00,
            body: body
        )
    }

    private func makeSubscribePacket(topic: String) -> Data {
        let identifier = self.takePacketIdentifier()

        var body: [UInt8] = []
        body.append(UInt8(identifier >> 8))
        body.append(UInt8(identifier & 0xFF))
        body.append(contentsOf: Self.encodeString(topic))
        body.append(0) // requested QoS

        // Bit 1 of the SUBSCRIBE header is reserved and must be set.
        return self.makePacket(type: .subscribe, flags: 0x02, body: body)
    }

    private func takePacketIdentifier() -> UInt16 {
        let identifier = self.nextPacketIdentifier
        self.nextPacketIdentifier = identifier == UInt16.max ? 1 : identifier + 1
        return identifier
    }

    // MARK: - Wire Format

    private static func encodeRemainingLength(_ length: Int) -> [UInt8] {
        var remaining = length
        var bytes: [UInt8] = []

        repeat {
            var byte = UInt8(remaining % 128)
            remaining /= 128
            if remaining > 0 {
                byte |= 0x80
            }
            bytes.append(byte)
        } while remaining > 0

        return bytes
    }

    private static func decodeRemainingLength(
        _ bytes: [UInt8],
        from start: Int
    ) -> (value: Int, byteCount: Int)? {
        var value = 0
        var multiplier = 1
        var index = start

        while index < bytes.count {
            let byte = bytes[index]
            value += Int(byte & 0x7F) * multiplier
            index += 1

            if byte & 0x80 == 0 {
                return (value, index - start)
            }

            multiplier *= 128
            if multiplier > 128 * 128 * 128 {
                return nil // more than four bytes is a protocol violation
            }
        }

        return nil // incomplete
    }

    private static func encodeData(_ data: Data) -> [UInt8] {
        var bytes: [UInt8] = []
        bytes.append(UInt8(data.count >> 8))
        bytes.append(UInt8(data.count & 0xFF))
        bytes.append(contentsOf: data)
        return bytes
    }

    private static func encodeString(_ string: String) -> [UInt8] {
        return self.encodeData(Data(string.utf8))
    }

    private static func decodeString(
        _ bytes: [UInt8],
        at offset: Int
    ) -> (value: String, byteCount: Int)? {
        guard bytes.count >= offset + 2 else { return nil }

        let length = (Int(bytes[offset]) << 8) | Int(bytes[offset + 1])
        let start = offset + 2
        guard bytes.count >= start + length else { return nil }

        let value = String(decoding: bytes[start ..< start + length], as: UTF8.self)
        return (value, 2 + length)
    }

    private static func connackMessage(for returnCode: UInt8) -> String {
        switch returnCode {
        case 1:
            return String(localized: "The broker rejected the MQTT protocol version.")
        case 2:
            return String(localized: "The broker rejected the client identifier.")
        case 3:
            return String(localized: "The MQTT broker is unavailable.")
        case 4:
            return String(localized: "The MQTT user name or password is wrong.")
        case 5:
            return String(localized: "The MQTT user is not authorised to connect.")
        default:
            return String(localized: "The MQTT broker refused the connection.")
        }
    }
}
