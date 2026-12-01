//
//  HomeAssistantView.swift
//  CaffeineHA
//
//  Created by Remy Sharp in 2025.
//

import SwiftUI

/// Settings for the MQTT connection that exposes Caffeine to Home Assistant.
struct HomeAssistantView: View {
    @ObservedObject var viewModel: CaffeineViewModel
    @ObservedObject var bridge: HomeAssistantBridge

    @AppStorage(PreferenceKeys.homeAssistantEnabled) private var isEnabled = false
    @AppStorage(PreferenceKeys.mqttHost) private var host = ""
    @AppStorage(PreferenceKeys.mqttPort) private var port = 1883
    @AppStorage(PreferenceKeys.mqttUseTLS) private var useTLS = false
    @AppStorage(PreferenceKeys.mqttUsername) private var username = ""
    @AppStorage(PreferenceKeys.mqttBaseTopic) private var baseTopic = HomeAssistantBridge.defaultBaseTopic

    @State private var password = ""

    init(viewModel: CaffeineViewModel) {
        self.viewModel = viewModel
        self.bridge = viewModel.homeAssistant
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 0) {
            Toggle("Expose Caffeine to Home Assistant", isOn: self.$isEnabled)
                .font(.system(size: 13, weight: .semibold))
                .accessibilityIdentifier("HomeAssistantView.enabledToggle")
                .onChange(of: self.isEnabled) { _, _ in
                    self.apply()
                }

            Text(
                "Caffeine connects to your MQTT broker and announces itself. Nothing needs setting up in Home Assistant — the switch appears on its own."
            )
            .font(.system(size: 11))
            .foregroundColor(.secondary)
            .fixedSize(horizontal: false, vertical: true)
            .padding(.leading, 20)
            .padding(.top, 2)

            Divider()
                .padding(.vertical, 14)
                .accessibilityHidden(true)

            Grid(alignment: .leadingFirstTextBaseline, horizontalSpacing: 8, verticalSpacing: 10) {
                GridRow {
                    Text("Broker:")
                        .gridColumnAlignment(.trailing)

                    HStack(spacing: 6) {
                        TextField("homeassistant.local", text: self.$host)
                            .accessibilityIdentifier("HomeAssistantView.hostField")

                        Text("Port:")

                        TextField("", value: self.$port, format: .number.grouping(.never))
                            .frame(width: 60)
                            .accessibilityIdentifier("HomeAssistantView.portField")
                    }
                }

                GridRow {
                    Text("User name:")
                    TextField("", text: self.$username)
                        .accessibilityIdentifier("HomeAssistantView.usernameField")
                }

                GridRow {
                    Text("Password:")
                    SecureField("", text: self.$password)
                        .accessibilityIdentifier("HomeAssistantView.passwordField")
                }

                GridRow {
                    Text("Topic prefix:")
                    TextField(HomeAssistantBridge.defaultBaseTopic, text: self.$baseTopic)
                        .accessibilityIdentifier("HomeAssistantView.baseTopicField")
                }

                GridRow {
                    Color.clear
                        .frame(height: 0)

                    Toggle("Use TLS", isOn: self.$useTLS)
                        .accessibilityIdentifier("HomeAssistantView.tlsToggle")
                }
            }
            .font(.system(size: 13))
            .disabled(!self.isEnabled)

            Divider()
                .padding(.vertical, 14)
                .accessibilityHidden(true)

            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Circle()
                    .fill(self.statusColor)
                    .frame(width: 8, height: 8)
                    .accessibilityHidden(true)

                Text(self.statusDescription)
                    .font(.system(size: 11))
                    .foregroundColor(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityIdentifier("HomeAssistantView.statusLabel")

                Spacer()
            }

            Text(self.entityDescription)
                .font(.system(size: 11))
                .foregroundColor(.secondary)
                .padding(.top, 6)
                .fixedSize(horizontal: false, vertical: true)

            Spacer()
                .frame(height: 20)

            HStack {
                Spacer()

                Button(String(localized: "Apply")) {
                    self.apply()
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.large)
                .keyboardShortcut(.defaultAction)
                .accessibilityIdentifier("HomeAssistantView.applyButton")
            }
            .padding(.bottom, 20)
        }
        .padding(.horizontal, 20)
        .padding(.top, 20)
        .frame(width: 460)
        .fixedSize(horizontal: false, vertical: true)
        .onAppear {
            self.password = KeychainStore.password() ?? ""
        }
    }

    // MARK: - Private

    private var statusColor: Color {
        switch self.bridge.status {
        case .connected:
            return .green
        case .connecting:
            return .orange
        case .failed:
            return .red
        case .disabled, .notConfigured:
            return .secondary
        }
    }

    private var statusDescription: String {
        switch self.bridge.status {
        case .disabled:
            return String(localized: "Not connected.")
        case .notConfigured:
            return String(localized: "Enter the address of your MQTT broker.")
        case .connecting:
            return String(localized: "Connecting…")
        case .connected:
            return String(localized: "Connected.")
        case let .failed(reason):
            return reason
        }
    }

    private var entityDescription: String {
        String(
            format: String(localized: "Appears in Home Assistant as a switch named “%@”."),
            HomeAssistantBridge.deviceName
        )
    }

    private func apply() {
        KeychainStore.setPassword(self.password)
        self.viewModel.reloadHomeAssistant()
    }
}

#Preview {
    HomeAssistantView(viewModel: CaffeineViewModel())
        .environment(\.locale, .init(identifier: "en"))
}
