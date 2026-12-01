//
//  KeychainStore.swift
//  CaffeineHA
//
//  Created by Remy Sharp in 2025.
//

import Foundation
import Security

/// Stores the MQTT password in the login keychain rather than in `UserDefaults`,
/// which is world-readable for any process running as this user.
enum KeychainStore {
    private static let service = "net.domzilla.caffeine.mqtt"
    private static let account = "mqtt-password"

    /// The stored password, or `nil` if none has been saved.
    static func password() -> String? {
        var query = self.baseQuery()
        query[kSecReturnData as String] = true
        query[kSecMatchLimit as String] = kSecMatchLimitOne

        var item: CFTypeRef?
        let result = SecItemCopyMatching(query as CFDictionary, &item)
        guard
            result == errSecSuccess,
            let data = item as? Data,
            let password = String(data: data, encoding: .utf8)
        else {
            return nil
        }

        return password
    }

    /// Saves the password, or removes it when passed `nil` or an empty string.
    @discardableResult
    static func setPassword(_ password: String?) -> Bool {
        guard let password, !password.isEmpty else {
            let result = SecItemDelete(self.baseQuery() as CFDictionary)
            return result == errSecSuccess || result == errSecItemNotFound
        }

        let data = Data(password.utf8)
        let update = SecItemUpdate(
            self.baseQuery() as CFDictionary,
            [kSecValueData as String: data] as CFDictionary
        )

        if update == errSecSuccess {
            return true
        }

        guard update == errSecItemNotFound else {
            return false
        }

        var attributes = self.baseQuery()
        attributes[kSecValueData as String] = data
        return SecItemAdd(attributes as CFDictionary, nil) == errSecSuccess
    }

    private static func baseQuery() -> [String: Any] {
        [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: self.service,
            kSecAttrAccount as String: self.account,
        ]
    }
}
