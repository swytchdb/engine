/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package cluster

import (
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/cloud"
)

// Preserve the existing cluster API for Beacon and embedders.
type CloudSync = cloud.CloudSync

const (
	CloudEndpoint    = cloud.CloudEndpoint
	CloudCDNEndpoint = cloud.CloudCDNEndpoint
)

func NewCloudSync(engine *effects.Engine, connectionSecret string) (*CloudSync, error) {
	return cloud.New(engine, connectionSecret, Version)
}

func GenerateConnectionSecret() (string, error) { return cloud.GenerateConnectionSecret() }

func DeriveCloudSecret(connectionSecret string) string {
	return cloud.DeriveCloudSecret(connectionSecret)
}

func DeriveAuthKey(cloudSecret string) string { return cloud.DeriveAuthKey(cloudSecret) }

func DeriveAuthKeyBytes(cloudSecret string) []byte { return cloud.DeriveAuthKeyBytes(cloudSecret) }

func CloudFolder(authKey []byte) string { return cloud.CloudFolder(authKey) }

func CloudKeyName(keyNameKey, key []byte) []byte { return cloud.CloudKeyName(keyNameKey, key) }

func DeriveKeyNameKey(connectionSecret string) []byte {
	return cloud.DeriveKeyNameKey(connectionSecret)
}

func DeriveEncryptionKey(connectionSecret string) []byte {
	return cloud.DeriveEncryptionKey(connectionSecret)
}

func DeriveClusterPassphrase(connectionSecret string) string {
	return cloud.DeriveClusterPassphrase(connectionSecret)
}
