package cluster

import (
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/modules/cloud"
)

// Preserve the existing cluster API for Beacon and embedders.
type CloudSync = cloud.CloudSync

const (
	CloudEndpoint        = cloud.CloudEndpoint
	CloudCDNEndpoint     = cloud.CloudCDNEndpoint
	cloudBackstopTimeout = cloud.BackstopTimeout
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
