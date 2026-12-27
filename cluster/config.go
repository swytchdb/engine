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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"slices"
	"time"

	"github.com/quic-go/quic-go"
)

// NodeConfig represents a single node in the cluster.
type NodeConfig struct {
	ID           NodeId
	Address      string // QUIC address (host:port)
	Region       string // fallback for callers without a location
	Capabilities []string
	Location     []string
}

func (n NodeConfig) region() string {
	if len(n.Location) != 0 {
		return n.Location[0]
	}

	return n.Region
}

// ClockConfig tunes the clock tick (heartbeat) subsystem. The zero value
// selects all defaults, so existing callers need not populate it.
type ClockConfig struct {
	Interval        time.Duration // tick emission interval (default 1s)
	WindowSize      int           // per-peer measurement window in samples (default 64)
	MissedIntervals int           // ticks a peer may miss before being declared dead (default 3)
	MinTimeout      time.Duration // floor for the adaptive liveness timeout (default 1s)
	MaxTimeout      time.Duration // ceiling for the adaptive liveness timeout (default 10s)

	// DisableAdaptiveInterval turns off the Nyquist self-tuning of the tick
	// interval toward the closest peer's RTT_min (clamped to [10ms, 5s],
	// adjusting at most 2× per adjustment window). Tuning is on by default;
	// Interval is the starting point.
	DisableAdaptiveInterval bool
}

// withDefaults returns the config with zero fields replaced by defaults.
func (c ClockConfig) withDefaults() ClockConfig {
	if c.Interval <= 0 {
		c.Interval = time.Second
	}

	if c.WindowSize <= 0 {
		c.WindowSize = 64
	}

	if c.MissedIntervals <= 0 {
		c.MissedIntervals = 3
	}

	if c.MinTimeout <= 0 {
		c.MinTimeout = time.Second
	}

	if c.MaxTimeout <= 0 {
		c.MaxTimeout = 10 * time.Second
	}

	return c
}

// ClusterConfig holds the full cluster topology.
type ClusterConfig struct {
	// Version is this process's application version. Empty uses cluster.Version.
	Version            string
	NodeID             NodeId        // This node's ID
	Nodes              []NodeConfig  // All nodes including self
	TLSPassphrase      string        // Shared passphrase for deterministic mTLS CA derivation
	ReplicationTimeout time.Duration // Max time to wait for replication ACK (default 5s)
	Clock              ClockConfig   // Clock tick / failure detection tuning
}

// snapshot owns the startup declarations used by the peer manager. In
// particular, a caller reusing a slice cannot change a live peer's region.
func (c *ClusterConfig) snapshot() *ClusterConfig {
	cfg := *c
	cfg.Nodes = slices.Clone(c.Nodes)

	for i := range cfg.Nodes {
		node := &cfg.Nodes[i]
		node.Region = node.region()
		node.Location = slices.Clone(node.Location)
		node.Capabilities = slices.Clone(node.Capabilities)
	}

	return &cfg
}

// Peers returns all nodes except self.
func (c *ClusterConfig) Peers() []NodeConfig {
	peers := make([]NodeConfig, 0, len(c.Nodes))
	for _, n := range c.Nodes {
		if n.ID != c.NodeID {
			peers = append(peers, n)
		}
	}

	return peers
}

// Self returns this node's config, or nil if not found.
func (c *ClusterConfig) Self() *NodeConfig {
	for i := range c.Nodes {
		if c.Nodes[i].ID == c.NodeID {
			return &c.Nodes[i]
		}
	}

	return nil
}

// BuildTLSConfig returns a server-side TLS config for mTLS, derived from
// the shared passphrase. Returns nil, nil if TLSPassphrase is empty (insecure fallback).
func (c *ClusterConfig) BuildTLSConfig() (*tls.Config, error) {
	if c.TLSPassphrase == "" {
		return nil, nil
	}

	src, caPool, err := c.deriveTLS()
	if err != nil {
		return nil, err
	}

	return &tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return src.current()
		},
		ClientCAs:  caPool,
		ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS13,
	}, nil
}

// BuildClientTLSConfig returns a client-side TLS config for mTLS, derived from
// the shared passphrase. Returns nil, nil if TLSPassphrase is empty (insecure fallback).
func (c *ClusterConfig) BuildClientTLSConfig() (*tls.Config, error) {
	if c.TLSPassphrase == "" {
		return nil, nil
	}

	src, caPool, err := c.deriveTLS()
	if err != nil {
		return nil, err
	}

	return &tls.Config{
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return src.current()
		},
		RootCAs:    caPool,
		MinVersion: tls.VersionTLS13,
	}, nil
}

// deriveTLS derives the CA from the passphrase and builds the leafSource
// that mints this node's ephemeral leaf certificates. Returns the source
// and a CA pool.
func (c *ClusterConfig) deriveTLS() (*leafSource, *x509.CertPool, error) {
	caKey, caCert, err := DeriveCAFromPassphrase(c.TLSPassphrase)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to derive cluster CA: %w", err)
	}

	nodeAddr := ""
	if self := c.Self(); self != nil {
		nodeAddr = self.Address
	}

	src, err := newLeafSource(caKey, caCert, nodeAddr)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate cluster leaf cert: %w", err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	return src, pool, nil
}

// clusterQUICConfig returns the shared QUIC config for all cluster connections.
// Tuned for high-throughput small-message notification traffic:
//   - Large connection-level flow control window (256 MB) so thousands of
//     concurrent uni-streams don't bottleneck on the shared connection window.
//   - Small per-stream window (64 KB) since each stream carries one small message.
//   - High stream limits (1M) to avoid stream ID exhaustion under load.
//   - AllowConnectionWindowIncrease always returns true to prevent QUIC from
//     throttling the receive window under sustained load.
func clusterQUICConfig() *quic.Config {
	return &quic.Config{
		MaxIncomingStreams:             1_000_000,
		MaxIncomingUniStreams:          1_000_000,
		KeepAlivePeriod:                10 * time.Second,
		InitialStreamReceiveWindow:     64 * 1024,         // 64 KB per stream (small messages)
		MaxStreamReceiveWindow:         1 * 1024 * 1024,   // 1 MB per stream max
		InitialConnectionReceiveWindow: 64 * 1024 * 1024,  // 64 MB connection window
		MaxConnectionReceiveWindow:     256 * 1024 * 1024, // 256 MB connection window max
		AllowConnectionWindowIncrease: func(conn *quic.Conn, delta uint64) bool {
			return true // always allow — LAN traffic, receiver is never the bottleneck
		},
	}
}

// TopologyDiff describes changes between two cluster configurations.
type TopologyDiff struct {
	Added   []NodeConfig // Peers in new but not old
	Removed []NodeConfig // Peers in old but not new
	Changed []NodeConfig // Peers whose address or region changed
}

// DiffTopology computes the difference between two cluster configurations.
// Either old or updated may be nil (treated as empty).
func DiffTopology(old, updated *ClusterConfig) TopologyDiff {
	var diff TopologyDiff

	oldPeers := old.peersByID()
	newPeers := updated.peersByID()

	// Classify each new peer in one pass.
	for id, n := range newPeers {
		o, exists := oldPeers[id]
		if !exists {
			diff.Added = append(diff.Added, n)
		} else if o.Address != n.Address || o.region() != n.region() {
			diff.Changed = append(diff.Changed, n)
		}
	}

	// Removed: in old but not new
	for id, o := range oldPeers {
		if _, exists := newPeers[id]; !exists {
			diff.Removed = append(diff.Removed, o)
		}
	}

	return diff
}

func (c *ClusterConfig) peersByID() map[NodeId]NodeConfig {
	if c == nil {
		return nil
	}

	peers := make(map[NodeId]NodeConfig, len(c.Nodes))
	for _, node := range c.Nodes {
		if node.ID != c.NodeID {
			peers[node.ID] = node
		}
	}

	return peers
}
