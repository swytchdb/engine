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

package beacon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/swytchdb/engine/cluster"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

// RuntimeConfig describes what a swytch process needs to join a
// cluster. Every transport (redis, sql, anything future) hands the
// same config to NewRuntime and receives back a live engine +
// PeerManager + beacon. Transport-specific wiring (subscription
// callbacks in redis, ORM dialect hooks in sql) stays in the
// transport package.
type RuntimeConfig struct {
	// DataDir enables the engine's disk tier for retained causal history.
	DataDir string
	// ForceStart allows recovery after an unclean shutdown.
	ForceStart bool
	// MemoryLimit caps effects-engine memory at a fixed byte count.
	// Mutually exclusive with MemoryLimitPercent — set one or the
	// other. Forwarded to effects.EngineConfig.
	MemoryLimit int64

	// MemoryLimitPercent, when non-zero, expresses the memory limit
	// as a fraction (0,1] of the memory available to this process
	// (cgroup limit or system RAM). Forwarded to
	// effects.EngineConfig where the cache re-evaluates each tick so
	// the cache tracks live changes in the available budget. Mutually
	// exclusive with MemoryLimit.
	MemoryLimitPercent float64

	// ClusterPassphrase enables cluster mode. Empty → single-node
	// engine, no peer manager, no beacon. Non-empty → full cluster
	// bootstrap. Must match across every node in the cluster.
	ClusterPassphrase string

	// ConnectionSecret enables Swytch Cloud durability and is self-contained
	// cluster identity: the mTLS passphrase derives from it (so it is
	// mutually exclusive with ClusterPassphrase) and peer discovery uses the
	// cloud membership roster (so JoinAddr must be empty). Used once during
	// NewRuntime to derive keys, then dropped.
	ConnectionSecret string

	// JoinAddr is the DNS name the beacon resolves to find peers at
	// startup. Empty is fine in solo mode; for a real cluster point
	// it at a name that resolves to every peer's cluster-port IP.
	JoinAddr string

	// CompressValues makes this node store data values zstd-compressed inside
	// the effects it emits (--compress). Write-side only; peers with any
	// setting read them via the per-effect compression arm.
	CompressValues bool

	// ClusterPort is the QUIC port used for cluster traffic. 0 =
	// no default; the caller is responsible for supplying a non-zero
	// value when ClusterPassphrase is set.
	ClusterPort int

	// AdvertiseAddr is the <host>:<port> this node advertises to
	// peers. Empty triggers auto-detection via DetectAdvertiseAddr.
	AdvertiseAddr string

	// Capabilities are frontend-defined names advertised by this member.
	Capabilities []string
	// Location is the ordered fault-domain path. Its first component is the
	// replication region. Nil defaults to ["earth"].
	Location []string

	// AsyncJoin makes NewRuntime return as soon as the local engine and
	// peer manager (QUIC listener) are up, running the beacon's blocking
	// join — DNS discovery, symmetric-peer wait, membership convergence —
	// in a background goroutine instead of before returning. The node
	// serves immediately in solo mode and converges with peers as they
	// become reachable.
	//
	// This trades the default's join-before-serve guarantee for
	// availability: a caller that accepts writes before the background
	// join completes may commit solo and replicate late. Enable it only
	// where that is acceptable — e.g. the Caddy TLS-storage module, whose
	// writes are LWW cert state, and whose Provision must return promptly
	// so it does not stall the whole server's startup (and time out under
	// systemd) when a peer is unreachable. Transports that must not serve
	// against a synthetic topology (SQL/redis serializable paths) leave it
	// false.
	AsyncJoin bool

	// Embedder durability seams, installed before the beacon starts so no emit
	// or remote arrival races their wiring. They are how an embedder brings its
	// own durable store (e.g. the cloud dataplane's internal S3): OnLocalEffect
	// sees locally published heads, CloudReader answers read-misses with a
	// tip frontier, CDNFetcher joins the blob-fetch race, and OnKeyDataAdded
	// wakes data consumers. Membership uses the separate index-change observer.
	// Mutually exclusive with ConnectionSecret, which wires Swytch
	// Cloud through these same seams internally. All optional.
	OnLocalEffect  func(offset effects.Tip, eff *pb.Effect)
	OnKeyDataAdded func(key string)
	CloudReader    effects.CloudReader
	CDNFetcher     cluster.CDNFetcher

	// Logger — optional, defaults to slog.Default().
	Logger *slog.Logger
}

// Runtime is the handle callers keep for the lifetime of the process.
// Fields are exported so transport code can wire additional
// notifications onto the engine (e.g. redis subscription callbacks).
type Runtime struct {
	ingress     *cluster.EngineEffectHandler
	Engine      *effects.Engine
	PeerManager *cluster.PeerManager
	Beacon      *Beacon
	CloudSync   *cluster.CloudSync

	// joinCancel/joinWG track an in-flight AsyncJoin goroutine so Stop can
	// cancel it and wait for it to return before tearing down the peer
	// manager and engine it touches. Both are zero-valued (nil / empty)
	// when AsyncJoin is false, making Stop's drain a no-op.
	joinCancel context.CancelFunc
	joinWG     sync.WaitGroup
	safety     *safetyWatcher // standalone runtime has no membership beacon
}

// NewRuntime builds and starts the engine. If cfg.ClusterPassphrase
// is empty the returned Runtime is single-node: just the engine,
// ready to serve local reads/writes. If it's set, the method
// additionally stands up the PeerManager, wires anti-entropy, and
// starts the beacon for DNS-based peer discovery.
//
// Callers should Stop the Runtime on shutdown. Transport code that
// adds its own callbacks via Engine.OnKeyDataAdded etc. is
// responsible for unwiring those — Stop only tears down what
// NewRuntime built.
func NewRuntime(ctx context.Context, cfg RuntimeConfig) (_ *Runtime, err error) {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	engine, err := effects.OpenEngine(ctx, effects.EngineConfig{
		BuildVersion:       cluster.Version,
		DataDir:            cfg.DataDir,
		ForceStart:         cfg.ForceStart,
		NodeID:             pb.NewNodeID(),
		Capabilities:       cfg.Capabilities,
		Location:           cfg.Location,
		DefaultMode:        effects.SafeMode,
		MemoryLimit:        cfg.MemoryLimit,
		MemoryLimitPercent: cfg.MemoryLimitPercent,
		CompressValues:     cfg.CompressValues,
	})
	if err != nil {
		return nil, err
	}

	log.Info("effects engine initialized", "node_id", engine.NodeID())

	// Startup transfers each resource to rt as it is acquired. Failed startup
	// uses the same teardown order as normal shutdown, including safety watchers.
	rt := &Runtime{Engine: engine}

	defer func() {
		if err != nil {
			err = errors.Join(err, rt.Stop())
		}
	}()

	// The connection secret is derive-and-drop: everything needed later comes
	// from these two derivations, and no config copy retains the master.
	passphrase := cfg.ClusterPassphrase
	if cfg.ConnectionSecret != "" {
		if cfg.ClusterPassphrase != "" {
			return nil, fmt.Errorf("ConnectionSecret is exclusive with ClusterPassphrase: the mTLS passphrase derives from the secret")
		}

		if cfg.OnLocalEffect != nil || cfg.CloudReader != nil || cfg.CDNFetcher != nil {
			return nil, fmt.Errorf("ConnectionSecret is exclusive with the embedder durability seams")
		}

		passphrase = cluster.DeriveClusterPassphrase(cfg.ConnectionSecret)

		rt.CloudSync, err = cluster.NewCloudSync(engine, cfg.ConnectionSecret)
		if err != nil {
			return nil, err
		}

		cfg.ConnectionSecret = ""
	}

	// Embedder seams go in before anything can emit or arrive, so their
	// installation can never race a live goroutine.
	if cfg.OnLocalEffect != nil {
		engine.SetOnLocalEffect(cfg.OnLocalEffect)
	}

	if cfg.OnKeyDataAdded != nil {
		engine.OnKeyDataAdded = cfg.OnKeyDataAdded
	}

	if cfg.CloudReader != nil {
		engine.SetCloudReader(cfg.CloudReader)
	}

	// Single-node mode: done.
	if passphrase == "" {
		rt.safety = newSafetyWatcher(engine)
		if err := rt.safety.start(ctx); err != nil {
			return nil, err
		}

		log.Debug("no cluster passphrase, running single-node")
		log.Info(fmt.Sprintf("operating in effect mode v%d", engine.EffectMode()))

		return rt, nil
	}

	if cfg.ClusterPort == 0 {
		return nil, fmt.Errorf("cluster mode requires a non-zero ClusterPort")
	}

	// Figure out what address we tell peers to dial us on. Auto-detect
	// before PeerManager starts so the TLS leaf cert embeds the right
	// IP SAN (not 0.0.0.0).
	advertise := cfg.AdvertiseAddr
	if advertise == "" {
		detected, err := DetectAdvertiseAddr(cfg.JoinAddr, cfg.ClusterPort)
		if err != nil {
			log.Warn("failed to auto-detect advertise address, using 0.0.0.0", "error", err)

			advertise = fmt.Sprintf("0.0.0.0:%d", cfg.ClusterPort)
		} else {
			advertise = detected
			log.Info("auto-detected advertise address", "addr", advertise)
		}
	}

	peerCfg := &cluster.ClusterConfig{
		NodeID: engine.NodeID(),
		Nodes: []cluster.NodeConfig{
			{
				ID:           engine.NodeID(),
				Address:      advertise,
				Region:       engine.Region(),
				Capabilities: engine.Capabilities(),
				Location:     engine.Location(),
			},
		},
		TLSPassphrase: passphrase,
	}

	rt.ingress = cluster.NewEngineEffectHandler(engine)
	pm, err := cluster.NewPeerManager(peerCfg, rt.ingress, cluster.NewEngineLogReader(engine.EffectCache()))
	if err != nil {
		return nil, fmt.Errorf("failed to create peer manager: %w", err)
	}

	rt.PeerManager = pm
	// Key filters ride the peer connections: our filter is advertised at
	// connection establishment, and a peer counts as "holds everything"
	// until its filter arrives.
	pm.SetKeyFilterProvider(engine)

	engine.SetBroadcaster(pm)

	peerCtx := ctx
	if engine.Durable() {
		// A shutdown signal cancels the caller before Stop can checkpoint.
		// PeerManager.Stop owns transport cancellation for durable participants.
		peerCtx = context.WithoutCancel(ctx)
	}
	if err := pm.Start(peerCtx); err != nil {
		return nil, fmt.Errorf("failed to start peer manager: %w", err)
	}

	if rt.CloudSync != nil {
		if err := rt.CloudSync.Start(); err != nil {
			return nil, err
		}
		// Recursive dep fetches now race the CDN against peers, so effects no
		// live peer holds are recoverable from cloud durability.
		pm.SetCDNFetcher(rt.CloudSync)
		// Read-miss backstop: a key evicted from every live peer may still live
		// in Cloud. The engine asks Cloud for its frontier and rehydrates before
		// treating the read as a miss (tiered storage).
		engine.SetCloudReader(rt.CloudSync)
	}

	if cfg.CDNFetcher != nil {
		pm.SetCDNFetcher(cfg.CDNFetcher)
	}

	// When a peer rejoins, all subscribed keys need a fresh bootstrap.
	// Engine also uses the peer-health RTT data to pick serialization
	// mode, so wire that alongside.
	if ht := pm.HealthTable(); ht != nil {
		ht.OnPeerRecovered = func(peerID cluster.NodeId) {
			engine.ReconvergeAllKeys()
		}
		engine.SetRTTProvider(ht)
	}

	engine.StartAntiEntropy(3 * time.Second)

	// Beacon: peer discovery (DNS or cloud) + dynamic membership.
	b := New(Config{
		JoinAddr:      cfg.JoinAddr,
		ClusterPort:   cfg.ClusterPort,
		AdvertiseAddr: advertise,
		NodeID:        engine.NodeID(),
		Passphrase:    passphrase,
		Cloud:         rt.CloudSync,
	}, engine, pm)
	rt.Beacon = b

	if cfg.AsyncJoin {
		// Local engine + QUIC listener are already up; run the blocking
		// join in the background so callers (e.g. Caddy's Provision) return
		// promptly and serve solo until peers converge. joinCtx lets Stop
		// abort an in-flight join; joinWG lets it wait for the goroutine to
		// return before closing the peer manager / engine the join uses.
		joinCtx, joinCancel := context.WithCancel(ctx)
		rt.joinCancel = joinCancel
		rt.joinWG.Go(func() {
			if err := b.Start(joinCtx); err != nil {
				log.Warn("cluster join did not complete; serving solo, will converge in background", "error", err)

				return
			}

			if err := b.startSafety(joinCtx); err != nil {
				log.Warn("post-bootstrap safety configuration failed", "error", err)
			}
		})
	} else {
		if err := b.Start(ctx); err != nil {
			return nil, fmt.Errorf("failed to start beacon: %w", err)
		}

		if err := b.startSafety(ctx); err != nil {
			return nil, err
		}
	}

	log.Info("cluster runtime ready",
		"node_id", engine.NodeID(),
		"cluster_port", cfg.ClusterPort,
		"advertise", advertise,
		"join", cfg.JoinAddr,
	)
	log.Info(fmt.Sprintf("operating in effect mode v%d", engine.EffectMode()))

	return rt, nil
}

// Stop drains replication before checkpointing. Durable nodes can still
// acquire and serve history until the final checkpoint attempt completes.
func (r *Runtime) Stop() error { return r.stop(false) }

// Leave permanently relinquishes membership and closes this runtime. A retired
// data directory cannot be reopened as a member. Use Stop for a restart.
func (r *Runtime) Leave() error { return r.stop(true) }

func (r *Runtime) stop(leave bool) error {
	started := time.Now()

	var departure error
	// Drain an in-flight AsyncJoin first: b.Start touches the peer manager
	// and engine, so it must fully return before we tear those down. No-op
	// when AsyncJoin was false (joinCancel nil, joinWG empty).
	if r.joinCancel != nil {
		r.joinCancel()
	}

	r.joinWG.Wait()

	if r.safety != nil {
		r.safety.stop()
	}

	if r.Beacon != nil {
		departure = r.Beacon.stop(leave)
		r.Beacon = nil
	}

	disconnect := func() {
		if r.CloudSync != nil {
			r.CloudSync.Stop()
			r.CloudSync = nil
		}
		if r.PeerManager != nil {
			r.PeerManager.Stop()
			r.PeerManager = nil
		}
	}
	if r.Engine == nil {
		disconnect()
		return departure
	}
	durable, id := r.Engine.Durable(), r.Engine.NodeID()
	var err error
	if durable {
		if r.ingress != nil {
			r.ingress.Quiesce()
		}
		slog.Info("replication quiesced", "node_id", id, "leave", leave, "elapsed", time.Since(started), "error", departure)
		err = r.Engine.CloseWithDisconnect(disconnect)
	} else {
		disconnect()
		err = r.Engine.Close()
	}
	if durable {
		slog.Info("durable shutdown finished", "node_id", id, "elapsed", time.Since(started), "ok", err == nil && departure == nil)
	}

	r.Engine = nil

	if err != nil {
		return errors.Join(departure, fmt.Errorf("close engine: %w", err))
	}

	return departure
}

// SetForwardHandler wires the transport's ForwardHandler into the
// peer manager so serialization-mode forwarding can dispatch
// cross-node commands back into the transport for execution. Safe to
// call on a single-node Runtime — a no-op in that case.
func (r *Runtime) SetForwardHandler(h cluster.ForwardHandler) {
	if r.PeerManager != nil {
		r.PeerManager.SetForwardHandler(h)
	}
}
