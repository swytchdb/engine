package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/proto"
)

// Count the same payload at each holder for both protocols: serialized
// frontier replies and effect wire bytes, excluding transport framing.
type bootstrapEndpoint struct {
	*EngineEffectHandler
	*EngineLogReader

	afterCapture func(*pb.NackNotify)
	beforeNotify func(*pb.OffsetNotify)
	interrupt    atomic.Bool
	legacy       bool
	replyBytes   atomic.Int64
	records      atomic.Int64
	snapshots    atomic.Int64
}

func (h *bootstrapEndpoint) HandleSubscriptionInternal(key string, n *pb.OffsetNotify) (*pb.NackNotify, error) {
	reply, err := h.EngineEffectHandler.HandleSubscriptionInternal(key, n)
	if err == nil {
		h.replyBytes.Add(int64(proto.Size(reply)))

		if h.afterCapture != nil {
			h.afterCapture(reply)
		}
	}

	return reply, err
}

func (h *bootstrapEndpoint) HandleOffsetNotify(n *pb.OffsetNotify) ([]*pb.NackNotify, error) {
	if h.beforeNotify != nil {
		h.beforeNotify(n)
	}

	replies, err := h.EngineEffectHandler.HandleOffsetNotify(n)
	for _, reply := range replies {
		h.replyBytes.Add(int64(proto.Size(reply)))
	}

	return replies, err
}

func (h *bootstrapEndpoint) ReadAncestry(key string, root effects.Tip, send func(*pb.AncestryResponse) error) error {
	return h.readFrontier(key, []effects.Tip{root}, nil, send)
}

func (h *bootstrapEndpoint) readFrontier(key string, roots, acquired []effects.Tip, send func(*pb.AncestryResponse) error) error {
	return h.EngineLogReader.readFrontier(key, roots, acquired, func(resp *pb.AncestryResponse) error {
		h.replyBytes.Add(int64(len(resp.GetEffectData())))

		if len(resp.GetEffectData()) > 0 {
			h.records.Add(1)
		}

		if err := send(resp); err != nil {
			return err
		}

		if h.interrupt.Swap(false) {
			return fmt.Errorf("interrupted after one record")
		}

		return nil
	})
}

// Delay the request and response at the RPC boundary. Every request still
// traverses real loopback QUIC, including the complete ancestry stream.
type bootstrapLink struct {
	*PeerManager

	offline                                 NodeId
	failNextFetch                           atomic.Bool
	beforeFetch                             func()
	beforeEnrollment                        func(NodeId, bool)
	rtts                                    map[NodeId]time.Duration
	probes, enrollments, providers, fetches atomic.Int64
}

type bootstrapRTT struct {
	*PeerHealthTable

	latency map[NodeId]time.Duration
}

func (r bootstrapRTT) GetRTT(peer NodeId) time.Duration { return r.latency[peer] }

func (b *bootstrapLink) halfRTT(peer NodeId) time.Duration {
	return b.rtts[peer] / 2
}

func (b *bootstrapLink) ReplicateTo(n *pb.OffsetNotify, data []byte, peer NodeId) ([]*pb.NackNotify, error) {
	b.probes.Add(1)

	if b.offline == peer {
		return nil, ErrPeerUnavailable
	}

	time.Sleep(b.halfRTT(peer))
	defer time.Sleep(b.halfRTT(peer))

	return b.PeerManager.ReplicateTo(n, data, peer)
}

func (b *bootstrapLink) SubscribeAncestry(key string, n *pb.OffsetNotify, peer NodeId, history bool,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) (*pb.NackNotify, error) {
	if b.beforeEnrollment != nil {
		b.beforeEnrollment(peer, history)
	}

	b.enrollments.Add(1)

	if b.offline == peer {
		return nil, ErrPeerUnavailable
	}

	if history {
		b.providers.Add(1)
	}

	time.Sleep(b.halfRTT(peer))
	defer time.Sleep(b.halfRTT(peer))

	return b.PeerManager.SubscribeAncestry(key, n, peer, history, have, receive)
}

func (b *bootstrapLink) FetchAncestry(ctx context.Context, key string, root effects.Tip, peers []NodeId,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) error {
	return b.FetchMissingAncestry(ctx, key, root, peers, nil, have, receive)
}

func (b *bootstrapLink) FetchMissingAncestry(ctx context.Context, key string, root effects.Tip, peers []NodeId, acquired []effects.Tip,
	have func(effects.Tip) bool, receive func(effects.Tip, []byte, bool) error,
) error {
	b.fetches.Add(1)

	if b.failNextFetch.Swap(false) {
		return ErrPeerUnavailable
	}

	if b.beforeFetch != nil {
		b.beforeFetch()
	}

	if len(peers) > 0 {
		time.Sleep(b.halfRTT(peers[0]))
		defer time.Sleep(b.halfRTT(peers[0]))
	}

	return b.PeerManager.FetchMissingAncestry(ctx, key, root, peers, acquired, have, receive)
}

type legacyBootstrapLink struct {
	effects.Broadcaster
	effects.AncestryFetcher
}

type bootstrapNode struct {
	*effects.Engine

	server *bootstrapEndpoint
	link   *bootstrapLink
}

func bootstrapNodes(t testing.TB, count int, mode effects.SafetyMode) []*bootstrapNode {
	t.Helper()

	nodes := make([]*bootstrapNode, count)
	for i := range nodes {
		nodes[i] = newBootstrapNode(t, effects.EngineConfig{DefaultMode: mode})
	}

	return nodes
}

func newBootstrapNode(t testing.TB, cfg effects.EngineConfig) *bootstrapNode {
	t.Helper()

	e := effects.NewEngine(cfg)

	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	h := &bootstrapEndpoint{EngineEffectHandler: NewEngineEffectHandler(e), EngineLogReader: NewEngineLogReader(e.EffectCache())}
	e.SetOnLocalEffect(func(_ effects.Tip, effect *pb.Effect) {
		if effect.GetSnapshot().GetState() != nil {
			h.snapshots.Add(1)
		}
	})

	return &bootstrapNode{Engine: e, server: h, link: &bootstrapLink{}}
}

func connectBootstrapNodes(t testing.TB, nodes []*bootstrapNode, legacy bool) {
	t.Helper()

	ids := make([]NodeId, len(nodes))
	handlers := make([]EffectHandler, len(nodes))

	readers := make([]LogReader, len(nodes))
	for i, node := range nodes {
		ids[i], handlers[i], readers[i] = node.NodeID(), node.server, node.server
		if node.server.legacy {
			handlers[i] = struct{ EffectHandler }{node.server}
		}
	}

	startConfiguredNNodeCluster(t, handlers, readers, func(i int, pm *PeerManager) {
		link := nodes[i].link
		link.PeerManager = pm

		if legacy {
			nodes[i].SetBroadcaster(legacyBootstrapLink{link, link})
		} else {
			nodes[i].SetBroadcaster(link)
		}
	}, ids...)

	for _, node := range nodes {
		if node.link.rtts != nil {
			node.SetRTTProvider(bootstrapRTT{node.link.HealthTable(), node.link.rtts})
		}
	}
}

func (n *bootstrapNode) increment(t testing.TB, key string, delta int64, txn bool) {
	t.Helper()
	n.incrementInternal(t, keytrie.LogicalAddress(key), delta, txn)
}

func (n *bootstrapNode) incrementInternal(t testing.TB, address string, delta int64, txn bool) {
	t.Helper()

	c := n.NewContext()
	defer c.Abort()

	if txn {
		c.BeginTx()
	}

	if err := c.Emit(bootstrapIncrement(address, delta)); err != nil {
		t.Fatal(err)
	}

	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
}

func bootstrapIncrement(address string, delta int64) *pb.Effect {
	return &pb.Effect{Key: []byte(keytrie.WireKey(address)), IKey: []byte(address), Kind: &pb.Effect_Data{Data: &pb.DataEffect{
		Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_ADDITIVE_INT, Collection: pb.CollectionKind_SCALAR,
		Value: &pb.DataEffect_IntVal{IntVal: delta},
	}}}
}

// Use published effects to give A and B an identical base, before C connects.
func seedBootstrapKey(t testing.TB, a, b *bootstrapNode, key string) {
	t.Helper()

	notification := func(n *bootstrapNode) *pb.OffsetNotify {
		t.Helper()

		c := n.NewContext()
		defer c.Abort()

		tips, err := c.Observe(key)
		if err != nil || len(tips) != 1 {
			t.Fatalf("seed frontier %v, error %v", tips, err)
		}

		eff, ok := n.EffectCache().Get(tips[0])
		if !ok {
			t.Fatal("seed effect missing")
		}

		data, err := n.EffectCache().MarshalEffect(eff)
		if err != nil {
			t.Fatal(err)
		}

		return effects.BuildOffsetNotify(n.NodeID(), tips[0], eff, data, nil)
	}

	first, second := notification(a), notification(b)
	if _, err := a.HandleRemote(second); err != nil {
		t.Fatal(err)
	}

	if _, err := b.HandleRemote(first); err != nil {
		t.Fatal(err)
	}

	a.increment(t, key, 1, false)

	if _, err := b.HandleRemote(notification(a)); err != nil {
		t.Fatal(err)
	}
}

func (n *bootstrapNode) assertValue(t testing.TB, key string, want int64) {
	t.Helper()

	state, _, _, err := n.GetSnapshot(key)
	if err != nil || state.GetScalar().GetIntVal() != want {
		t.Fatalf("%q value %v, want %d, error %v", key, state.GetScalar(), want, err)
	}
}

func (n *bootstrapNode) traffic() [4]int64 {
	return [4]int64{n.link.enrollments.Load(), n.link.providers.Load(), n.link.probes.Load(), n.link.fetches.Load()}
}

func TestSubscriptionOneProvider(t *testing.T) {
	for _, mode := range []effects.SafetyMode{effects.SafeMode, effects.UnsafeMode} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, mode)
			a, b, c := nodes[0], nodes[1], nodes[2]
			key := "counter\x00a"
			seedBootstrapKey(t, a, b, key)
			connectBootstrapNodes(t, nodes, false)

			if err := c.Subscribe(key); err != nil {
				t.Fatal(err)
			}

			c.assertValue(t, key, 1)

			if got := c.traffic(); got != [4]int64{2, 1, 0, 0} {
				t.Fatalf("enrollments, providers, legacy probes, fetches = %v", got)
			}

			if (a.server.records.Load() == 0) == (b.server.records.Load() == 0) {
				t.Fatalf("expected one history source, records A=%d B=%d", a.server.records.Load(), b.server.records.Load())
			}

			for _, holder := range []*bootstrapNode{a, b} {
				if !slices.Contains(holder.PeerSubscribersInternal(keytrie.LogicalAddress(key)), c.NodeID()) {
					t.Fatalf("holder %d missed enrollment", holder.NodeID())
				}
			}

			if err := c.Subscribe("empty"); err != nil {
				t.Fatal(err)
			}

			if peers := c.PeerSubscribersInternal(keytrie.LogicalAddress("empty")); len(peers) != 0 {
				t.Fatalf("non-holders became subscribers: %v", peers)
			}

			if got := c.traffic(); got != [4]int64{4, 2, 0, 0} {
				t.Fatalf("unexpected empty-key acquisition %v", got)
			}
		})
	}
}

// Each sample measures one cold Observe followed by a join of the same
// subscription. Wait for discovery before starting the next key so pipelining
// cannot improve the latency distribution. ns/op includes the join.
func BenchmarkSubscriptionBootstrap(b *testing.B) {
	for _, rtt := range []time.Duration{0, 5 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond} {
		for _, path := range []string{"legacy", "handoff"} {
			b.Run(fmt.Sprintf("%s/RTT=%dms", path, rtt.Milliseconds()), func(b *testing.B) {
				benchmarkSubscription(b, path == "legacy", rtt, rtt)
			})
		}
	}
}

func BenchmarkSubscriptionAsymmetric(b *testing.B) {
	for _, slow := range []time.Duration{20 * time.Millisecond, 80 * time.Millisecond} {
		b.Run(fmt.Sprintf("2ms-%dms", slow.Milliseconds()), func(b *testing.B) {
			benchmarkSubscription(b, false, 2*time.Millisecond, slow)
		})
	}
}

func benchmarkSubscription(b *testing.B, legacy bool, near, far time.Duration) {
	nodes := bootstrapNodes(b, 3, effects.UnsafeMode)
	a, other, c := nodes[0], nodes[1], nodes[2]
	c.link.rtts = map[NodeId]time.Duration{a.NodeID(): near, other.NodeID(): far}

	keys := make([]string, b.N)
	for i := range keys {
		keys[i] = fmt.Sprintf("inode:%08x", i)
		seedBootstrapKey(b, a, other, keys[i])
	}

	connectBootstrapNodes(b, nodes, legacy)

	times := make([]time.Duration, b.N)
	full := make([]time.Duration, b.N)
	b.ResetTimer()

	for i, key := range keys {
		start := time.Now()

		if err := observeBootstrap(c, key); err != nil {
			b.Fatal(err)
		}

		times[i] = time.Since(start)

		if err := c.Subscribe(key); err != nil {
			b.Fatal(err)
		}

		full[i] = time.Since(start)
	}

	b.StopTimer()

	cold := c.traffic()
	for _, key := range keys {
		if err := observeBootstrap(c, key); err != nil {
			b.Fatal(err)
		}

		c.assertValue(b, key, 1)
	}

	if warm := c.traffic(); warm != cold {
		b.Fatalf("warm reads generated traffic: %v -> %v", cold, warm)
	}

	if !legacy && cold != [4]int64{2 * int64(b.N), int64(b.N), 0, 0} {
		b.Fatalf("discovery repeated: %v across %d keys", cold, b.N)
	}

	if near < far && other.server.records.Load() != 0 {
		b.Fatal("far peer sent history")
	}

	slices.Sort(times)
	slices.Sort(full)

	for _, p := range []int{50, 95, 99} {
		i := (p*b.N+99)/100 - 1
		b.ReportMetric(float64(times[i])/float64(time.Millisecond), fmt.Sprintf("p%d-ms", p))
		b.ReportMetric(float64(full[i])/float64(time.Millisecond), fmt.Sprintf("full-p%d-ms", p))
	}

	for i, metric := range []string{"enrollments", "providers", "legacy-probes", "fetches"} {
		b.ReportMetric(float64(cold[i])/float64(b.N), metric+"/key")
	}

	b.ReportMetric(float64(a.server.replyBytes.Load())/float64(b.N), "A-bytes/key")
	b.ReportMetric(float64(other.server.replyBytes.Load())/float64(b.N), "B-bytes/key")
	b.ReportMetric(float64(a.server.records.Load()+other.server.records.Load())/float64(b.N), "records/key")
	b.ReportMetric(float64(a.DiskReads()+other.DiskReads()+c.DiskReads())/float64(b.N), "disk-reads/key")
	b.ReportMetric(float64(a.server.snapshots.Load()+other.server.snapshots.Load()+c.server.snapshots.Load())/float64(b.N), "compactions/key")
}

func awaitBootstrap[T any](t *testing.T, ch <-chan T) T {
	t.Helper()

	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for bootstrap event")

		var zero T

		return zero
	}
}

func (n *bootstrapNode) awaitValue(t *testing.T, key string, want int64) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		state, _, _, err := n.GetSnapshot(key)
		if err == nil && state.GetScalar().GetIntVal() == want {
			return
		}

		time.Sleep(time.Millisecond)
	}

	n.assertValue(t, key, want)
}

// Freeze both replies after capture. A write published now cannot be in
// either reply. C must receive it through ordinary replication without ever
// writing to the key or relying on anti-entropy.
func TestSubscriptionHandoffConcurrentWrite(t *testing.T) {
	for _, txn := range []bool{false, true} {
		t.Run(fmt.Sprintf("transaction=%t", txn), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, effects.SafeMode)
			a, b, c := nodes[0], nodes[1], nodes[2]
			key := "during-enrollment"
			seedBootstrapKey(t, a, b, key)

			captured := make(chan struct{}, 2)
			holdReplies := make(chan struct{})

			releaseReplies := sync.OnceFunc(func() { close(holdReplies) })
			defer releaseReplies()

			for _, holder := range []*bootstrapNode{a, b} {
				holder.server.afterCapture = func(_ *pb.NackNotify) {
					captured <- struct{}{}

					<-holdReplies
				}
			}

			inFlight := make(chan struct{}, 1)
			holdWrite := make(chan struct{})

			releaseWrite := sync.OnceFunc(func() { close(holdWrite) })
			defer releaseWrite()

			if !txn {
				c.server.beforeNotify = func(_ *pb.OffsetNotify) {
					select {
					case inFlight <- struct{}{}:
					default:
					}

					<-holdWrite
				}
			}

			connectBootstrapNodes(t, nodes, false)

			const waiters = 8

			done := make(chan error, waiters)
			for range waiters {
				go func() { done <- c.Subscribe(key) }()
			}

			awaitBootstrap(t, captured)
			awaitBootstrap(t, captured)

			select {
			case err := <-done:
				t.Fatalf("premature readiness: %v", err)
			default:
			}

			if txn {
				// Let the new bind reach C before the older streamed base.
				binds := make(chan *pb.TransactionalBindEffect, 1)

				a.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
					if bind := eff.GetTxnBind(); bind != nil {
						binds <- bind
					}
				})
				a.increment(t, key, 2, true)

				bind := awaitBootstrap(t, binds)
				if !slices.Contains(bind.GetSubscribers().GetNodeIds(), uint64(c.NodeID())) {
					t.Fatalf("new bind omitted C: %v", bind.GetSubscribers())
				}
			} else {
				// B acknowledges the write. Keep delivery to C in flight
				// until the initial history has been installed.
				a.increment(t, key, 2, false)
				awaitBootstrap(t, inFlight)
			}

			releaseReplies()

			for range waiters {
				if err := awaitBootstrap(t, done); err != nil {
					t.Fatal(err)
				}
			}

			if got := c.link.enrollments.Load(); got != 2 || c.link.probes.Load() != 0 {
				t.Fatalf("concurrent readers did not share the handoff: %v", c.traffic())
			}

			if !txn {
				c.assertValue(t, key, 1)
			}

			releaseWrite()
			c.awaitValue(t, key, 3)
		})
	}
}

// An independent branch already existed at B before enrollment. This is
// a missing branch at the provider, not a write in the enrollment interval.
func TestSubscriptionIndependentHolderBranch(t *testing.T) {
	nodes := bootstrapNodes(t, 3, effects.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]
	key := "independent"
	seedBootstrapKey(t, a, b, key)
	a.increment(t, key, 2, false)
	b.increment(t, key, 4, false)
	connectBootstrapNodes(t, nodes, false)

	if err := c.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 7)
	// Two original subscriptions, one common write, two independent writes.
	if total := a.server.records.Load() + b.server.records.Load(); total != 5 {
		t.Fatalf("shared base transferred repeatedly: A=%d B=%d", a.server.records.Load(), b.server.records.Load())
	}

	if got := c.traffic(); got != [4]int64{2, 1, 0, 1} {
		t.Fatalf("expected a single additional branch fetch, got %v", got)
	}
}

func (n *bootstrapNode) prefer(holder *bootstrapNode) {
	filter, version := holder.OwnBloomFilterSnapshot()
	n.CachePeerBloomFilter(holder.NodeID(), filter, version)
}

func TestSubscriptionSimultaneousJoins(t *testing.T) {
	nodes := bootstrapNodes(t, 4, effects.SafeMode)
	a, b, c, d := nodes[0], nodes[1], nodes[2], nodes[3]
	key := "shared"
	seedBootstrapKey(t, a, b, key)

	// Both subscribers take responsibility before any announcement reaches
	// a peer. Select different providers using real key advertisements.
	started := make(chan struct{}, 6)
	hold := make(chan struct{})

	release := sync.OnceFunc(func() { close(hold) })
	defer release()

	for i, s := range []*bootstrapNode{c, d} {
		s.prefer(nodes[i])
		s.link.beforeEnrollment = func(peer NodeId, history bool) {
			if history && peer != nodes[i].NodeID() {
				t.Errorf("subscriber %d selected unexpected holder %d", s.NodeID(), peer)
			}

			started <- struct{}{}

			<-hold
		}
	}

	connectBootstrapNodes(t, nodes, false)

	done := make(chan error, 2)

	for _, s := range []*bootstrapNode{c, d} {
		go func() { done <- s.Subscribe(key) }()
	}

	for range 6 {
		awaitBootstrap(t, started)
	}

	release()

	for range 2 {
		if err := awaitBootstrap(t, done); err != nil {
			t.Fatal(err)
		}
	}

	for _, peer := range nodes {
		peer.assertValue(t, key, 1)

		subs := peer.PeerSubscribersInternal(keytrie.LogicalAddress(key))
		for _, other := range nodes {
			if other != peer && !slices.Contains(subs, other.NodeID()) {
				t.Fatalf("subscriber %d absent at %d: %v", other.NodeID(), peer.NodeID(), subs)
			}
		}
	}

	// Later departure must survive acquisition of history containing the
	// original announcement.
	if err := d.UnsubscribeBeforeLeave(keytrie.LogicalAddress(key)); err != nil {
		t.Fatal(err)
	}

	for _, peer := range nodes[:3] {
		if slices.Contains(peer.PeerSubscribersInternal(keytrie.LogicalAddress(key)), d.NodeID()) {
			t.Fatalf("departed subscriber still present at %d", peer.NodeID())
		}
	}
}

func TestSubscriptionInterruptedHistory(t *testing.T) {
	nodes := bootstrapNodes(t, 2, effects.SafeMode)
	a, c := nodes[0], nodes[1]
	key := "interrupted"
	a.increment(t, key, 1, false)
	a.increment(t, key, 2, false)
	a.server.interrupt.Store(true)

	connectBootstrapNodes(t, nodes, false)

	if err := c.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 3)

	if c.link.probes.Load() != 2 || c.link.fetches.Load() == 0 {
		t.Fatalf("partial history incorrectly completed enrollment: %v", c.traffic())
	}
}

// A logical key can have the same wire name as an unrelated internal
// child at B. Its honest positive filter is only a routing hint.
func TestSubscriptionMistakenProvider(t *testing.T) {
	nodes := bootstrapNodes(t, 3, effects.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]
	key := keytrie.InternalKey("mistaken", "child")
	a.increment(t, key, 1, false)
	b.incrementInternal(t, key, 99, false)
	c.prefer(b)
	c.link.beforeEnrollment = func(peer NodeId, history bool) {
		if history && peer != b.NodeID() {
			t.Errorf("expected a false positive at B, chose %d", peer)
		}
	}

	captured, release := holdBootstrapReply(a)
	defer release()

	connectBootstrapNodes(t, nodes, false)

	observed := make(chan error, 1)
	go func() { observed <- observeBootstrap(c, key) }()

	awaitBootstrap(t, captured)

	select {
	case err := <-observed:
		t.Fatalf("NotSubscribed released the caller before A replied: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	release()

	if err := awaitBootstrap(t, observed); err != nil {
		t.Fatal(err)
	}

	if err := c.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 1)

	if c.link.fetches.Load() != 1 {
		t.Fatalf("expected fallback to holder: %v", c.traffic())
	}
}

func TestSubscriptionColdHolderAndRestart(t *testing.T) {
	key := "cold-graph"
	cfg := effects.EngineConfig{DataDir: t.TempDir()}

	source := effects.EngineConfig{DataDir: t.TempDir()}
	if !t.Run("seed", func(t *testing.T) {
		a := newBootstrapNode(t, source)
		a.increment(t, key, 5, true)
	}) {
		return
	}

	if !t.Run("transfer", func(t *testing.T) {
		// Reopen before transfer so the source cannot still have a
		// recently evicted vertex waiting for the governor to reclaim.
		a := newBootstrapNode(t, source)
		c := newBootstrapNode(t, cfg)
		before := a.DiskReads()
		connectBootstrapNodes(t, []*bootstrapNode{a, c}, false)

		if err := c.Subscribe(key); err != nil {
			t.Fatal(err)
		}

		t.Logf("cold source reads=%d records=%d acquisition=%v", a.DiskReads()-before, a.server.records.Load(), c.traffic())
		c.assertValue(t, key, 5)

		if a.DiskReads() == before || c.traffic() != [4]int64{1, 1, 0, 0} {
			t.Fatalf("expected one disk-backed response, disk reads=%d, traffic=%v", a.DiskReads()-before, c.traffic())
		}
	}) {
		return
	}

	// No connected holder exists after restart.
	restarted := newBootstrapNode(t, cfg)
	restarted.assertValue(t, key, 5)
}

func TestSubscriptionUnavailableHolder(t *testing.T) {
	for _, mode := range []effects.SafetyMode{effects.SafeMode, effects.UnsafeMode} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, mode)
			a, b, c := nodes[0], nodes[1], nodes[2]
			key := "partial"
			seedBootstrapKey(t, a, b, key)
			b.increment(t, key, 2, false)
			c.prefer(b)
			c.link.offline = b.NodeID()

			var announcements atomic.Int32

			c.SetOnLocalEffect(func(_ effects.Tip, effect *pb.Effect) {
				if effect.GetSubscription() != nil {
					announcements.Add(1)
				}
			})

			connectBootstrapNodes(t, nodes, false)

			err := c.Subscribe(key)
			if mode == effects.UnsafeMode {
				if err != nil {
					t.Fatal(err)
				}

				c.assertValue(t, key, 1)

				return
			}

			if !errors.Is(err, effects.ErrBootstrapIncomplete) {
				t.Fatalf("missing holder: %v", err)
			}

			before := c.traffic()
			c.assertValue(t, key, 1)

			if err := observeBootstrap(c, key); err != nil {
				t.Fatal(err)
			}

			if got := c.traffic(); got != before {
				t.Fatalf("causal read repeated discovery after a missing holder: %v -> %v", before, got)
			}

			c.link.offline = 0
			if err := c.Subscribe(key); err != nil {
				t.Fatal(err)
			}

			c.assertValue(t, key, 3)

			if announcements.Load() != 1 {
				t.Fatal("resuming discovery minted a second subscription")
			}
		})
	}
}

func TestSubscriptionLegacyHolder(t *testing.T) {
	nodes := bootstrapNodes(t, 3, effects.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]
	key := "legacy"
	seedBootstrapKey(t, a, b, key)
	a.server.legacy = true
	c.prefer(a)
	connectBootstrapNodes(t, nodes, false)

	if err := c.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 1)

	// Only the legacy holder needs its pre-enrollment frontier rechecked.
	if c.link.probes.Load() != 2 || c.link.fetches.Load() != 1 {
		t.Fatalf("expected only legacy enrollment, re-probe and fetch: %v", c.traffic())
	}
}
