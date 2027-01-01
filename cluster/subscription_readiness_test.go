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
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"github.com/swytchdb/engine/modules/policy"
)

// Hold only B's reply after it has accepted the subscription. Arrival at
// B is observable independently from receipt of B's evidence at C.
func holdBootstrapReply(b *bootstrapNode) (<-chan struct{}, func()) {
	captured := make(chan struct{}, 1)
	release := make(chan struct{})
	b.server.afterCapture = func(_ *pb.NackNotify) {
		captured <- struct{}{}

		<-release
	}

	return captured, sync.OnceFunc(func() { close(release) })
}

func observeBootstrap(n *bootstrapNode, key string) error {
	c := n.NewContext()
	defer c.Abort()

	_, err := c.Observe(key)

	return err
}

func readBootstrapTx(n *bootstrapNode, key string, opts effects.ContextOptions, want int64) error {
	c := n.NewContext()
	defer c.Abort()

	c.SetTxnOpts(opts)
	c.BeginTx()

	state, _, err := c.GetSnapshot(key)
	if err != nil {
		return err
	}

	if got := state.GetScalar().GetIntVal(); got != want {
		return fmt.Errorf("transaction read %d, want %d", got, want)
	}

	return nil
}

// The stronger subscriber may have started first. A causal caller joining it
// must still be able to leave with A's checked history. B has an independent
// write which C must eventually receive without any write or repair from C.
func TestSubscriptionCausalReadiness(t *testing.T) {
	for _, strongFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("full-first=%t", strongFirst), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, policy.SafeMode)
			a, b, c := nodes[0], nodes[1], nodes[2]
			key := "causal-readiness"
			seedBootstrapKey(t, a, b, key)
			a.increment(t, key, 2, false)
			b.increment(t, key, 4, false)
			c.prefer(a)
			c.prefer(b)
			c.link.rtts = map[NodeId]time.Duration{a.NodeID(): 2 * time.Millisecond, b.NodeID(): 20 * time.Millisecond}

			captured, release := holdBootstrapReply(b)
			defer release()

			connectBootstrapNodes(t, nodes)

			const readers = 8

			causal := make(chan error, readers)
			full := make(chan error, 1)
			subscribe := func() { full <- c.Subscribe(key) }
			read := func() { causal <- observeBootstrap(c, key) }

			if strongFirst {
				go subscribe()
			} else {
				go read()
			}

			awaitBootstrap(t, captured)

			if strongFirst {
				go read()
			} else {
				go subscribe()
			}

			for range readers - 1 {
				go read()
			}

			for range readers {
				if err := awaitBootstrap(t, causal); err != nil {
					t.Fatal(err)
				}
			}

			c.assertValue(t, key, 3)

			if a.server.records.Load() == 0 || b.server.records.Load() != 0 {
				t.Fatal("nearest holder did not supply the first history")
			}

			go func() { causal <- readBootstrapTx(c, key, effects.ContextWith(effects.MvccViewOff), 3) }()

			if err := awaitBootstrap(t, causal); err != nil {
				t.Fatal(err)
			}

			historical := make(chan error, 1)
			go func() { historical <- readBootstrapTx(c, key, effects.ContextWith(effects.MysqlRepeatableRead...), 7) }()

			select {
			case err := <-full:
				t.Fatalf("explicit subscription finished before B replied: %v", err)
			case err := <-historical:
				t.Fatalf("historical view finished before B replied: %v", err)
			case <-time.After(25 * time.Millisecond):
			}

			if traffic := c.traffic(); traffic != [4]int64{2, 1, 0, 0} {
				t.Fatalf("waiters duplicated discovery: %v", traffic)
			}

			release()

			if err := awaitBootstrap(t, full); err != nil {
				t.Fatal(err)
			}

			if err := awaitBootstrap(t, historical); err != nil {
				t.Fatal(err)
			}

			c.assertValue(t, key, 7)

			if err := observeBootstrap(c, key); err != nil {
				t.Fatal(err)
			}

			if traffic := c.traffic(); traffic != [4]int64{2, 1, 0, 1} {
				t.Fatalf("expected just one late branch fetch, got %v", traffic)
			}
		})
	}
}

// A and B have never exchanged subscriptions. C can stage on A's value,
// then must freeze B as a subscriber if B's late response claims the key.
func TestSubscriptionPrivateStagingAndBind(t *testing.T) {
	nodes := bootstrapNodes(t, 3, policy.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]
	key := "private-staging"
	a.increment(t, key, 1, false)

	if err := b.Subscribe(key); err != nil {
		t.Fatal(err)
	}

	c.prefer(a)

	captured, release := holdBootstrapReply(b)
	defer release()

	binds := make(chan *pb.TransactionalBindEffect, 1)

	c.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
		if bind := eff.GetTxnBind(); bind != nil {
			binds <- bind
		}
	})
	connectBootstrapNodes(t, nodes)

	tx := c.NewContext()
	tx.BeginTx()

	staged := make(chan error, 1)
	go func() { staged <- tx.Emit(bootstrapIncrement(keytrie.LogicalAddress(key), 2)) }()

	awaitBootstrap(t, captured)

	if err := awaitBootstrap(t, staged); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 1)

	if slices.Contains(c.PeerSubscribersInternal(keytrie.LogicalAddress(key)), b.NodeID()) {
		t.Fatal("setup already knew B before its reply")
	}

	committed := make(chan error, 1)
	go func() { committed <- tx.Flush() }()

	select {
	case <-binds:
		t.Fatal("bind published before enrollment finished")
	case err := <-committed:
		t.Fatalf("commit returned before enrollment finished: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	release()

	if err := awaitBootstrap(t, committed); err != nil {
		t.Fatal(err)
	}

	bind := awaitBootstrap(t, binds)
	for _, id := range []NodeId{a.NodeID(), b.NodeID()} {
		if !slices.Contains(bind.GetSubscribers().GetNodeIds(), uint64(id)) {
			t.Fatalf("bind omitted subscriber %d: %v", id, bind.GetSubscribers())
		}
	}

	c.assertValue(t, key, 3)

	if c.link.enrollments.Load() != 2 || c.link.providers.Load() != 1 {
		t.Fatalf("commit repeated discovery: %v", c.traffic())
	}
}

// Both subscribers start with no value. Their only evidence for one another
// is the two brand-new announcements. The existing value lives at A.
func TestSubscriptionSimultaneousColdReaders(t *testing.T) {
	nodes := bootstrapNodes(t, 3, policy.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]

	const key = "simultaneous-cold"
	a.increment(t, key, 1, false)

	started := make(chan struct{}, 4)
	hold := make(chan struct{})

	start := sync.OnceFunc(func() { close(hold) })
	defer start()

	for n, other := range map[*bootstrapNode]*bootstrapNode{b: c, c: b} {
		n.link.rtts = map[NodeId]time.Duration{a.NodeID(): 10 * time.Millisecond, other.NodeID(): time.Millisecond}
		n.link.beforeEnrollment = func(peer NodeId, history bool) {
			if history && peer != other.NodeID() {
				t.Errorf("expected cross-enrollment, chose %d", peer)
			}

			started <- struct{}{}

			<-hold
		}
	}

	captured := make(chan struct{}, 2)
	pause := make(chan struct{})

	release := sync.OnceFunc(func() { close(pause) })
	defer release()

	a.server.afterCapture = func(_ *pb.NackNotify) {
		captured <- struct{}{}

		<-pause
	}

	connectBootstrapNodes(t, nodes)

	done := make(chan error, 2)

	for _, n := range []*bootstrapNode{b, c} {
		go func() { done <- observeBootstrap(n, key) }()
	}

	for range 4 {
		awaitBootstrap(t, started)
	}

	start()

	for range 2 {
		awaitBootstrap(t, captured)
	}

	select {
	case err := <-done:
		t.Fatalf("subscriptions alone released a cold reader: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	release()

	for range 2 {
		if err := awaitBootstrap(t, done); err != nil {
			t.Fatal(err)
		}
	}

	b.assertValue(t, key, 1)
	c.assertValue(t, key, 1)
}

// The late independent branch is checked against the exact cut used for
// staging. Discovering it must not silently rebase the private transaction.
func TestSubscriptionLateWriteDuringStaging(t *testing.T) {
	nodes := bootstrapNodes(t, 3, policy.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]

	const key = "stale-observation"
	seedBootstrapKey(t, a, b, key)
	b.increment(t, key, 4, false)
	c.prefer(a)

	captured, release := holdBootstrapReply(b)
	defer release()

	connectBootstrapNodes(t, nodes)

	tx := c.NewContext()
	tx.SetTxnOpts(effects.ContextWith(effects.MvccViewOff, effects.EmitReadObservations))
	tx.BeginTx()

	staged := make(chan error, 1)

	go func() {
		state, _, err := tx.GetSnapshot(key)
		if err == nil && state.GetScalar().GetIntVal() != 1 {
			err = fmt.Errorf("read unexpected state %v", state.GetScalar())
		}

		if err == nil {
			err = tx.Emit(bootstrapIncrement(keytrie.LogicalAddress(key), 2))
		}

		staged <- err
	}()

	awaitBootstrap(t, captured)

	if err := awaitBootstrap(t, staged); err != nil {
		t.Fatal(err)
	}

	committed := make(chan error, 1)
	go func() { committed <- tx.Flush() }()

	select {
	case err := <-committed:
		t.Fatalf("admission finished before B replied: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	release()

	if err := awaitBootstrap(t, committed); !errors.Is(err, effects.ErrTxnAborted) {
		t.Fatalf("admitted a write against a stale observation: %v", err)
	}

	c.assertValue(t, key, 5)

	if got := c.traffic(); got != [4]int64{2, 1, 0, 1} {
		t.Fatalf("unexpected traffic %v", got)
	}
}

// A causal write can publish while B's enrollment is still in flight.
// B's late response must merge with the new frontier at C.
func TestSubscriptionCausalWrite(t *testing.T) {
	nodes := bootstrapNodes(t, 3, policy.SafeMode)
	a, b, c := nodes[0], nodes[1], nodes[2]

	const key = "in-flight-causal-write"
	a.increment(t, key, 1, false)
	b.increment(t, key, 4, false)
	c.prefer(a)

	captured, release := holdBootstrapReply(b)
	defer release()

	connectBootstrapNodes(t, nodes)

	written := make(chan error, 1)

	go func() {
		ctx := c.NewContext()
		defer ctx.Abort()

		err := ctx.Emit(bootstrapIncrement(keytrie.LogicalAddress(key), 2))
		if err == nil {
			err = ctx.Flush()
		}

		written <- err
	}()

	awaitBootstrap(t, captured)

	if err := awaitBootstrap(t, written); err != nil {
		t.Fatal(err)
	}

	c.assertValue(t, key, 3)
	release()
	c.awaitValue(t, key, 7)

	if c.link.enrollments.Load() != 2 || c.link.providers.Load() != 1 {
		t.Fatalf("write repeated discovery %v", c.traffic())
	}
}

// After the first caller has left, shutdown must still finish outstanding
// enrollment while transport and storage are available for the final save.
func TestSubscriptionShutdownDuringHandoff(t *testing.T) {
	const key = "late-on-close"

	cfg := effects.EngineConfig{DataDir: t.TempDir(), Modules: []any{policy.Config{DefaultMode: policy.SafeMode}}}
	if !t.Run("acquire", func(t *testing.T) {
		a := newBootstrapNode(t, effects.EngineConfig{Modules: []any{policy.Config{DefaultMode: policy.SafeMode}}})
		b := newBootstrapNode(t, effects.EngineConfig{Modules: []any{policy.Config{DefaultMode: policy.SafeMode}}})
		c := newBootstrapNode(t, cfg)
		seedBootstrapKey(t, a, b, key)
		b.increment(t, key, 4, false)
		c.prefer(a)

		captured, release := holdBootstrapReply(b)
		defer release()

		connectBootstrapNodes(t, []*bootstrapNode{a, b, c})

		observed := make(chan error, 1)
		go func() { observed <- observeBootstrap(c, key) }()

		awaitBootstrap(t, captured)

		if err := awaitBootstrap(t, observed); err != nil {
			t.Fatal(err)
		}

		c.assertValue(t, key, 1)

		stopped := make(chan error, 1)
		go func() { stopped <- c.Close() }()

		deadline := time.Now().Add(time.Second)
		for !errors.Is(observeBootstrap(c, key), effects.ErrClosed) {
			if time.Now().After(deadline) {
				t.Fatal("engine did not start shutdown")
			}

			time.Sleep(time.Millisecond)
		}

		select {
		case err := <-stopped:
			t.Fatalf("shutdown abandoned a pending handoff: %v", err)
		default:
		}

		release()

		if err := awaitBootstrap(t, stopped); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}

	restarted := newBootstrapNode(t, cfg)
	restarted.assertValue(t, key, 5)
}

// The first branch is already usable. Fail the extra fetch, then hold
// its retry in flight to verify both the publication and the caller lifetime.
func TestSubscriptionRepairAfterCausalRead(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, policy.SafeMode)
			a, b, c := nodes[0], nodes[1], nodes[2]

			const key = "late-repair"
			seedBootstrapKey(t, a, b, key)
			b.increment(t, key, 4, false)
			c.prefer(a)
			c.link.failNextFetch.Store(true)

			repair := make(chan struct{}, 1)
			hold := make(chan struct{})

			release := sync.OnceFunc(func() { close(hold) })
			defer release()

			c.link.beforeFetch = func() {
				repair <- struct{}{}

				<-hold
			}

			connectBootstrapNodes(t, nodes)

			if err := c.Subscribe(key); !errors.Is(err, effects.ErrBootstrapIncomplete) {
				t.Fatalf("discovery error %v, want incomplete", err)
			}

			c.assertValue(t, key, 1)
			awaitBootstrap(t, repair)

			if err := observeBootstrap(c, key); err != nil {
				t.Fatal(err)
			}

			if shutdown {
				stopped := make(chan error, 1)
				go func() { stopped <- c.Close() }()

				select {
				case err := <-stopped:
					t.Fatalf("shutdown abandoned a running repair: %v", err)
				case <-time.After(25 * time.Millisecond):
				}

				release()

				if err := awaitBootstrap(t, stopped); err != nil {
					t.Fatal(err)
				}
			} else {
				release()
				c.awaitValue(t, key, 5)
				// Publication can be observed before the repair marks the
				// subscription ready. Verify eventual readiness separately.
				deadline := time.Now().Add(5 * time.Second)

				for {
					err := c.Subscribe(key)
					if err == nil {
						break
					}

					if !errors.Is(err, effects.ErrBootstrapIncomplete) || time.Now().After(deadline) {
						t.Fatal(err)
					}

					time.Sleep(time.Millisecond)
				}
			}

			if got := c.traffic(); got != [4]int64{2, 1, 0, 2} {
				t.Fatalf("repair repeated enrollment: %v", got)
			}
		})
	}
}

// Once C has both B's post-enrollment frontier and its checked history
// via ordinary replication, the order in which they arrived is immaterial.
func TestSubscriptionHistoryFromReplication(t *testing.T) {
	for _, metadataFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("metadata-first=%t", metadataFirst), func(t *testing.T) {
			nodes := bootstrapNodes(t, 3, policy.SafeMode)
			a, b, c := nodes[0], nodes[1], nodes[2]

			const key = "replicated-during-handoff"
			seedBootstrapKey(t, a, b, key)
			c.prefer(a)

			capturedA, releaseA := holdBootstrapReply(a)
			defer releaseA()

			capturedB, releaseB := holdBootstrapReply(b)
			defer releaseB()

			connectBootstrapNodes(t, nodes)

			observed := make(chan error, 1)
			go func() { observed <- observeBootstrap(c, key) }()

			awaitBootstrap(t, capturedA)
			awaitBootstrap(t, capturedB)

			published := make(chan struct{}, 1)

			c.SetOnKeyChanged(func(_ string) {
				select {
				case published <- struct{}{}:
				default:
				}
			})

			if metadataFirst {
				releaseB()

				deadline := time.Now().Add(time.Second)
				for !slices.Contains(c.PeerSubscribersInternal(keytrie.LogicalAddress(key)), b.NodeID()) {
					if time.Now().After(deadline) {
						t.Fatal("C did not process B's enrollment reply")
					}

					time.Sleep(time.Millisecond)
				}
			}

			b.increment(t, key, 2, false)
			awaitBootstrap(t, published)

			before := c.link.fetches.Load()

			releaseB()

			select {
			case err := <-observed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("still waiting for provider after B's history was already published")
			}

			c.assertValue(t, key, 3)
			releaseA()

			if err := c.Subscribe(key); err != nil {
				t.Fatal(err)
			}

			if c.link.fetches.Load() != before || c.link.enrollments.Load() != 2 {
				t.Fatalf("re-requested a published frontier: fetches before B=%d, traffic=%v", before, c.traffic())
			}

			c.assertValue(t, key, 3)
		})
	}
}
