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

// Command graphrepair joins a cluster for one key-scoped dump or publication.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/swytchdb/engine/beacon"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
	"google.golang.org/protobuf/encoding/protojson"
)

type record struct {
	ID      string          `json:"id"`
	Root    bool            `json:"root,omitempty"`
	Effect  json.RawMessage `json:"effect,omitempty"`
	Missing bool            `json:"missing,omitempty"`
}

type report struct {
	Completed    bool     `json:"action_completed"`
	Action       string   `json:"action"`
	Unsubscribed bool     `json:"unsubscribe_confirmed"`
	Left         bool     `json:"leave_confirmed"`
	Node         uint64   `json:"node,string"`
	Address      string   `json:"address_hex"`
	Frontier     []string `json:"frontier"`
	Records      []record `json:"records"`
}

func id(t effects.Tip) string { return fmt.Sprintf("%d:%d", t[0], t[1]) }

func readEffect(path string) (*pb.Effect, error) {
	var (
		data []byte
		err  error
	)
	if path == "-" {
		data, err = io.ReadAll(os.Stdin)
	} else {
		data, err = os.ReadFile(path)
	}

	if err != nil {
		return nil, err
	}

	var v pb.Effect
	if err = protojson.Unmarshal(data, &v); err != nil {
		return nil, err
	}

	if v.Kind == nil || v.GetTxnId() != "" || v.GetTxnBind() != nil || v.GetSubscription() != nil || len(v.GetEvidencePackage()) > 0 {
		return nil, errors.New("expected a standalone effect payload")
	}

	if len(v.GetKey())+len(v.GetIKey())+len(v.GetDeps())+len(v.GetForkChoiceHash()) > 0 || v.GetNodeId() != 0 || v.GetHlc() != nil {
		return nil, errors.New("omit key, identity and dependencies: the engine mints them at the subscribed frontier")
	}

	return &v, nil
}

func (out *report) dump(ctx context.Context, e *effects.Engine, key string, tips []effects.Tip) error {
	seen := make(map[effects.Tip]bool)

	var err error

	for _, tip := range tips {
		e.VisitAncestryInternal(key, tip, func(t effects.Tip, v *pb.Effect, root bool) bool {
			if ctx.Err() != nil {
				return false
			}

			if seen[t] {
				return true
			}

			seen[t] = true

			row := record{ID: id(t), Root: root, Missing: v == nil}
			if v != nil {
				row.Effect, err = protojson.Marshal(v)
				if err != nil {
					return false
				}
			}

			out.Records = append(out.Records, row)

			return true
		})

		if err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}

	return nil
}

func (out *report) inject(rt *beacon.Runtime, key string, tips []effects.Tip, v *pb.Effect) error {
	e := rt.Engine

	peers := e.PeerSubscribersInternal(key)
	if len(peers) == 0 {
		return errors.New("no other subscriber to retain the effect after departure")
	}

	v.Key = []byte(keytrie.WireKey(key))

	v.IKey = []byte(key)
	if state := v.GetSnapshot().GetState(); state != nil {
		state.Subscribers = make(map[uint64]bool, len(peers))
		for _, peer := range peers {
			state.Subscribers[uint64(peer)] = true
		}
	}

	var minted effects.Tip

	e.SetOnLocalMint(func(t effects.Tip, eff *pb.Effect) {
		if eff == v {
			minted = t
		}
	})
	c := e.NewContext()
	err := c.Emit(v, tips)

	e.SetOnLocalMint(nil)

	if err != nil {
		return err
	}

	payload, err := protojson.Marshal(v)
	if err != nil {
		return err
	}

	out.Records = []record{{ID: id(minted), Effect: payload}}

	if err = c.Flush(); err != nil {
		return err
	}
	// Nontransactional Flush can log a replication failure and still succeed.
	// An ephemeral writer must check for a surviving copy before leaving.
	_, err = rt.PeerManager.FetchFromAnyForKey(key, &pb.EffectRef{NodeId: minted[0], Offset: minted[1]})
	if err != nil {
		return fmt.Errorf("published %s locally, peer copy unconfirmed: %w", id(minted), err)
	}

	return nil
}

func run(ctx context.Context, cfg beacon.RuntimeConfig, key string, v *pb.Effect) (out report, err error) {
	// Keep transport alive through unsubscribe and departure on interrupt.
	runtimeCtx, cancelRuntime := context.WithCancel(context.WithoutCancel(ctx))

	stopJoin := context.AfterFunc(ctx, cancelRuntime)
	defer cancelRuntime()

	rt, err := beacon.NewRuntime(runtimeCtx, cfg)

	stopJoin()

	if err != nil {
		return out, err
	}

	e := rt.Engine
	out.Node = uint64(e.NodeID())
	out.Address = hex.EncodeToString([]byte(key))

	out.Action = "dump"
	if v != nil {
		out.Action = "inject"
	}

	defer func() {
		if leaveErr := rt.Leave(); leaveErr != nil {
			err = errors.Join(err, fmt.Errorf("leave unconfirmed: %w", leaveErr))
		} else {
			out.Left = true
		}
	}()

	if rt.PeerManager == nil || len(rt.PeerManager.PeerIDs()) == 0 {
		return out, errors.New("no cluster peer found")
	}
	// Join can return while the connection to the seed is switching from
	// its discovery ID to its permanent ID. Leave needs the real peer.
	ready, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	for !rt.PeerManager.AllRegionPeersReachable() {
		select {
		case <-ready.Done():
			return out, fmt.Errorf("waiting for peer connections: %w", ready.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}

	defer func() {
		if unsubErr := e.UnsubscribeBeforeLeave(key); unsubErr != nil {
			err = errors.Join(err, fmt.Errorf("unsubscribe unconfirmed: %w", unsubErr))
		} else {
			out.Unsubscribed = true
		}
	}()

	// A causal read can return after the first replica responds. Wait for
	// subscription discovery before choosing the repair's dependencies.
	if err := e.SubscribeInternal(key); err != nil {
		return out, err
	}

	tips, err := e.NewContext().ObserveInternal(key)
	if err != nil {
		return out, err
	}

	for _, t := range tips {
		out.Frontier = append(out.Frontier, id(t))
	}

	if ctx.Err() != nil {
		return out, ctx.Err()
	}

	if v == nil {
		err = out.dump(ctx, e, key, tips)
	} else {
		err = out.inject(rt, key, tips, v)
	}

	out.Completed = err == nil

	return out, err
}

func cli() error {
	var cfg beacon.RuntimeConfig
	flag.StringVar(&cfg.JoinAddr, "join", "", "cluster seed host:port (requires SWYTCH_CLUSTER_PASSPHRASE)")
	flag.IntVar(&cfg.ClusterPort, "cluster-port", 7380, "local QUIC port")
	flag.StringVar(&cfg.AdvertiseAddr, "advertise-addr", "", "reachable host:port for this temporary member")

	logical := flag.String("key", "", "logical key")
	address := flag.String("address-hex", "", "hex-encoded canonical trie address")
	dump := flag.Bool("dump", false, "dump the retained graph")
	inject := flag.String("inject", "", "standalone protobuf JSON effect file, or - for stdin")

	flag.Parse()

	cfg.ClusterPassphrase = os.Getenv("SWYTCH_CLUSTER_PASSPHRASE")
	if cfg.ClusterPassphrase == "" || cfg.JoinAddr == "" || flag.NArg() != 0 || (*logical == "") == (*address == "") || *dump == (*inject != "") {
		return errors.New("set SWYTCH_CLUSTER_PASSPHRASE and specify -join, one of -key or -address-hex, and one of -dump or -inject")
	}

	key := keytrie.LogicalAddress(*logical)

	if *address != "" {
		raw, err := hex.DecodeString(*address)
		if err != nil || keytrie.LogicalKey(raw) == nil {
			return errors.New("invalid canonical address")
		}

		key = string(raw)
	}

	var v *pb.Effect

	if *inject != "" {
		var err error

		v, err = readEffect(*inject)
		if err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	out, err := run(ctx, cfg, key, v)
	if out.Action != "" {
		err = errors.Join(err, json.NewEncoder(os.Stdout).Encode(out))
	}

	return err
}

func main() {
	if err := cli(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
