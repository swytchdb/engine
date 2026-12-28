// Copyright 2026 Swytch Labs BV. Licensed under AGPL-3.0; see NOTICE.md.
package effects

import (
	"path/filepath"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/modules/graphstore"
)

func TestUpgradeFreezesLegacyStorageNamespace(t *testing.T) {
	dir := t.TempDir()

	store, err := graphstore.Open(filepath.Join(dir, "graphs"))
	if err != nil {
		t.Fatal(err)
	}

	// Model an old store with its active graph and a retired graph still on disk.
	counter := scalarSet("__swytch:epoch", "")
	counter.GetData().Merge = pb.MergeRule_ADDITIVE_INT

	counter.GetData().Value = &pb.DataEffect_IntVal{IntVal: 1}
	for i, item := range []struct {
		prefix string
		effect *pb.Effect
	}{
		{"", counter},
		{"", scalarSet("retired", "old")},
		{"\x02\x00\x00\x00\x00\x00\x00\x00\x01", scalarSet("active", "current")},
	} {
		key := logicalAddress(string(item.effect.GetKey()))
		tip := Tip{7, uint64(i + 1)}
		item.effect.NodeId, item.effect.Hlc = tip[0], sTs(int64(i+1))

		data, err := MarshalEffect(item.effect)
		if err != nil {
			t.Fatal(err)
		}

		batch, err := store.UpdateKey(item.prefix+key, true, func(string, []Tip, bool) (*graphstore.Update, error) {
			return &graphstore.Update{Tips: []Tip{tip}, WriteRecords: func(emit func(graphstore.Record) error, shared graphstore.SharedEmitter) error {
				return emit(graphstore.Record{ID: tip, Data: data})
			}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := batch.Wait(); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Preserve the writer's identity and offset reservation across the upgrade.
	if err := (&participant{ID: 7, Reserved: offsetRange}).write(filepath.Join(dir, "graphs")); err != nil {
		t.Fatal(err)
	}

	e := durableTestEngine(t, dir)
	if got := durableValue(t, e, "active"); got != "current" {
		t.Fatalf("active graph after upgrade = %q", got)
	}

	ctx := e.NewContext()
	if err := ctx.Emit(counter); err != nil {
		t.Fatal(err)
	}

	if err := ctx.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := e.Subscribe("__swytch:flush"); err != nil {
		t.Fatal(err)
	}

	legacy := scalarSet("__swytch:flush", "")
	legacy.NodeId, legacy.Hlc = 7, sTs(4)
	legacy.ForkChoiceHash = ComputeForkChoiceHash(7, legacy.GetHlc())
	legacy.GetData().Op = pb.EffectOp_REMOVE_OP

	data, err := MarshalEffect(legacy)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.HandleRemote(BuildOffsetNotify(7, Tip{7, 4}, legacy, data, nil)); err != nil {
		t.Fatal(err)
	}

	state, _, _, err := e.GetSnapshot("__swytch:epoch")
	if err != nil || state.GetScalar().GetIntVal() != 2 || durableValue(t, e, "active") != "current" {
		t.Fatalf("legacy remove affected other keys: counter=%v err=%v", state, err)
	}

	durableSet(t, e, "new", "written")

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = durableTestEngine(t, dir)
	if e.index.Contains("retired") != nil || durableValue(t, e, "active") != "current" || durableValue(t, e, "new") != "written" {
		t.Fatal("restart changed the set of visible graphs")
	}
}
