package effects

import (
	"context"
	"errors"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/modules/graphstore"
)

type storagePeer struct {
	mockBroadcaster

	calls     []Tip
	available bool
}

func (b *storagePeer) FetchMissingAncestry(ctx context.Context, key string, root Tip, _ []pb.NodeID, _ []Tip,
	_ func(Tip) bool, receive func(Tip, []byte, bool) error,
) error {
	return fetchTestRecord(ctx, b, key, root, receive)
}

func (p *storagePeer) FetchFromAnyForKey(key string, ref *pb.EffectRef, _ FetchHint) ([]byte, error) {
	p.calls = append(p.calls, r(ref))
	if !p.available || key != logicalAddress("k") || r(ref) != (Tip{7, 11}) {
		return nil, ErrEffectNotFound
	}

	value := residentScalarSet("k", "required")
	value.NodeId = 7

	return wireEffect(value), nil
}

func TestStorageRecovery(t *testing.T) {
	for _, mode := range []string{"sync", "close", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()

			e, err := OpenEngine(t.Context(), EngineConfig{DataDir: dir})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = e.Close() }() // Early exits only need cleanup. The test checks Close below.

			missing, tip := Tip{7, 11}, Tip{7, 12}
			v := residentCutEffect(tip, missing)
			v.Kind = &pb.Effect_Noop{Noop: &pb.NoopEffect{}}
			putCutEffects(t, e, map[Tip]*pb.Effect{tip: v})

			key := logicalAddress("k")
			e.updateIndex(key, nil, tip)

			peer := &storagePeer{available: mode != "unavailable"}
			e.SetBroadcaster(peer)

			if mode == "sync" {
				if err := e.SyncStorage(); err != nil {
					t.Fatal(err)
				}

				peer.available = false
			}

			err = e.Close()

			requireCutTips(t, peer.calls, []Tip{missing})

			if mode == "unavailable" {
				if !errors.Is(err, graphstore.ErrIncomplete) || !errors.Is(err, ErrEffectNotFound) {
					t.Fatalf("missing persistence or acquisition error: %v", err)
				}

				if reopened, err := OpenEngine(context.Background(), EngineConfig{DataDir: dir}); !errors.Is(err, errIncompleteParticipant) {
					if reopened != nil {
						_ = reopened.Close()
					}

					t.Fatalf("unclean reopen: %v", err)
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			restored := durableTestEngine(t, dir)
			if got := durableValue(t, restored, "k"); got != "required" {
				t.Fatalf("restored %q", got)
			}
		})
	}
}
