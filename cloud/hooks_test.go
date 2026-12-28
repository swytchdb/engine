package cloud

import (
	"net/http"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/keytrie"
)

func TestCloudHooks(t *testing.T) {
	effects.Hooks.Reset()
	t.Cleanup(effects.Hooks.Reset)

	// These are execution identities only. No engine is opened.
	a, b := new(effects.Engine), new(effects.Engine)
	key := keytrie.InternalKey("books", "title")
	tip := effects.Tip{7, 42}
	want := &pb.Effect{Key: []byte(key)}
	cs := &CloudSync{pending: map[effects.Tip]pendingUpload{tip: {effect: want}}}
	get := func(e *effects.Engine) *pb.Effect {
		return effects.Hooks.ApplyGetEffect(e, key, tip)
	}
	if get(a) != nil {
		t.Fatal("empty registry supplied an effect")
	}

	Module{a: cs}.Register()
	if get(a) != want || get(b) != nil {
		t.Fatal("outbox lookup crossed engine boundaries")
	}

	earlier := &pb.Effect{}
	effects.Hooks.GetEffect.Add(1, func(*effects.Engine, string, effects.Tip, *pb.Effect) *pb.Effect {
		return earlier
	})
	if get(a) != earlier {
		t.Fatal("cloud replaced an earlier answer")
	}
	effects.Hooks.Reset()
	if get(a) != nil {
		t.Fatal("reset retained an effect provider")
	}
	effects.Hooks.OnLocalEffect.Run(func(func(*effects.Engine, effects.Tip, *pb.Effect)) {
		t.Fatal("reset retained the publication hook")
	})
}

func TestCloudMissLeavesNextProviderTheRequest(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			effects.Hooks.Reset()
			t.Cleanup(effects.Hooks.Reset)

			requests := 0
			cs := &CloudSync{httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				requests++
				return &http.Response{StatusCode: status, Body: http.NoBody}, nil
			})}}
			Module{nil: cs}.Register()
			key, tip := keytrie.InternalKey("books", "title"), effects.Tip{7, 42}
			want := &pb.Effect{Key: []byte(key)}
			effects.Hooks.GetEffect.Add(30, func(_ *effects.Engine, k string, id effects.Tip, current *pb.Effect) *pb.Effect {
				if k != key || id != tip || current != nil {
					t.Fatalf("fallback got %q, %v, %v", k, id, current)
				}
				return want
			})
			if got := effects.Hooks.ApplyGetEffect(nil, key, tip); got != want || requests != 1 {
				t.Fatalf("got %v after %d requests", got, requests)
			}
		})
	}
}
