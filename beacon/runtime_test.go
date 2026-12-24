package beacon

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestRuntimeFailedJoinReleasesResources(t *testing.T) {
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	address := listener.LocalAddr().String()

	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var registered bool

	var removed int

	rt, err := NewRuntime(ctx, RuntimeConfig{
		ClusterPassphrase: t.Name(), ClusterPort: port, AdvertiseAddr: address,
		// Registration publishes a metadata head over the insert. Cancel
		// on the data notification, then count actual published removals.
		OnKeyDataAdded: func(key string) {
			if key == MembershipKey && !registered {
				registered = true
				cancel()
			}
		},
		OnLocalEffect: func(_ effects.Tip, eff *pb.Effect) {
			if string(eff.GetKey()) == MembershipKey && eff.GetData().GetOp() == pb.EffectOp_REMOVE_OP {
				if !registered {
					t.Error("membership removed before registration")
				}

				removed++
			}
		},
	})
	if rt != nil {
		if err := rt.Stop(); err != nil {
			t.Error(err)
		}

		t.Fatal("runtime returned after cancellation during registration")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("startup error = %v, want context cancellation", err)
	}

	if !registered || removed != 1 {
		t.Fatalf("want registration and one rollback, got registered=%t removals=%d", registered, removed)
	}

	// Failed startup must close the QUIC listener before returning to its caller.
	listener, err = net.ListenPacket("udp", address)
	if err != nil {
		t.Fatalf("failed startup retained listener: %v", err)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}
