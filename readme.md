# Engine

This is the Go library I wrote [Swytch](https://getswytch.com) on top of. If you're looking for the Redis-compatible
server, the CLI, Docker images, etc., you're probably looking for [swytchdb/swytch](https://github.com/swytchdb/swytch).

> Join us on [Discord](https://discord.gg/ZdKsCkBbne) to discuss the harder problems in computer science, physics, and
> occasionally the weather.

## Why aren't you using CRDTs?

Well, I am using quite a bit of the math behind them. I also have a package called `crdt` which, somewhat
embarrassingly, contains a clock and a glob matcher.

CRDTs are useful. In Swytch I already have to keep track of what a transaction read to figure out whether or not it
could commit. Once I have that information, why would I implement a separate CRDT for every data type?

Take a counter. Addition commutes, so I don't particularly care what order I apply a bunch of increments in. I do,
however, care quite a bit about whether I've already applied one of them.

## How to read the graph

Let's start with something fairly simple. What's the value of this counter?

```mermaid
flowchart RL
    C["+1"] --> B["+1"] --> A["+1"] --> S["Snapshot of 5"]
```

8. You probably read that from right to left, which is exactly how I intended you to read it. Now follow the arrows.

Each of those `+1`s is a separate immutable struct we call an *effect*. Among other things, it contains the addresses of
the effects it depends on. So if I give you the address of the last increment, you can work your way back to the
snapshot, at which point you know the value was 5 and you can quit looking.

That's pretty much the point of taking a snapshot. I'd prefer to avoid traversing a few million increments every time
somebody calls `GET`.

Ok, what's the value of this one?

```mermaid
flowchart RL
    A["+1"] --> T["Snapshot of 8"]
    T --> C["+1"]
    B["+1"] --> D["+1"] --> C
    C --> E["+1"] --> S["Snapshot of 6"]
```

11.

Now, are we just summing up all the data in all the branches?

Well, yes, with a couple of caveats. Start on the right again. We had 6, incremented it twice and took a snapshot. So
far we have 8. Follow the top branch out to the left and we have 9. Follow the bottom branch instead and we have 10.

Where'd I get 11?

There are five `+1`s in that picture. Count them.

The two increments on the right are the **same two increments** regardless of which branch you followed to get to them.
And taking a snapshot of 8 didn't increment anything. It just saved us the trouble of calculating 6 + 1 + 1 again if we
happen to be reading the top branch.

The interesting bit is that the snapshot of 8 is perfectly valid. It's valid **on that branch**. If I'm walking
backwards from the bottom left, I don't even encounter it. How would I know which of the increments I'm looking at were
already included in that 8?

That's why, for this read, we walk past the snapshot of 8. We can use the snapshot of 6 as a common starting point and
apply each distinct increment once. `GetSnapshot` does the walk and uses the merge rules on the effects to figure out
what to do with them. In this case we're adding integers.

There's another reason I can't just throw away everything behind a snapshot. I may have all the information I need to
tell you the value of this counter and still need to follow a dependency back through a transaction that touched an
entirely different key.

### How did I know where to start walking?

I've been cheating a bit. I drew you the entire graph and then asked you to look at it.

All I actually need to give you are the addresses of those two effects on the far left. We call them *tips*.
Collectively they're the causal frontier for this key. Pick one, follow its dependencies depth first, then do the same
thing with the other one, skipping anything you've already visited.

Now suppose I read 11 and do `INCRBY counter 5`. What do I put in the dependency list for that increment?

```mermaid
flowchart RL
    F["+5"] --> A["+1"]
    F --> B["+1"]
    A --> T["Snapshot of 8"] --> C["+1"]
    B --> D["+1"] --> C
    C --> E["+1"] --> S["Snapshot of 6"]
```

Both tips. And now there's only one tip. If you have its address you can find everything I saw when I incremented the
counter.

That's the directed acyclic graph (DAG). Incidentally, we didn't have to go back and change a single struct to join
those two branches.

### What happens if I do a SET?

Replace the `+5` in that last picture with `SET counter 0`. What's the value?

0. I saw both branches. You can spend all day trying to figure out which of those five increments happened first and it
   won't make a bit of difference.

Now imagine I only saw the top branch. I read 9 and reset the counter. What's the value when we have both branches?

```mermaid
flowchart RL
    R["SET counter 0"] --> A["+1"] --> T["Snapshot of 8"]
    T --> C["+1"]
    B["+1"] --> D["+1"] --> C
    C --> E["+1"] --> S["Snapshot of 6"]
```

2.

If you're wondering how the hell I got 2, this is probably easier to explain with a chalkboard.

### Which student finished writing first?

Send two students up to the chalkboard. Have them write the following instructions at the same time, one on each side of
the board.

| Left side              | Right side           |
|------------------------|----------------------|
| Set the counter to 100 | Add 5 to the counter |

Now have a third student walk up and write down the answer.

I'd be willing to bet they'd write 105. I'd also be fairly surprised if they turned around and asked you which of the
other two students finished writing first.

Here's a slightly more interesting question. What was the value of the counter before I sent anybody up to the board?

I didn't tell you. You didn't need it.

Erase “Set the counter to 100” and replace it with “Add 10 to the counter”. What's the answer now?

If you said 15, where'd you get the 0 you started with?

All you can tell me is to **add 15**. And that's actually a perfectly good instruction to leave on the board for the
next student.

That's why the result of combining two effects has a merge rule of its own.

| Concurrent instructions   | What we can leave on the board |
|---------------------------|--------------------------------|
| Set to 100 and add 5      | Set to 105                     |
| Add 10 and add 5          | Add 15                         |
| Set to 100 and set to 200 | Pick one using fork-choice     |

In engine terms, combining `LAST_WRITE_WINS(100)` with `ADDITIVE_INT(5)` gives us `LAST_WRITE_WINS(105)`. If we carried
`ADDITIVE_INT(105)` forward instead, we'd have to go find the previous value and add 105 to it. Try that with a counter
that started at 50.

Go back to the picture. The graph tells us which increments I saw when I reset the counter. That takes care of
everything that got me to 9. The two remaining increments are concurrent with my `SET`. For a concurrent `SET` and
`INCR`, the `SET` always applies first. Set it to 0, add 1, add 1. There's your 2.

This is what I mean by *concurrency priority*. If I saw your increment and then reset the counter, the increment
happened first. Priority only comes into play where the graph leaves the order open. And if we both wrote different
values with `SET`, we're finally going to need a way to break the tie.

## Which write happened first?

I tend to think about this in terms of relativity. If you read something I wrote and then write something based on what
you read, we can argue all day about how far off my clock is. You still couldn't have read it before I wrote it.

The engine records that relationship directly. Effects are immutable and append-only. Each node assigns its own
`(NodeID, Sequence)` addresses, so it doesn't have to ask anyone else for the next one.

If there's no path from either write to the other, they're concurrent as far as the engine is concerned. When the merge
rules and concurrency priority still leave us with a tie, every node can make the same fork-choice decision. The lowest
`hash(NodeID || HLC)` wins the tie.

Yes, there's a clock in there. No, setting yours a week ahead doesn't make your write the last write.

## What does “eventually” buy me if I've already returned success?

Suppose you and I both read 10 tickets remaining. You sell 8 and I sell 7. We can get every node in the cluster to agree
there are now -5 tickets remaining. I'm sure the five people standing outside will be thrilled with our consistency.

The decrements commute. The decision to sell somebody a ticket depended on a read.

That's why the engine tracks reads as well as writes. If we each check availability and deduct the tickets in a
serializable transaction, there's no serial execution in which both checks pass. Whichever transaction goes second has
at most 3 tickets to work with. One of us is going to have to retry and **check availability again**.

Convergence tells me the replicas will agree. Serializability tells me which outcomes I'm allowed to commit in the first
place. Keeping the graph gives the engine the causal history to make that decision. Enforcing it is the job of the
transaction machinery.

## Using it from Go

You'll need Go 1.27 or later.

```bash
go get github.com/swytchdb/engine
```

Here's the `+5` from above, in all its protobuf glory.

```go
&pb.Effect{
Key: []byte("counter"),
Kind: &pb.Effect_Data{Data: &pb.DataEffect{
Op:         pb.EffectOp_INSERT_OP,
Collection: pb.CollectionKind_SCALAR,
Merge:      pb.MergeRule_ADDITIVE_INT,
Value:      &pb.DataEffect_IntVal{IntVal: 5},
}},
}
```

And here's the equivalent of `SET foo bar`.

```go
&pb.Effect{
Key: []byte("foo"),
Kind: &pb.Effect_Data{Data: &pb.DataEffect{
Op:         pb.EffectOp_INSERT_OP,
Collection: pb.CollectionKind_SCALAR,
Merge:      pb.MergeRule_LAST_WRITE_WINS,
Value:      &pb.DataEffect_Raw{Raw: []byte("bar")},
}},
}
```

Pass either of those to a function like this one. In an actual application you'd generally create the engine once and
get a new context for each command or transaction.

```go
package myapp

import (
	"github.com/swytchdb/engine/effects"
	pb "github.com/swytchdb/engine/cluster/proto"
)

func example(effect *pb.Effect) error {
	config := effects.EngineConfig{
		NodeID:      pb.NewNodeID(),
		Broadcaster: nil, // nil = standalone, no cluster
		MemoryLimit: 64 << 20,
	}
	eng := effects.NewEngine(config)

	ctx := eng.NewContext()
	if err := ctx.Emit(effect); err != nil {
		return err
	}
	if err := ctx.Flush(); err != nil {
		return err
	}
	return nil
}
```

The interesting bit is what's missing from both of those effects. Where did I specify the dependencies?

I didn't. Read the key in the same `Context` you're going to use to write it. When you call `Emit`, the engine fills in
`Deps` from what that context has observed for the key. It also fills in the node ID, HLC and fork-choice hash. If you
read in one context and write in another, how would the second one know what you read?

### What happens if it fails?

- `ErrBootstrapIncomplete` means we're missing part of the key's history and couldn't fetch it from a peer. The engine
  keeps trying in the background. You can retry `Emit` once the history is available.
- `ErrTxnAborted` means the transaction lost fork-choice or ran into a conflict. Get a fresh context and retry the
  **whole transaction**, including the reads. Whatever you based your decision on may have changed.
- `ErrRegionPartitioned` means a peer in the same region is unreachable and the key is in `SafeMode`. Retry when
  connectivity is restored.

`Watch`, `BeginTx`, `CheckWatches`, `TakeSavepoint` and `Abort` all live on the context. When transactions compete for
the same causal base, the engine uses the same deterministic fork-choice to arbitrate between them.

You can configure partition behavior by key pattern with `KeyRangeRules`. `SafeMode` refuses writes when a same-region
peer is unreachable. `UnsafeMode` allows both sides to keep writing and reconciles the branches on reconnect. Keep that
in mind before enabling it for the ticket counter.

### What else can I put in an effect?

`Kind` is a protobuf `oneof`. For most things you'll use a `DataEffect`.

| Field        | What you're telling the engine                                                                                                                                                                                                              |
|--------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `Op`         | `INSERT_OP` adds or overwrites an element. `REMOVE_OP` tombstones it.                                                                                                                                                                       |
| `Collection` | `SCALAR` gives you one value per key. `KEYED` gives you named elements. `ORDERED` lets you specify where an element goes.                                                                                                                   |
| `Id`         | Which element in a keyed or ordered collection you're operating on.                                                                                                                                                                         |
| `Value`      | `Raw` bytes, `IntVal`, `FloatVal`, `Compressed` or a nested `Child`.                                                                                                                                                                        |
| `Merge`      | `ADDITIVE_INT` and `ADDITIVE_FLOAT` apply deltas. `MAX_INT` and `MAX_BYTES` keep the larger value. `FIRST_WRITE_WINS` and `LAST_WRITE_WINS` use causal order. For concurrent effects, check priority before breaking ties with fork-choice. |
| `Placement`  | `PLACE_HEAD`, `PLACE_TAIL`, `PLACE_SELF`, or `PLACE_BEFORE` / `PLACE_AFTER` a `Reference` element. Use `PLACE_NONE` for scalars.                                                                                                            |

### What about sets and lists?

Take a set. You add an element and I remove it. If I saw your add, it's gone. If you saw my remove and added it back,
it's there. If we did those things concurrently and the operations have equal priority, fork-choice settles the tie.
There's no special rule that an add always wins or a remove always wins, and we don't need a separate set of per-element
tags to work it out.

Lists are a bit more interesting. Say I append `a`, `b`, `c` on one node and you append `x`, `y`, `z` on another. Each
of us sees our own previous append and neither of us sees any of the other's appends.

```mermaid
flowchart BT
    C["Append c"] --> B["Append b"] --> A["Append a"] --> S["Original list"]
    Z["Append z"] --> Y["Append y"] --> X["Append x"] --> S
```

Why can't we end up with `a,x,b,y,c,z`? That preserves the order of every single thing either of us did.

It does. The reason we don't get that result is how we traverse the graph. Reconciliation walks it depth first,
finishing one chain before starting the other. For these two chains of identical append operations, fork-choice breaks
the tie. So for those two chains you get either `a,b,c,x,y,z` or `x,y,z,a,b,c`.

## Running a cluster

Unless you're doing something fairly specific, I'd start with `beacon.NewRuntime`.

```go
rt, err := beacon.NewRuntime(context.Background(), beacon.RuntimeConfig{
ClusterPassphrase: passphrase, // empty → single-node, no peers, no beacon
ClusterPort:       7000,
JoinAddr:          "my-cache.local", // DNS name every peer resolves to
MemoryLimit:       64 << 20,
})
if err != nil {
return err
}
defer rt.Stop()
```

Leave `ClusterPassphrase` empty and you get a standalone engine. Otherwise, `NewRuntime` creates the engine and peer
manager, sets up broadcasting, starts anti-entropy, optionally connects to Swytch Cloud and joins the cluster. `Stop`
tears it all down in reverse order.

By default, joining happens before you start serving requests. Set `AsyncJoin` and you can start serving as soon as the
local engine is up. Keep in mind you may be the only node you know about when you accept that first write.

### Where do we store cluster membership?

In the database. If you have Swytch running, you can actually do this.

```bash
redis-cli HGETALL __swytch:members
```

`__swytch:members` is a perfectly ordinary `KEYED` collection. The ID is the node ID, the value is its `host:port`, and
the merge rule is `LAST_WRITE_WINS`. Joining is an `INSERT_OP`. Leaving is a `REMOVE_OP`. The connection table updates
whenever the key changes.

There's a bit of a chicken and egg problem here. How do you read the membership key if you don't know who to ask for it?

That's what `beacon` handles. A joining node discovers candidates via DNS (`--join` in Swytch) or the cloud roster. It
waits until it can reach at least one peer and that peer can reach it. It then subscribes to membership updates so it
gets the peers' current tips **before** registering itself. The join completes once the membership key has converged
across all the candidates.

A graceful shutdown removes the node. A node that crashes is going to have a hard time telling anyone it left, so its
entry sticks around until an operator or the cloud cleans it up.

### What if I want to wire it up myself?

The two adapters in `cluster/engine_glue.go` are probably what you're looking for.

```go
eng := effects.NewEngine(cfg)

handler := cluster.NewEngineEffectHandler(eng) // inbound effects → engine
logReader := cluster.NewEngineLogReader(eng.EffectCache()) // peer fetches → engine's cache

pm, err := cluster.NewPeerManager(clusterCfg, handler, logReader)
if err != nil {
return err
}
eng.SetBroadcaster(pm) // outbound effects → peers
```

The engine hands outgoing effects to its `Broadcaster`. The `PeerManager` streams them to peers over QUIC. On the other
end, the `EffectHandler` hands them to the receiving engine. The `LogReader` lets peers fetch effects they're missing.
Give a `beacon.Beacon` the same engine and peer manager for discovery and registration.

Each node derives the same CA from `ClusterConfig.TLSPassphrase` using HKDF and generates an ephemeral leaf certificate
on startup. Peers authenticate each other using mTLS over TLS 1.3. Anyone with the passphrase can derive the same CA, so
treat it accordingly.

`HeartbeatManager` and `PeerHealthTable` track reachability in both directions. The `cluster` package also handles
pub/sub routing (`PubSubRouter`), tiered storage sync (`CloudSync`) and per-peer key filters for deciding whether to
fetch from a peer or the CDN.

## The other packages

All of these live under `github.com/swytchdb/engine/`.

### keytrie

Remember the two addresses I needed to give you to walk the counter's history? This is where we keep them.

`keytrie` is a lock-free crit-bit trie that maps a key to its current `TipSet`. Updates use compare-and-swap.

```go
idx := keytrie.New()
idx.Insert(key, oldTips, newTips) // returns (current, false) if someone beat you
idx.Contains(key) // nil if absent
idx.RemoveTips(key, refs) // atomic, safe under concurrency
```

If somebody changed the tips out from under you, `Insert` returns the current tips and `false`. `Delete` and
`RemoveTips` also use CAS. Eviction lives in `evict.go` and glob matching in `MatchGlob`.

### cache

CloxCache is a sharded, lock-free cache. Each shard learns how frequently an item needs to be accessed to protect it
from eviction. LRU breaks ties.

```go
c := cache.NewCloxCache[string, []byte](cache.ConfigFromMemorySize(256 << 20))
c.Put("k", v)
got, ok := c.Get("k", 0)
```

Use `ConfigFromCapacity` if you know how many entries you want to keep, or `ConfigFromMemorySize` if you know how much
memory you want to give it.

Before you benchmark this, how much of your working set fits in the cache? If all of it fits, you're going to have a
hell of a time beating LRU.

In offline Belady replays, most of the improvement over LRU showed up when the cache held roughly 30–80% of the working
set. Below about 25%, the policies ended up with nearly identical contents. If you have another cache in front of this
one, it's probably already serving the frequently accessed items CloxCache would have protected. See the package docs
for the details.

### crdt

A clock and a glob matcher, as advertised.

```go
clk := crdt.NewHLC()
now := clk.Now()
clk.SetClock(fakeClock) // for tests
```

`HLC` wraps the OS monotonic clock and lets you substitute your own for testing. The engine uses it for the bounded
horizon wait. `MatchGlobPattern` handles Redis-style globs.

### tracing

For OpenTelemetry over OTLP HTTP and trace context in your `slog` output, use the following.

```go
shutdown := tracing.Init(ctx, tracing.Config{ /* ... */ })
defer shutdown(ctx)

logger := slog.New(tracing.NewTracingHandler(baseHandler))
```

`InjectIntoBytes` and `ExtractFromBytes` let you carry the trace context across the wire so you can follow a request
from one node to another.

## License

AGPL-3.0. Portions of the code are also available under MIT. See `LICENSE` and the individual source file headers for
which license applies where.

For commercial licensing, email [hello@getswytch.com](mailto:hello@getswytch.com).
