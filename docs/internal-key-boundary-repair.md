# Internal-key boundary repair

This records the repair following `internal-key-boundary-audit.md`. The audit remains a record of the original failures.

Generic subscriptions now retain the complete canonical address through creation, readiness, lookup, teardown, ownership, subscriber sets, transaction participant selection, and snapshot subscriber stamps. Application API inputs still receive their logical namespace at the boundary; existing callers do not need to change. `SubscribeInternal` and `PendingKeysInternal` expose exact-address operations to graph libraries.

Ordinary NOOPs, compaction, verdict publication, and history accounting no longer infer graph behavior from the namespace. The global `ownerKey`, `subscriberAddress`, `subscriptionName`, and `graphRouteForTips` helpers are gone. Safety patterns are converted at configuration input rather than projecting keys during every lookup. Discovery filters no longer fall back to the main key.

Graph-specific address inspection remains in `effects/graph.go`: explicit emission validates the descriptor. Region predicate registration, routing, and receive admission have been removed. Effects use ordinary exact-key subscriptions; reading an explicit internal address establishes its subscription. Descriptor ownership does not grant ownership of other keys.

Transaction binds and verdict evidence remain complete across keys. Generic verdicts use ordinary publication. Compaction records the exact node's subscribers without reconstructing a predicate route from its namespace.

Transport compatibility remains at serialization/reply boundaries. Logical-only binds keep their legacy representation. Mixed binds encode NACK keys canonically, so a binary application key cannot alias an internal address in a reply. Bootstrap replies correlate by request reference instead of a projected key name. Conflict report indexes use distinct derived addresses while preserving existing logical report names. Cloud outbox entries and pins now use canonical addresses in the existing single pending map.

The five-peer reproduction exposed an additional generic discovery defect after subscription identity was repaired: bounded ancestry selection could randomly exclude the advertised effect's origin, then query two subscribers that had no data. Source selection now retains the origin within the existing two-peer bound. The regression applies equally to logical and internal keys. This did not require graph-specific discovery or a change to MVCC.

Validation includes checked-in paired boundary regressions in `effects/key_boundary_test.go`, the cloud outbox identity regression in `cluster/key_boundary_test.go`, and real five-peer QUIC discovery in `cluster/graph_discovery_test.go`. The latter verifies that descriptor subscriptions do not acquire other keys and that explicit reads discover existing and newly emitted internal keys.

Executed successfully during this repair:

- `go test ./... -count=1 -timeout 180s`
- `go vet ./...`
- `go test -race ./... -count=1 -timeout 180s`
- `go test -race ./effects ./keytrie -count=1 -timeout 180s`
- `go test -race ./effects ./cluster -run '^Test(Graph|BoundaryAudit|InternalAddress)' -count=1 -timeout 120s`
- The five-peer cold-discovery regression passed three consecutive runs before its future-emission coverage was added; the expanded test passed in the full suites.

**Unresolved external cloud identity:** cloud frontier names still hash the projected wire key. Distinct canonical application/internal addresses can therefore still share an external cloud frontier name, although their in-memory outbox entries and pins are now separate. Existing logical cloud names have not changed. A user decision is pending on an internal-only cloud naming domain versus deferring internal cloud persistence; this document does not claim that collision is repaired.

No B+ tree work, staging, or commit was performed. Preexisting worktree changes were preserved.
