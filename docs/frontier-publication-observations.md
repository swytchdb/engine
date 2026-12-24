# Observations outside the publication change

These are notes from temporary probes while validating [phases 1–4](frontier-publication-and-bootstrap-plan.md).
They introduce no new promises.

## Subscribing during a transaction

[Section 9](../promises.md#9-what-can-i-promise-you-about-another-node) requires a subscriber to take local
responsibility before advertising it and account for changes during the handoff. A peer recording that
advertisement has learned who serves the key. It has made no decision about a transaction.

With two real QUIC peers in SafeMode, the first cold transactional write made two ordinary subscription
requests before any bind. After abort, the subscriber still read the prior value. The holder included it
in a later bind and the subscriber read the new value. The probe passed ten times under the race detector
for each delivery mode, batch and legacy. Neither mode put a subscription inside the transaction.

A separate experiment explicitly passed a subscription effect to `Context.Emit` and inserted peer state
in the fixture. The different handling of that record during a failed batch and individual delivery
does not establish a failure of ordinary subscription. No change was made to defer receipt of peer
membership until bind installation.

## Batch reads spanning horizon release

The [phase 2 registration check](../promises.md#im-about-to-tell-you-to-ignore-that) concerns the
**first** reachable projection of a bind that must still be hidden. A later visibility transition
during a read is a separate question. Receiver-local ordering of two independent releases alone
cannot establish a causal ordering between the writes.

One exploratory run on `9fa79c5` used two linked binds. A wrote `a` and `bridge`. B read A's value on
`bridge`, then wrote `bridge` and `b`. With verdict delivery delayed, a live batch spanning the two
fallback releases returned B's value on `b` and no value on `bridge` or `a`. Before the releases all
three were absent. Afterward all three had values. This observation is recorded for separate review of
the requested read view and reconstruction. The publication patch leaves the existing batch validation
policy in place.
