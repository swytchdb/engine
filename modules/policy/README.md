# Partition and replication policy

Beacon publishes membership and connectivity through `ProvideFullTopology`
and `UpsertTopology`. It advertises safety and placement bindings through
`PolicyKeyAvailable`. Policy subscribes to those keys at startup and reads their
current values through the engine when making decisions.

On `ClusterBootstrapComplete`, policy subscribes to `__swytch::dc`,
`__swytch::kc` and `__swytch::placement` and refreshes their frontiers from
connected peers, including after a durable restart. Application replication
stays closed until the initial policy is established. System keys, including
conflicts, remain available throughout bootstrap.

Graphstore runs last. Its priority-1 subscriber filter holds application
traffic until it has installed application stubs and checkpoint subscriptions.
It reports a changed location and retained addresses to policy. An incompatible
move fails startup and leaves the previous location and data intact. A new
directory starts with its own identity. A store predating location recording
has no prior path to compare on its first start.

Importing the module registers one set of filters for every engine in the
process. Each engine defaults to `SafeMode`. To supply static settings at
startup, use `EngineConfig.Modules`.

```go
cfg := effects.EngineConfig{
    Modules: []any{policy.Config{
        DefaultMode: policy.SafeMode,
        KeyRangeRules: []policy.KeyRangeRule{
            {Pattern: "scratch:*", Mode: policy.UnsafeMode},
        },
    }},
}
```

The first matching rule wins. Patterns apply to logical keys. The module
pins logical `__swytch:*` keys to `UnsafeMode` so membership can bootstrap.
Use `policy.UpdateSafetyRules(engine, mode, rules)` to replace an engine's
rules and `policy.SafetyModeForKey(engine, key)` to inspect a logical key.

| Engine decision                    | SafeMode                                                                                 | UnsafeMode or no policy installed |
|------------------------------------|------------------------------------------------------------------------------------------|-----------------------------------|
| Continue a transaction             | Require a majority if any participating key is safe                                      | Allow                             |
| Trust a negative lookup            | Require a majority                                                                       | Allow                             |
| Establish a subscription           | Allow local enrollment, require a majority for discovery and reject incomplete discovery | Allow incomplete discovery        |
| Await a publication acknowledgment | Wait unless a majority view rules out every peer holder                                  | Broadcast asynchronously          |

These filters leave transaction validation, causal checks, and certification
in the engine. A post-publication replication failure does not undo a commit.

Policy asks `policy.Hooks.InMajorityPartition` and
`policy.Hooks.ClusterMaybeHasKey` for facts. Providers register once before
startup. Each receives the previous result and returns the next value.
Majority starts at `true` and possible peer ownership starts at `false`.
Policy registers the engine fact providers at priority 100. Higher numbers run later
and can adjust either result. Holder queries receive canonical trie addresses.

## Placement

Static engines can supply `policy.Config.Placement` directly. Policy matches
canonical trie addresses by exact key, then longest prefix, then fallback.
Draft uses current rules. During Pending and Deploying, enrollment and
routing use current rules when the key has an eligible subscriber under
those rules. Otherwise both use the proposed rules. Active uses proposed
rules throughout.

Locations are nonempty paths. Level zero is the first component. Relative
domains use the local participant's declared path. When a relative policy
requires tolerance of domain failures (`D > 0`), its fault level must be
deeper than its replication boundary.

Only replication eligibility narrows the candidate list. Policy evaluates
placement with available eligible holders and requests the library's selected
targets through `effects.Hooks.Recruit`. An embedding API can respond by
calling `SubscribeInternal` on the selected participant. The request alone
does not establish a subscription. Recruitment stops when available eligible
holders meet the minimum target.

## Replication limits

- Conflict documents bypass regional restrictions, including after startup.
- A multi-key transaction sends a shared batch to the union of the keys'
  subscribers. A participant eligible for only some keys can receive the
  entire batch. Per-key filters cannot isolate individual values in that batch.
- Notification keys travel as wire names. If a logical key has exactly the
  bytes of an internal address, the filter treats it as that internal address.
- The first replication acknowledgment supplies no witness identities or
  proof of recoverable history. A placement shortfall or unconfirmed
  durability target does not cause the engine to refuse a transaction.
