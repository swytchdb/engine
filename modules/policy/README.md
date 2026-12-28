# Partition and replication policy

Beacon imports this module and updates its rules from the subscribed
`__swytch::dc` and `__swytch::kc` keys. Beacon also registers the transport
and peer-filter providers. Embedded applications can register the same
providers once before opening engines.

```go
policy.Hooks.InMajorityPartition.Add(100, (*effects.Engine).MajorityFact)
policy.Hooks.ClusterMaybeHasKey.Add(100, (*effects.Engine).KeyHolderFact)
```

Importing the module registers one set of filters for every engine in the
process. Each engine defaults to `SafeMode`. To supply overrides at startup,
use `EngineConfig.Modules` in place of the former engine safety fields.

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
Beacon registers its providers at priority 100. Higher numbers run later
and can adjust either result. Holder queries receive canonical trie addresses.
