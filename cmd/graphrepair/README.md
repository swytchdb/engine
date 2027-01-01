# graphrepair

Build with `go build -o graphrepair ./cmd/graphrepair`. Set
`SWYTCH_CLUSTER_PASSPHRASE` in the environment. Use a reachable UDP address
and a free port for the temporary member.

```sh
./graphrepair -join seed.example:7380 -cluster-port 7381 \
  -advertise-addr repair.example:7381 -key example -dump > graph.json

./graphrepair -join seed.example:7380 -cluster-port 7381 \
  -advertise-addr repair.example:7381 -key example -inject effect.json
```

For an internal key replace `-key example` with `-address-hex HEX` using
the full canonical trie address. Each invocation joins with a fresh identity,
subscribes, captures the frontier, performs one action, unsubscribes and leaves.
Even a dump changes membership and subscription history.

A dump walks the retained key projection from the subscribed frontier.
Records include effect IDs, protobuf JSON payloads, culled roots and missing
boundaries. It does not reconstruct the value or recover discarded effects.

Injection reads one standalone protobuf JSON Effect from a file or stdin
(`-inject -`). For example, a scalar snapshot for a test key might contain

```json
{"snapshot":{"collection":"SCALAR","state":{"scalar":{"op":"INSERT_OP","intVal":"159","collection":"SCALAR","merge":"LAST_WRITE_WINS"}}}}
```

The operator is responsible for the state and its consistency with the
history. Quiesce writers while preparing and applying a repair. The engine
mints a fresh identity and dependencies from the frontier at injection time.
The command fills snapshot subscribers and requires a surviving subscriber.
It checks that a peer can return the new effect. Verify the resulting value
separately. There is no automatic merge or rollback.

JSON goes to stdout after cleanup. Logs and errors go to stderr.
Check the exit status and the separate fields `action_completed`,
`unsubscribe_confirmed` and `leave_confirmed`. A peer can remove the member
and disconnect before its final ACK arrives. If a command fails, check the
reported node ID, membership and effect ID before retrying. Repeating an
injection creates another effect.
