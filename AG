# Concurrency

Serialization can only be added to enforce an invariant. Before introducing a mutex or any equivalent serialization, name the observable guarantee, show a concrete concurrent execution that would violate it, and explain why existing guarantees are insufficient. Keep the scope of serialization to the operations that must be ordered. A shared mutable implementation choice is insufficient justification on its own.

A serialized resource does not require serializing its producers. For a shared QUIC stream, one writer can batch encoded frames and flush them together. Apply backpressure at transport admission so a stalled stream cannot accumulate unbounded pending work. Synchronous replication succeeds only when the sender receives the required peer acknowledgements. Each acknowledgement can retain its request identity while sharing a flush with others.
