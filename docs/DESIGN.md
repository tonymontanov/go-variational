# Design principles: go-variational

The invariants are in [AGENTS.md](../AGENTS.md); this page names the boundaries to preserve.

## Layering

- Keep this SDK read-only and unauthenticated. The [public API notes](OMNI-PUBLIC-API.md) describe the supported surface. No trading, signing, credential handling or browser-only routes belong in this client.
- For REST follow [client.go](../client.go) and [rate limits](../ratelimit.go).
- For sockets distinguish the [price stream](../price_stream.go) and [market status stream](../market_status_stream.go). Reuse [stream.go](../stream.go) for shared connection behaviour.

## Contract

- Preserve [instrument identity](../instrument.go), [decimal precision](../decimal.go) and the existing [JSON scanner](../jsonscan.go).
- Received `*PriceUpdate` values use reusable storage. A handler that retains one must first copy the value, as described in [doc.go](../doc.go).
- Keep subscription state consistent across validation failures, cancellation and reconnect. Verify that a duplicate subscription does not yield duplicate processing.

## Hot path

- Preserve allocation-free per-message dispatch; measure with the existing benchmark before and after.
- Do not add reflection or allocations to hot paths.
