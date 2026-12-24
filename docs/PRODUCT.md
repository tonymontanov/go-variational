# Product: go-variational

Read-only, low-latency Go SDK for the public API of Variational Omni.

- Module path: `github.com/tonymontanov/go-variational`
- Scope: everything the exchange exposes to unauthenticated, non-browser clients: REST statistics and clock endpoints, the real-time instrument price stream and the market status stream. No trading or account code, no credentials.
- Public API notes: [docs/OMNI-PUBLIC-API.md](OMNI-PUBLIC-API.md).
- Project specification: [docs/TS-SINGLE-EXCHANGE-SDK.md](TS-SINGLE-EXCHANGE-SDK.md).

## Who it is for

Go engineers building low-latency market-data services and monitoring on Variational Omni; the desk's trading core and research tools.

## What it provides

- `Client.GetStats`, `Client.GetStatsRaw`, `Client.GetServerTime` (with RTT and clock-offset estimate), `PriceStream` over `/prices` and the market status stream.
- Request methods, handler-driven streams cancelled through `context`, rate-limit accounting, instrument identity and decimal precision.

## Boundaries

- Read-only and unauthenticated. No trading, signing, credential handling or browser-only routes belong in this client.
- Single exchange; cross-exchange unification stays with the caller.
- Live integration tests, publication, tagging, committing and pushing require authorization ([SECURITY.md](SECURITY.md)).

## Success

A change preserves the public surface, decimal precision, instrument identity, subscription consistency across validation failures, cancellation and reconnect, and per-message allocation-free dispatch.
