---
name: verify
description: Verify a change to the Variational Omni SDK before reporting it done — pick a contract test for the changed behaviour, run it, check the observation and state what remains unverified. Use before saying works, fixed or done.
---

# Verify a change

Read [docs/testing.md](../../docs/testing.md). Run from the module root.

## Steps

1. State the expected observation and the failure it must catch. For a bug, reproduce the case before the fix.
2. Run a targeted contract check, for example:
   `go test -count=1 -v . -run '^TestPriceStreamReconnect$'`
   The local WebSocket fixture drops connections and verifies resubscription and delivery after reconnect.
3. Check the neighbouring case: validation failures, cancellation, duplicate subscriptions and repeated frames.
4. Parsing changes: `go test . -run '^$' -bench '^BenchmarkPriceStreamOnMessage$' -benchmem -count=3`. Preserve allocation-free per-message dispatch. Keep the [live integration test](../../integration_test.go) separate from the local test suite.
5. Formatting: `gofmt -l` on changed Go files. Vet: `go vet ./...`. Concurrency: `go test -race -count=1 .`.
6. Check that the selected tests ran: test names, assertions, skipped cases and exit status. No matching tests is no evidence.

## Report

Result first, then commands run, what they established, and any unverified property with its reason. A fixture verifies the implemented contract for those inputs; it cannot prove live venue behaviour.
