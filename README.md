# Memory broadcasting

Standalone exact-channel fanout for a single process. Each New instance is isolated;
separate instances do not communicate, even with matching namespaces. Applications
that need cross-process delivery choose Redis, Valkey or NATS explicitly. No gateway
or framework application is required.

```go
f, err := memory.New(broadcast.FanoutOptions{Namespace: "my-app"})
// Handle err. lifetime owns the complete subscriber, operation bounds each call.
sub, err := f.Open(lifetime)
err = sub.Subscribe(operation, "orders:1")
// Publish completed events directly, or inject f into broadcast.NewService to
// complete missing ID/time and validate before the single publication attempt.
event, err := sub.Receive(operation)
```

Always handle errors. One goroutine calls Receive; changes and Close may run
concurrently. Subscribe/Unsubscribe validate the entire batch, deduplicate and
acknowledge exact local membership. Removal discards queued removed-channel data.
Empty/idempotent changes are no-ops. Canceling Receive affects only that wait;
canceling Open's lifetime or a change terminates the session.

Typed zero limits select foundation defaults:10s operation timeout,65536 full event
bytes,256 queued events and4194304 aggregate queued bytes. Namespace is required,
and BufferBytes must fit one MaxEventBytes event. Negative/invalid settings fail.
New performs no I/O and starts no workers. Queues retain complete canonical event
encodings and enforce count/byte bounds across all channels. Each received event
owns its Data. Overflow discards/terminates only the affected subscriber; publishers
and other healthy subscribers continue without blocking on the slow consumer.

Close subscribers first, then close the fanout with a finite budget. First Close
stops admission immediately, interrupts session lifetime watchers and joins them.
A timeout retains ownership and repeated Close continues joining. No production
history, retry, durable replay, event-ID deduplication or delivery confirmation is
provided. Publication success means local queue admission semantics, not consumer
execution.

Run go mod tidy, make fmt, make lint, make test, and
`go test -mod=readonly -race -count=1 -timeout=5m ./...` with installed Go1.27.5.
This module retains a Go1.27.3 minimum; CI uses the user's1.27.5 execution pin.
Tests need no external services and include shared conformance, exact byte/count
edges, independent instances, stalled-owner cancellation and payload isolation.

Sibling replacements and v0.0.0 requirements are development scaffolding. Publish
the foundation first, require its released version and remove local replacements
before releasing this module. Consumers install published versions normally and
do not need sibling checkouts. See the foundation's docs/release.md for coordinated
publication prerequisites. No module is published by local implementation work.


Standalone native WebSocket demo: set BROADCAST_DEMO_PASSWORD (at least12 characters)
and run `go run ./examples/websocket`, then open http://127.0.0.1:8080. Opaque
HttpOnly-cookie login enables a separately authorized demo.send request, a correlated
result and a foundation broadcast. It needs no database or framework application.
`go run ./examples/sse` remains the independent SSE example. Both are single-process;
no action/publication is automatically replayed after reconnect.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.
