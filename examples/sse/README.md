# Standalone memory SSE

Run from the memory driver module:

```sh
read -rs BROADCAST_DEMO_PASSWORD
export BROADCAST_DEMO_PASSWORD
go run ./examples/sse --listen 127.0.0.1:8080
```

Use a password of at least12 characters. This executable creates an opaque demonstration session in immutable server state. It needs no database or Hypercube application. POST JSON `{"password":"..."}` to `/demo/login`, retain the HttpOnly `demo_session` cookie, then GET `/broadcast/events?channel=demo`. HEAD performs a finite authenticated readiness probe. POST a JSON value to `/demo/publish` with that cookie to submit one invalidation event. Query subject IDs never authenticate. POST endpoints require JSON and same-origin; use TLS outside local testing.

SIGTERM cancels the common lifetime, drains HTTP, joins gateway/handlers, and closes the owned memory fanout. In-process fanout is local to this executable; cross-process examples use explicit Redis/Valkey/NATS drivers in the foundation's isolated authenticated module. IDs do not provide replay. The recorder example in the foundation module remains independently runnable without this server.
