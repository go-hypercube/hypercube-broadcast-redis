# Redis broadcasting

Standalone, ephemeral, exact-channel fanout for `github.com/go-hypercube/hypercube-broadcast`. Requires Go 1.27.5 and pinned `github.com/redis/go-redis/v9 v9.21.0`. No gateway or application is needed. No Streams, patterns, sharded Pub/Sub, publication retry, automatic recovery, durable replay, or delivery confirmation.

```go
f, err := redis.New(redis.Options{
    Fanout: broadcast.FanoutOptions{Namespace: "my-app"},
    ClientOptions: sdk.Options{Addr: "127.0.0.1:6379"},
})
// Handle err. Open with the subscription's complete lifetime, not a temporary
// establishment timeout. Subscribe waits for every exact acknowledgment.
sub, err := f.Open(lifetime)
err = sub.Subscribe(operation, "orders:1")
// Publish completed events directly, or use broadcast.NewService to complete
// missing ID/time and validate before submission. Call Receive from one goroutine.
```

Always handle errors. Close subscriptions first, then `f.Close(ctx)` with a finite budget. First Close permanently stops admission and interrupts transport I/O. A timed-out Close retains ownership; repeat Close to continue joining. Borrowed dialers, native OnConnect and context credential callbacks must honor contexts. Uncooperative callbacks retain their resources until they return; no detached worker pretends to terminate them. SDK clients/connections never escape this package.

`OptionsFromConfig` reads explicit `config.Config` values only: shared `BROADCAST_NAMESPACE`, `BROADCAST_FANOUT_TIMEOUT`, `BROADCAST_MAX_EVENT_BYTES`, `BROADCAST_FANOUT_BUFFER_EVENTS`, `BROADCAST_FANOUT_BUFFER_BYTES`; required `BROADCAST_REDIS_ADDR`; optional `_USERNAME`, `_PASSWORD`, `_DB`. DB accepts zero; Redis DB does not isolate ordinary Pub/Sub. Namespaces isolate deployments but do not authorize users. Present empty/invalid settings fail. TLS trust is configured through typed options, never environment inference.

## Native SDK policies

New snapshots options and does no network I/O. One owned lazy publishing connection is serialized behind a context-aware gate; each Open owns a separate connection, one low-level Receive demultiplexer and joined cleanup owner. Open sends PING and observes its response even with zero channels. Subscribe/Unsubscribe return only after every exact-topic response. A failed or ambiguous change terminates the entire session. Canceling a public Receive call does not close its native session.

The SDK's PubSub reconnects internally; an owned dial fence permits only its initial physical connection. All later dial requests fail without network I/O. The ordinary SDK pool can start a background `tryDial` worker when a Dialer returns an error. Physical dialing and verified TLS run synchronously under the public operation reservation, before SDK construction. Its dial adapter only hands off that prepared socket once; forbidden replacement requests return an inert `net.Conn` whose initialization reads/writes fail with a safely retained cause. This creates no replacement transport, cannot publish, and prevents that background recovery branch without modifying the SDK. Native queued-connection workers cannot execute borrowed dialers or TLS callbacks; cleanup retains those dependencies until the public preparation returns. A subsequent independent Publish call may create a fresh owner after failure; it never resubmits the previous event.

Driver-owned normalized native fields:

- `Protocol=2`, `MaxRetries=-1`, `DialerRetries=1` (the SDK interprets nonpositive dial retries as its default five attempts).
- `PoolSize=MaxActiveConns=MaxIdleConns=MaxConcurrentDials=1`, `MinIdleConns=0`; fixed `ReadBufferSize=WriteBufferSize=4096`.
- `ContextTimeoutEnabled=true`; Dial/Read/Write/Pool timeouts use the normalized fanout operation timeout. Low-level idle Receive passes no temporary read timeout.
- `ConnMaxIdleTime=-1`, `ConnMaxLifetime=ConnMaxLifetimeJitter=0`; no proactive socket replacement.
- `DisableIdentity=true`; `MaintNotificationsConfig.Mode=disabled`. The driver owns Dialer composition and reconnect policy.

Explicit maintenance-enable, push processors, streaming or context-free credentials providers, and native Limiter are rejected because they conflict with bounded owned work. CredentialsProviderContext and OnConnect remain borrowed. Other ordinary authentication/DB/network/name settings are preserved. Custom Dialer returns a raw transport; when TLSConfig is supplied the driver performs the verified handshake itself, then installs the plaintext ingress guard. Do not return an already-TLS-wrapped transport together with TLSConfig. InsecureSkipVerify is rejected.

TLS snapshots clone root/client pools, certificate DER/OCSP/SCT/signature collections, protocol/cipher/curve/ECH slices, and the deprecated certificate-selection map. Parsed certificate Leaf, opaque private keys, session cache and callbacks remain borrowed immutable or concurrency-safe objects; their internal mutexes are not copied.

## Bounds, errors and delivery

The streaming RESP2 guard validates lengths before exposing headers to the SDK. Payload cap is the configured MaxEventBytes; fixed metadata caps are 4096-byte lines/bulks, 16 KiB aggregate metadata, 64 elements per array, 256 values per frame and eight nested arrays. The guard operates above verified TLS. Its read-ahead buffer is 4096 bytes; native socket buffers are fixed separately. Queues retain only complete canonical encodings and charge their full sizes across all channels. Each dequeued event owns its Data. Overflow terminates the affected subscription, discards all queued events and leaves publication/other sessions running. A physical-topic/payload-channel mismatch terminates the session.

Backend errors have fixed printable operation text while errors.Is/As preserve native/context causes. Do not log unwrapped backend causes without applying application redaction. Definitive server errors are ErrRejected; establishment failures are ErrUnavailable; interruption after the actual PUBLISH write starts is ErrSubmissionUncertain with its causes. No automatic retry occurs. A successful observed integer (including zero subscribers) wins racing cancellation. Success acknowledges backend submission, not subscriber receipt or execution.

## Verification and release

Set `BROADCAST_TEST_REDIS_ADDR=127.0.0.1:16379` for real-service tests. An explicitly configured endpoint must work; tests never skip a failed configured service. Without that variable only real-service cases skip. Unit/RESP/TLS fixtures still run and bind ephemeral loopback listeners.

Run `go mod tidy`, `make fmt`, `make lint`, `make test`, and `go test -mod=readonly -race -count=1 -timeout=5m ./...` with the test endpoint exported. These tests require socket access in the execution environment. Test fixtures never need production credentials.

This checkout's relative module replacements are for coordinated sibling development. Publish the foundation module first; replace the foundation placeholder with its published version and remove local replacements before a coordinated driver release. No modules have been published by this implementation session. CI/release acceptance is completed in foundation F12.
