# Codex socket transport design

## Purpose

A small Go library and command-line tool for local programs that need to find Codex sessions and queue messages for them through Codex's shared App Server, such as build watchers, deploy scripts and automation. The App Server is both the transport and the authority for thread operations.

The package does not start or supervise Codex sessions and does not touch session files. The design follows the shape of [`claude-code-socket-transport`](https://github.com/PeterSR/claude-code-socket-transport).

## API

The Go package `codexsock` exposes a client configured with a server address and a per-call timeout.

```go
client, err := codexsock.Dial(ctx, codexsock.Config{Address: "unix://"})
if err != nil {
    return err
}
defer client.Close()

result, err := client.Queue(ctx, threadID, codexsock.Message{
    Text: "The build completed successfully.",
}, codexsock.QueueOptions{})
```

- `ListThreads(ctx, options)` lists saved threads, or loaded threads with `LoadedOnly`. It returns IDs, names, cwd, timestamps and runtime status where available.
- `FindThread(ctx, idOrName)` prefers an ID match, then an exact name match, and returns `ErrAmbiguous` instead of choosing among several matches, or `ErrNotFound`.
- `ReadThread`, `Rename` and `Resume` use `thread/read`, `thread/name/set` and `thread/resume`. `Probe` is a read-only connection check.
- `Queue(ctx, threadID, message, options)` returns a `QueueResult` with a status, the client message ID (caller supplied or generated), the server submission ID when accepted, and a separate `ResumeError` when the optional resume request fails.
- `Steer(ctx, threadID, expectedTurnID, text)` is a separate operation for mid-turn steering. It requires a known active turn ID and surfaces server errors directly.

`Config.Timeout` is a per-call limit. It bounds the connection handshake and each RPC call. A caller bounds a whole operation with the deadline of the context it passes in.

## CLI

The executable is `codex-send`, named to avoid colliding with the Codex CLI.

- `codex-send list [--loaded]`
- `codex-send read --thread-id UUID`
- `codex-send probe`
- `codex-send send --thread-id UUID | --thread ID_OR_NAME --message TEXT | --stdin [--resume] [--client-id ID]`
- `codex-send steer --thread-id UUID --turn TURN_ID --message TEXT | --stdin`
- `codex-send rename --thread-id UUID | --thread ID_OR_NAME NAME`
- Common flags: `--remote unix://PATH`, `--json`, and `--timeout DURATION`, which bounds the operation after standard input has been read, including connecting (default 10s).

`send --json` always prints a `QueueResult` with status `queued`, `failed` or `unknown`, and exits nonzero for the last two. Queue and steer stay distinct commands so a caller knowingly selects queued or active-turn semantics.

## Transport and protocol

The App Server accepts WebSocket connections over its Unix socket, including the HTTP Upgrade handshake. Messages are JSON-RPC objects. A connection begins with `initialize`, followed by the `initialized` notification, and the client identifies itself as `codex-socket-transport` with its module version. Each request has an ID and receives a result or an error.

The client dials the Unix socket under a WebSocket handshake with a single reader goroutine that dispatches responses by request ID. Frames are limited to 4 MiB. Notifications and server requests are ignored, so the client never subscribes to approvals or dynamic tools. `Close` fails pending calls with `ErrClosed` and waits for the reader to stop. The client never reconnects and never replays a request. Resume may subscribe the connection to that thread's events, and a notification larger than the 4 MiB frame limit closes the connection, so a long-lived client should expect to dial again.

Methods used:

- `thread/loaded/list` for IDs currently resident in memory, and `thread/list` for saved threads, both paginated.
- `thread/read` and `thread/name/set` for inspection and naming.
- `thread/resume` for an explicit wake-up after queue acceptance.
- `turn/steer` for steering an active turn.
- `thread/queue/add` for queued input. In the 0.172.0 experimental schema it requires `threadId`, `clientUserMessageId` and `input` and returns `queuedSubmission`, so the connection enables `capabilities.experimentalApi`. The queue list, update, delete, reorder and start methods are deliberately not used, so one caller cannot change other pending inputs.

## Discovery and addressing

The client uses the App Server's own thread listing rather than scanning session files. A thread ID is the stable target. Names are user-facing and can be duplicated, so name lookup returns an ambiguity error when more than one thread has the exact name. Loaded IDs and saved results are merged, so a loaded thread without saved metadata still appears by ID.

Only `unix://` addresses are accepted. An explicit `unix://PATH` is made absolute. `unix://` alone resolves to `app-server-control/app-server-control.sock` under `CODEX_HOME`, or under `~/.codex` when it is unset. Codex 0.172.0 can publish a rendezvous symlink to its listener, and the client follows it before dialing. See [Codex socket resolution](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/app-server-transport/src/transport/mod.rs).

Listings stop after 100 pages of 100 rows. Beyond 10,000 threads the listing, and so a name lookup, fails with an error that suggests using the thread ID.

## Error model

Errors keep the operation and target and wrap the cause, so `errors.Is` and `errors.As` work. Callers can distinguish:

- an unreachable socket, a refused WebSocket upgrade or a failed initialization (returned by `Dial`)
- a JSON-RPC error returned by the server (`*RPCError`)
- `ErrNotFound` and `ErrAmbiguous` from name lookup
- a timeout or context cancellation
- `ErrClosed` after `Close`

Queue outcomes are explicit:

- `queued`: the server accepted the submission and returned a matching submission ID. It does not mean the thread has processed the message.
- `failed`: the message was definitely not queued (invalid input, a context cancelled before the write, or an invalid-request, unknown-method or invalid-params RPC error).
- `unknown`: the request may have reached the server (timeout, disconnect, other RPC errors, or an unusable reply). The caller keeps the correlation ID and checks the thread before sending again. The client never retries.

A successful steer means the active turn accepted the input, not that the requested change has completed.

## Security

The client uses only the local Unix socket and respects its filesystem permissions. It does not log message bodies. Incoming frames and pagination are bounded, and the CLI reads at most 1 MiB from standard input. Only `unix://` endpoints are accepted, so the package never exposes the socket through a network listener or connects to one.

## Compatibility

The App Server API is experimental and can change. The client sends an identifiable name and version at initialization and includes the server's user agent when a method is unsupported. It is tested against Codex CLI 0.172.0.

## Testing

Unit tests use a fake Unix-socket WebSocket server. They cover a socket path containing a space, concurrent and out-of-order calls, pagination, ambiguity handling, oversized frames, malformed acknowledgements, cancellation, closing with pending calls, and the CLI's JSON output and exit behavior. An opt-in test starts an isolated Codex App Server (see the README).
