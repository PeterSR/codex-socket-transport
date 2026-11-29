# Codex socket transport

Go client and `codex-send` CLI for discovering and messaging sessions on a
running local Codex App Server. Use a shared App Server that can see the threads
you want to address.

Requires Go 1.25 or newer. Tested on Linux with Codex CLI **0.172.0**. Queue
submission uses the experimental App Server API. Default socket resolution
follows the corresponding [Codex
source](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/app-server-transport/src/transport/mod.rs).

```sh
go install github.com/PeterSR/codex-socket-transport/cmd/codex-send@latest
go get github.com/PeterSR/codex-socket-transport   # the Go library
codex-send list --loaded
codex-send send --thread 'Build monitor' --message 'The build finished.' --json
codex-send rename --thread 'Build monitor' 'Release monitor'
```

All commands accept `--remote unix:///path/to/server.sock` and `--timeout
DURATION`, which limits the operation after standard input has been read,
including connecting (default `10s`). `codex-send --version` and `codex-send
help` print the version and usage. The default `unix://` resolves to
`app-server-control/app-server-control.sock` under `CODEX_HOME` or `~/.codex`.
For the Go API, use `codexsock.Dial` and close the client when finished. It
supports concurrent calls and leaves reconnects to the caller.

- `list` uses the server's normal saved-thread listing. `list --loaded` uses
  the loaded-thread registry. `read --thread-id UUID` prints one thread as
  JSON. `probe` checks that the server responds.
- `send --thread ID_OR_NAME` resolves an exact name and reports ambiguity.
  Scripts can pin a UUID with `--thread-id` and use `--stdin` to keep the
  message out of the process arguments. `--client-id` sets the correlation ID.
- `send --json` reports `queued`, `failed`, or `unknown`. `queued` includes
  both IDs and means the server accepted the submission. An idle thread may
  consume it immediately. `--resume` requests a separate wake-up after queue
  acceptance and reports a failed wake-up in `resumeError`. An unknown
  outcome exits nonzero. Check the thread before sending again.
- `steer --thread-id UUID --turn TURN_ID --message TEXT` targets a known active
  turn. Ordinary sends use the queue.
- The App Server has no per-message delivery receipts in 0.172.0.

In the Go API, `Config.Timeout` limits each call, not a whole operation. Bound
an operation with the deadline of the context you pass in. Name lookup and
listing support up to 10,000 threads; use a thread ID beyond that. See
[DESIGN.md](DESIGN.md) for the protocol and error model.

Run `go test -race ./...` for the socket tests. Set `CODEX_SOCKET_TEST_BIN` to an
absolute Codex executable path to include the isolated App Server test. Set
`CODEX_SEND_TEST_BIN` to a built `codex-send` to exercise its JSON and stdin
interface against the same server.

## License

MIT, see [LICENSE](LICENSE).
