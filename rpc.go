// Package codexsock is a client for a local Codex App Server. It connects over
// the server's Unix domain socket, speaks JSON-RPC over WebSocket, and offers
// thread discovery, naming, queued messages and mid-turn steering.
//
// Use Dial to open a Client, then call its methods. A Client supports
// concurrent calls and never reconnects or replays a request: after the
// connection drops, Dial again. Queued sends report one of three outcomes
// (see QueueStatus), and a caller must treat an unknown outcome as possibly
// delivered. The App Server API is experimental and can change between Codex
// releases.
package codexsock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// modulePath is this module's import path, used to find its version in the
// build information of a binary.
const modulePath = "github.com/PeterSR/codex-socket-transport"

// Version returns the version of this module as recorded in the running
// binary's build information. A build reports a VCS-derived version: a tag, or
// a pseudo-version that may end in +dirty. It returns "dev" when no version is
// recorded, for example under go test.
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	v := info.Main.Version
	if info.Main.Path != modulePath {
		v = ""
		for _, dep := range info.Deps {
			if dep.Path == modulePath {
				v = dep.Version
				break
			}
		}
	}
	if v == "" || v == "(devel)" {
		return "dev"
	}
	return v
}

// ErrClosed is returned by calls made after Close, and by calls still pending
// when Close runs.
var ErrClosed = errors.New("codexsock: client closed")

// Config configures Dial.
type Config struct {
	// Address is the App Server endpoint. It must be "unix://PATH" for an
	// explicit socket. An empty string or "unix://" selects the default
	// socket under $CODEX_HOME, or ~/.codex when CODEX_HOME is unset. Other
	// schemes are rejected.
	Address string
	// Timeout is a per-call limit, not an operation limit. It bounds the
	// connection handshake and each individual RPC call, so an operation that
	// makes several calls (such as FindThread) can take longer in total. Bound
	// a whole operation with the deadline of the context passed to it. A zero
	// or negative value means 5 seconds.
	Timeout time.Duration
}

// Client is an initialized connection to an App Server. Create it with Dial.
// Calls can run concurrently. After the connection closes, use Dial again; the
// client never replays requests.
//
// All calls share one connection. If the context of a call expires while its
// request is being written, the WebSocket library closes the whole connection,
// which fails every concurrent call. A call whose context expires while it
// waits for the write lock is reported as sent (so Queue reports an unknown
// outcome), which is pessimistic but safe.
type Client struct {
	ws        *websocket.Conn
	timeout   time.Duration
	userAgent string

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan reply
	done    chan struct{}
	readErr error

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// RPCError is a JSON-RPC error object returned by the App Server. Use
// errors.As to inspect Code.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("App Server RPC %d: %s", e.Code, e.Message) }

type reply struct {
	Result json.RawMessage `json:"result"`
	Error  *RPCError       `json:"error"`
}

func socketPath(address string) (string, error) {
	if address == "" {
		address = "unix://"
	}
	path, ok := strings.CutPrefix(address, "unix://")
	if !ok {
		return "", errors.New("expected unix:// or unix://PATH")
	}
	if path != "" {
		return filepath.Abs(path)
	}
	home := os.Getenv("CODEX_HOME")
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve Codex home: %w", err)
		}
		home = filepath.Join(userHome, ".codex")
	}
	return filepath.Abs(filepath.Join(home, "app-server-control", "app-server-control.sock"))
}

// Dial connects to the App Server named by cfg, performs the initialize
// handshake and returns a ready Client. The caller must Close it. Dial fails
// if the socket is unreachable, the WebSocket upgrade is refused or the
// server rejects initialization.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	path, err := socketPath(cfg.Address)
	if err != nil {
		return nil, err
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	// Codex may publish a rendezvous symlink so its listener can live at a
	// short path even when CODEX_HOME is deeply nested.
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	dialer := &net.Dialer{}
	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", path)
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	// A refused upgrade leaves the transport's idle connection behind. A
	// successful one is hijacked, so this affects only failed dials.
	defer httpClient.CloseIdleConnections()
	ws, _, err := websocket.Dial(ctx, "ws://localhost/", &websocket.DialOptions{HTTPClient: httpClient})
	if err != nil {
		return nil, fmt.Errorf("connect to App Server at %q: %w", path, err)
	}
	ws.SetReadLimit(4 << 20)
	c := &Client{ws: ws, timeout: cfg.Timeout, pending: make(map[uint64]chan reply), done: make(chan struct{})}
	go c.read()
	var info struct {
		UserAgent string `json:"userAgent"`
	}
	_, err = c.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "codex-socket-transport", "version": Version()},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, &info)
	if err == nil {
		err = ws.Write(ctx, websocket.MessageText, []byte(`{"method":"initialized"}`))
	}
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("initialize App Server: %w", err)
	}
	c.userAgent = info.UserAgent
	return c, nil
}

// Close closes the connection, fails pending calls with ErrClosed and waits
// for the reader goroutine to stop. It is safe to call more than once.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		// The server or the reader may already have dropped the connection.
		if err := c.ws.CloseNow(); !errors.Is(err, net.ErrClosed) {
			c.closeErr = err
		}
	})
	<-c.done
	return c.closeErr
}

func (c *Client) read() {
	defer close(c.done)
	for {
		_, msg, err := c.ws.Read(context.Background())
		if err != nil {
			c.readErr = err
			if c.closed.Load() {
				c.readErr = ErrClosed
			}
			return
		}
		var envelope struct {
			Method string          `json:"method"`
			ID     json.RawMessage `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *RPCError       `json:"error"`
		}
		if err := json.Unmarshal(msg, &envelope); err != nil {
			c.readErr = errors.New("invalid App Server message")
			_ = c.ws.CloseNow()
			return
		}
		// Notifications and server requests have a method. This client
		// never subscribes to interactive approvals or dynamic tools.
		var id uint64
		if envelope.Method != "" || len(envelope.ID) == 0 || json.Unmarshal(envelope.ID, &id) != nil {
			continue
		}
		c.mu.Lock()
		response := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if response != nil {
			response <- reply{Result: envelope.Result, Error: envelope.Error}
		}
	}
}

// call reports whether a request may have reached the wire. Even a failed
// WebSocket write can have sent a complete message before reporting failure.
func (c *Client) call(ctx context.Context, method string, params, out any) (bool, error) {
	if c.closed.Load() {
		return false, ErrClosed
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-c.done:
		return false, c.readErr
	default:
	}

	ch := make(chan reply, 1)
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()
	data, err := json.Marshal(struct {
		ID     uint64 `json:"id"`
		Method string `json:"method"`
		Params any    `json:"params"`
	}{id, method, params})
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := c.ws.Write(ctx, websocket.MessageText, data); err != nil {
		if c.closed.Load() {
			return true, fmt.Errorf("%s: %w", method, ErrClosed)
		}
		return true, fmt.Errorf("%s write: %w", method, err)
	}
	var res reply
	select {
	case res = <-ch:
	case <-ctx.Done():
		return true, fmt.Errorf("%s: %w", method, ctx.Err())
	case <-c.done:
		select {
		case res = <-ch:
		default:
			return true, fmt.Errorf("%s: %w", method, c.readErr)
		}
	}
	switch {
	case res.Error != nil:
		if res.Error.Code == -32601 && c.userAgent != "" {
			return true, fmt.Errorf("%s on %q: %w", method, c.userAgent, res.Error)
		}
		return true, fmt.Errorf("%s: %w", method, res.Error)
	case len(res.Result) == 0 || string(res.Result) == "null":
		return true, fmt.Errorf("%s: missing RPC result", method)
	case out != nil:
		if err := json.Unmarshal(res.Result, out); err != nil {
			return true, fmt.Errorf("%s: decode RPC result: %w", method, err)
		}
	}
	return true, nil
}
