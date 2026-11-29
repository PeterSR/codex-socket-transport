// Package fakeserver is a test helper that serves a minimal Codex App Server
// over a Unix socket.
package fakeserver

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// Request is one JSON-RPC request received by the fake server.
type Request struct {
	ID     uint64         `json:"id"`
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

// New starts a fake App Server and returns its "unix://PATH" address. It
// answers initialize itself and passes every other request to handle. The
// socket path contains a space on purpose. The server stops when the test
// ends.
func New(t *testing.T, handle func(*websocket.Conn, Request)) string {
	t.Helper()
	// t.TempDir paths embed the test name and can exceed the Unix socket path
	// length limit (about 108 bytes), so use a short directory instead.
	dir, err := os.MkdirTemp("", "cs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "with space.sock")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ws.SetReadLimit(4 << 20)
		for {
			var req Request
			if wsjson.Read(r.Context(), ws, &req) != nil {
				return
			}
			switch req.Method {
			case "initialize":
				Respond(ws, req.ID, map[string]any{})
			case "initialized":
			default:
				handle(ws, req)
			}
		}
	})
	server := &http.Server{Handler: h}
	go server.Serve(l)
	t.Cleanup(func() { server.Close() })
	return "unix://" + path
}

// Respond sends a successful JSON-RPC result for request id.
func Respond(ws *websocket.Conn, id uint64, v any) {
	_ = wsjson.Write(context.Background(), ws, map[string]any{"id": id, "result": v})
}
