package codexsock

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestSocketPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	got, err := socketPath("unix://")
	want := filepath.Join(home, "app-server-control", "app-server-control.sock")
	if err != nil || got != want {
		t.Fatalf("CODEX_HOME: %q %v", got, err)
	}
	if got, err = socketPath(""); err != nil || got != want {
		t.Fatalf("empty address: %q %v", got, err)
	}

	userHome := t.TempDir()
	t.Setenv("CODEX_HOME", "")
	t.Setenv("HOME", userHome)
	got, err = socketPath("unix://")
	want = filepath.Join(userHome, ".codex", "app-server-control", "app-server-control.sock")
	if err != nil || got != want {
		t.Fatalf("default home: %q %v", got, err)
	}

	got, err = socketPath("unix://rel/x.sock")
	cwd, _ := os.Getwd()
	if err != nil || got != filepath.Join(cwd, "rel", "x.sock") {
		t.Fatalf("relative: %q %v", got, err)
	}
	if got, err = socketPath("unix:///abs/x.sock"); err != nil || got != "/abs/x.sock" {
		t.Fatalf("absolute: %q %v", got, err)
	}
	for _, bad := range []string{"ws://localhost:1", "http://x", "/tmp/x.sock", "tcp://x"} {
		if _, err := socketPath(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestCloseFailsPendingCalls(t *testing.T) {
	addr := fakeServer(t, func(*websocket.Conn, testRequest) {})
	c, err := Dial(context.Background(), Config{Address: addr, Timeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 1)
	go func() { errs <- c.Probe(context.Background()) }()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	_ = c.Close()
	select {
	case err := <-errs:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("pending call: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pending call not failed by Close")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Close was slow")
	}
	if err := c.Probe(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after Close: %v", err)
	}
	_ = c.Close() // idempotent
}

func TestQueueCancelledBeforeWrite(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) { t.Errorf("unexpected request %s", req.Method) })
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := c.Queue(ctx, testID, Message{Text: "x", ClientMessageID: "c1"}, QueueOptions{})
	if err == nil || got.Status != QueueFailed || got.ClientMessageID != "c1" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestQueueInternalErrorIsUnknown(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32603, Message: "internal"}})
	})
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.Queue(context.Background(), testID, Message{Text: "x"}, QueueOptions{})
	var rpc *RPCError
	if !errors.As(err, &rpc) || rpc.Code != -32603 || got.Status != QueueUnknown || got.ClientMessageID == "" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestRenameResumeValidation(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) { t.Errorf("unexpected request %s", req.Method) })
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	if c.Rename(ctx, "bad", "name") == nil || c.Rename(ctx, testID, "  ") == nil || c.Resume(ctx, "bad") == nil {
		t.Fatal("invalid input accepted")
	}
}

func TestListLimitError(t *testing.T) {
	n := 0
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		n++
		respond(ws, req.ID, map[string]any{"data": []Thread{{ID: "t"}}, "nextCursor": strings.Repeat("c", n)})
	})
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.ListThreads(context.Background(), ListOptions{})
	if err == nil || !strings.Contains(err.Error(), "more than 10000 threads") {
		t.Fatalf("got %v", err)
	}
}
