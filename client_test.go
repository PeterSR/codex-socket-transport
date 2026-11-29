package codexsock

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

func TestCloseAfterServerDropIsNil(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) { _ = ws.CloseNow() })
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Probe(context.Background())
	<-c.done
	if err := c.Close(); err != nil {
		t.Fatalf("Close after server drop: %v", err)
	}
}

func TestCloseDuringWritesReportsErrClosed(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {})
	c, err := Dial(context.Background(), Config{Address: addr, Timeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("x", 1<<20)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				res, err := c.Queue(context.Background(), testID, Message{Text: text}, QueueOptions{})
				if res.Status != QueueUnknown && res.Status != QueueFailed {
					t.Errorf("status %q, want unknown or failed", res.Status)
					return
				}
				if err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("want ErrClosed, got %v", err)
					return
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	_ = c.Close()
	wg.Wait()
}

func TestSteer(t *testing.T) {
	cases := []struct {
		name    string
		mode    string
		wantErr string
	}{
		{"success", "ok", ""},
		{"turn mismatch", "mismatch", "lacks matching turn ID"},
		{"rejected", "rejected", "App Server RPC -32602"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
				if req.Method != "turn/steer" {
					return
				}
				if req.Params["expectedTurnId"] != "turn-1" || req.Params["threadId"] != testID {
					t.Errorf("params %v", req.Params)
				}
				switch tc.mode {
				case "mismatch":
					respond(ws, req.ID, map[string]any{"turnId": "other"})
				case "rejected":
					_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32602, Message: "no active turn"}})
				default:
					respond(ws, req.ID, map[string]any{"turnId": "turn-1"})
				}
			})
			c, err := Dial(context.Background(), Config{Address: addr})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			got, err := c.Steer(context.Background(), testID, "turn-1", "go left")
			if tc.wantErr == "" {
				if err != nil || got != "turn-1" {
					t.Fatalf("%q %v", got, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestListThreadsLoadedOnly(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		switch req.Method {
		case "thread/loaded/list":
			respond(ws, req.ID, map[string]any{"data": []string{testID, testID2, "not-a-uuid"}})
		case "thread/read":
			if req.Params["threadId"] == testID {
				respond(ws, req.ID, map[string]any{"thread": Thread{ID: testID, Name: "named"}})
				return
			}
			_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32602, Message: "no rollout"}})
		default:
			t.Errorf("unexpected %s", req.Method)
		}
	})
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.ListThreads(context.Background(), ListOptions{LoadedOnly: true})
	if err != nil || len(got) != 3 || got[0].Name != "named" || got[1].ID != testID2 || got[1].Name != "" || got[2].ID != "not-a-uuid" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestFindThreadUUIDFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		listed []Thread
		want   error
	}{
		{"found by listing", []Thread{{ID: testID, Name: "listed"}}, nil},
		{"not found", nil, ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
				switch req.Method {
				case "thread/read":
					_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32602, Message: "not loaded"}})
				case "thread/list":
					respond(ws, req.ID, map[string]any{"data": append([]Thread{}, tc.listed...)})
				case "thread/loaded/list":
					respond(ws, req.ID, map[string]any{"data": []string{}})
				}
			})
			c, err := Dial(context.Background(), Config{Address: addr})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			got, err := c.FindThread(context.Background(), testID)
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("got %v", err)
				}
				return
			}
			if err != nil || got.Name != "listed" {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
}

func TestFindThreadOtherReadErrorPropagates(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32603, Message: "boom"}})
	})
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var rpc *RPCError
	if _, err := c.FindThread(context.Background(), testID); !errors.As(err, &rpc) || rpc.Code != -32603 {
		t.Fatalf("got %v", err)
	}
}

func TestReadThreadRejectsInvalidID(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) { t.Errorf("unexpected request %s", req.Method) })
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ReadThread(context.Background(), "nope"); err == nil {
		t.Fatal("invalid id accepted")
	}
}

func TestRepeatedCursor(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		respond(ws, req.ID, map[string]any{"data": []Thread{{ID: "t"}}, "nextCursor": "same"})
	})
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.ListThreads(context.Background(), ListOptions{})
	if err == nil || !strings.Contains(err.Error(), "repeated a pagination cursor") {
		t.Fatalf("got %v", err)
	}
}

func TestNullResult(t *testing.T) {
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) { respond(ws, req.ID, nil) })
	c, err := Dial(context.Background(), Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Probe(context.Background()); err == nil || !strings.Contains(err.Error(), "missing RPC result") {
		t.Fatalf("got %v", err)
	}
}
