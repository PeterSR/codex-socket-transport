package codexsock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PeterSR/codex-socket-transport/internal/fakeserver"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	testID  = "00000000-0000-7000-a000-000000000001"
	testID2 = "00000000-0000-7000-a000-000000000002"
)

type testRequest = fakeserver.Request

var (
	fakeServer = fakeserver.New
	respond    = fakeserver.Respond
)

func TestFailedDialsDoNotLeakGoroutines(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	hs := &http.Server{Handler: http.NotFoundHandler()}
	go hs.Serve(ln)
	defer hs.Close()
	dial := func() {
		if _, err := Dial(context.Background(), Config{Address: "unix://" + sock, Timeout: 2 * time.Second}); err == nil {
			t.Fatal("dial against 404 server succeeded")
		}
	}
	dial() // warm up lazily started goroutines
	settle := func() int {
		n := runtime.NumGoroutine()
		for range 50 {
			time.Sleep(20 * time.Millisecond)
			if m := runtime.NumGoroutine(); m < n {
				n = m
			}
		}
		return n
	}
	before := settle()
	for range 50 {
		dial()
	}
	if after := settle(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d after failed dials", before, after)
	}
}

func TestConcurrentCallsAndPagination(t *testing.T) {
	var waiting *testRequest
	addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
		switch req.Method {
		case "thread/list":
			if req.Params["cursor"] == nil {
				respond(ws, req.ID, map[string]any{"data": []Thread{{ID: testID, Name: "duplicate"}}, "nextCursor": "two"})
			} else {
				respond(ws, req.ID, map[string]any{"data": []Thread{{ID: testID2, Name: "duplicate"}}})
			}
		case "thread/loaded/list":
			respond(ws, req.ID, map[string]any{"data": []string{}})
		case "thread/read":
			if waiting == nil {
				waiting = &req
				return
			}
			for _, current := range []testRequest{req, *waiting} {
				respond(ws, current.ID, map[string]any{"thread": Thread{ID: current.Params["threadId"].(string)}})
			}
		}
	})
	ctx := context.Background()
	c, err := Dial(ctx, Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.FindThread(ctx, "duplicate"); !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("lookup: %v", err)
	}
	var wg sync.WaitGroup
	for _, id := range []string{testID, testID2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := c.ReadThread(ctx, id)
			if err != nil || got.ID != id {
				t.Errorf("read %s: %+v %v", id, got, err)
			}
		}()
	}
	wg.Wait()
}

func TestQueueOutcomes(t *testing.T) {
	for _, mode := range []string{"accepted", "disconnect", "timeout", "invalid", "oversized", "rejected"} {
		t.Run(mode, func(t *testing.T) {
			addr := fakeServer(t, func(ws *websocket.Conn, req testRequest) {
				switch req.Method {
				case "thread/queue/add":
					switch mode {
					case "disconnect":
						_ = ws.CloseNow()
					case "timeout":
					case "oversized":
						respond(ws, req.ID, strings.Repeat("x", 4<<20))
					case "rejected":
						_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32602, Message: "bad target"}})
					default:
						id := req.Params["clientUserMessageId"]
						if mode == "invalid" {
							id = "wrong"
						}
						respond(ws, req.ID, map[string]any{"queuedSubmission": map[string]any{"id": "submission", "clientUserMessageId": id}})
					}
				case "thread/resume":
					_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": RPCError{Code: -32602, Message: "cannot resume"}})
				}
			})
			c, err := Dial(context.Background(), Config{Address: addr})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			got, err := c.Queue(ctx, testID, Message{Text: "test", ClientMessageID: "test-id"}, QueueOptions{Resume: true})
			switch mode {
			case "accepted":
				if err != nil || got.Status != QueueAccepted || got.ResumeError == "" || got.SubmissionID != "submission" {
					t.Fatalf("%+v %v", got, err)
				}
			case "rejected":
				if err == nil || got.Status != QueueFailed {
					t.Fatalf("%+v %v", got, err)
				}
			default:
				if err == nil || got.Status != QueueUnknown || got.ClientMessageID != "test-id" {
					t.Fatalf("%+v %v", got, err)
				}
			}
		})
	}
}

// An opt-in test with an isolated Codex home, provider and private socket.
func TestLiveAppServer(t *testing.T) {
	bin := os.Getenv("CODEX_SOCKET_TEST_BIN")
	if bin == "" {
		t.Skip("set CODEX_SOCKET_TEST_BIN to an absolute path to Codex")
	}
	d, err := os.MkdirTemp("/tmp", "cs-live-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	t.Setenv("CODEX_HOME", d)
	t.Setenv("TMPDIR", d)
	t.Setenv("CODEX_REMOTE_CONTROL_DISABLED", "1")
	started := make(chan struct{}, 1)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case started <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	t.Cleanup(provider.Close)
	config := fmt.Sprintf(`model_provider = "local_stub"
[model_providers.local_stub]
name = "Local stub"
base_url = "%s/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
`, provider.URL)
	if err := os.WriteFile(filepath.Join(d, "config.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(d, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	startServer := func() (*Client, func()) {
		cmd := exec.CommandContext(ctx, bin, "app-server", "--listen", "unix://")
		cmd.Dir, cmd.Stdout, cmd.Stderr = d, log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stop := sync.OnceFunc(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		t.Cleanup(stop)
		var err error
		for range 40 {
			var client *Client
			client, err = Dial(ctx, Config{Timeout: time.Second})
			if err == nil {
				t.Cleanup(func() { _ = client.Close() })
				return client, stop
			}
			time.Sleep(50 * time.Millisecond)
		}
		data, _ := os.ReadFile(log.Name())
		t.Fatalf("%v\n%s", err, data)
		return nil, nil
	}
	c, stop := startServer()
	var start struct{ Thread Thread }
	if _, err := c.call(ctx, "thread/start", map[string]any{"cwd": d}, &start); err != nil {
		t.Fatal(err)
	}
	id := start.Thread.ID
	if err := c.Rename(ctx, id, "Isolated socket test"); err != nil {
		t.Fatal(err)
	}
	got, err := c.ListThreads(ctx, ListOptions{LoadedOnly: true})
	if err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("loaded: %+v %v", got, err)
	}
	var second struct{ Thread Thread }
	if _, err := c.call(ctx, "thread/start", map[string]any{"cwd": d}, &second); err != nil {
		t.Fatal(err)
	}
	got, err = c.ListThreads(ctx, ListOptions{LoadedOnly: true})
	if err != nil || len(got) != 2 || second.Thread.ID == id {
		t.Fatalf("two loaded threads: %+v %v", got, err)
	}
	text := "Isolated queue test"
	res, err := c.Queue(ctx, id, Message{Text: text}, QueueOptions{})
	if err != nil || res.Status != QueueAccepted {
		t.Fatalf("queue: %+v %v", res, err)
	}
	var queue json.RawMessage
	if _, err := c.call(ctx, "thread/queue/list", map[string]string{"threadId": id}, &queue); err != nil {
		t.Fatal(err)
	}

	select {
	case <-started:
	case <-time.After(8 * time.Second):
		t.Fatal("idle queue did not start a request to the local model stub")
	}
	var current struct {
		Thread struct {
			Turns []struct {
				ID     string
				Status string
			}
		}
	}
	if _, err := c.call(ctx, "thread/read", map[string]any{"threadId": id, "includeTurns": true}, &current); err != nil {
		t.Fatal(err)
	}
	var activeID string
	for _, turn := range current.Thread.Turns {
		if turn.Status == "inProgress" {
			activeID = turn.ID
		}
	}
	if activeID == "" {
		t.Fatalf("no active turn in %+v", current)
	}
	if _, err := c.Steer(ctx, id, testID, text); err == nil {
		t.Fatal("steer unexpectedly accepted a stale turn ID")
	}
	if got, err := c.Steer(ctx, id, activeID, "Isolated steer test"); err != nil || got != activeID {
		t.Fatalf("steer: %q %v", got, err)
	}
	direct, err := c.Queue(ctx, id, Message{Text: "Isolated active queue test"}, QueueOptions{Resume: true})
	if err != nil || direct.Status != QueueAccepted || direct.ResumeError != "" {
		t.Fatalf("active queue with resume: %+v %v", direct, err)
	}
	if sendBin := os.Getenv("CODEX_SEND_TEST_BIN"); sendBin != "" {
		correlation := strings.Repeat("a", 64)
		send := exec.CommandContext(ctx, sendBin, "send", "--json", "--thread-id", id, "--client-id", correlation, "--stdin")
		send.Stdin = strings.NewReader("Isolated codex-send test")
		raw, err := send.Output()
		var result QueueResult
		if err != nil || json.Unmarshal(raw, &result) != nil || result.Status != QueueAccepted || result.SubmissionID == "" || result.ClientMessageID != correlation {
			t.Fatalf("codex-send JSON: %s %v", raw, err)
		}
	}
	cli := exec.CommandContext(ctx, bin, "queue", "--remote", "unix://", "--thread", id, "--message", "Isolated built-in CLI test", "--resume")
	cli.Dir = d
	if out, err := cli.CombinedOutput(); err != nil {
		t.Fatalf("built-in queue: %v\n%s", err, out)
	}
	if _, err := c.call(ctx, "thread/queue/list", map[string]string{"threadId": id}, &queue); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(queue, []byte(direct.SubmissionID)) || !bytes.Contains(queue, []byte("Isolated built-in CLI test")) {
		t.Fatalf("active queue lacks the expected submissions: %s", queue)
	}
	threads, err := c.ListThreads(ctx, ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, thread := range threads {
		if thread.ID == id && thread.Name == "Isolated socket test" {
			found = true
		}
	}
	if !found {
		t.Fatalf("saved threads lack expected id and name: %+v", threads)
	}
	_ = c.Close()
	stop()
	c, _ = startServer()
	thread, err := c.ReadThread(ctx, id)
	if err != nil || thread.Status.Type != "notLoaded" {
		t.Fatalf("after restart: %+v %v", thread, err)
	}
	res, err = c.Queue(ctx, id, Message{Text: "Isolated unloaded queue test"}, QueueOptions{Resume: true})
	if err != nil || res.Status != QueueAccepted || res.ResumeError != "" {
		t.Fatalf("unloaded queue and resume: %+v %v", res, err)
	}
}
