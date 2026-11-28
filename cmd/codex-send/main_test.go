package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/PeterSR/codex-socket-transport/internal/fakeserver"
)

const id = "00000000-0000-7000-a000-000000000001"

func runCLI(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := run(ctx, args, strings.NewReader(stdin), &out)
	return out.String(), err
}

func queueServer(t *testing.T, mode string) string {
	return fakeserver.New(t, func(ws *websocket.Conn, req fakeserver.Request) {
		if req.Method != "thread/queue/add" {
			return
		}
		switch mode {
		case "disconnect":
			_ = ws.CloseNow()
		case "rejected":
			_ = wsjson.Write(context.Background(), ws, map[string]any{"id": req.ID, "error": map[string]any{"code": -32602, "message": "bad target"}})
		default:
			fakeserver.Respond(ws, req.ID, map[string]any{"queuedSubmission": map[string]any{"id": "sub-1", "clientUserMessageId": req.Params["clientUserMessageId"]}})
		}
	})
}

func TestSendQueued(t *testing.T) {
	addr := queueServer(t, "ok")
	got, err := runCLI(t, "hello", "send", "--json", "--remote", addr, "--thread-id", id, "--stdin", "--client-id", "c1")
	want := `{"status":"queued","clientMessageId":"c1","submissionId":"sub-1"}` + "\n"
	if err != nil || got != want {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestSendFailed(t *testing.T) {
	unreachable := "unix://" + filepath.Join(t.TempDir(), "none.sock")
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"bad thread id", []string{"--remote", "unix://", "--thread-id", "nope", "--message", "x", "--client-id", "c1"}, `{"status":"failed","clientMessageId":"c1"}`},
		{"unreachable socket", []string{"--remote", unreachable, "--thread-id", id, "--message", "x", "--client-id", "c1"}, `{"status":"failed","clientMessageId":"c1"}`},
		{"rpc invalid params", []string{"--remote", queueServer(t, "rejected"), "--thread-id", id, "--message", "x", "--client-id", "c1"}, `{"status":"failed","clientMessageId":"c1"}`},
		{"empty message", []string{"--remote", unreachable, "--thread-id", id, "--message", "  "}, `{"status":"failed"}`},
		{"bad flag", []string{"--bogus", "--json"}, `{"status":"failed"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := runCLI(t, "", append([]string{"send", "--json"}, c.args...)...)
			if err == nil || got != c.want+"\n" {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}

func TestSendRPCErrorMessage(t *testing.T) {
	_, err := runCLI(t, "", "send", "--json", "--remote", queueServer(t, "rejected"), "--thread-id", id, "--message", "x")
	want := `queue on thread "` + id + `": queue/add: App Server RPC -32602: bad target`
	want = strings.Replace(want, "queue/add", "thread/queue/add", 1)
	if err == nil || err.Error() != want {
		t.Fatalf("got %v", err)
	}
}

func TestSendUnknown(t *testing.T) {
	addr := queueServer(t, "disconnect")
	got, err := runCLI(t, "", "send", "--json", "--remote", addr, "--thread-id", id, "--message", "x", "--client-id", "c1")
	want := `{"status":"unknown","clientMessageId":"c1"}` + "\n"
	if err == nil || got != want {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestReadOutput(t *testing.T) {
	addr := fakeserver.New(t, func(ws *websocket.Conn, req fakeserver.Request) {
		if req.Method == "thread/read" {
			fakeserver.Respond(ws, req.ID, map[string]any{"thread": map[string]any{
				"id": id, "cwd": "/work", "status": map[string]any{"type": "idle"}, "ignored": true,
			}})
		}
	})
	got, err := runCLI(t, "", "read", "--json", "--remote", addr, "--thread-id", id)
	want := `{"id":"` + id + `","cwd":"/work","status":{"type":"idle"}}` + "\n"
	if err != nil || got != want {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestStdinTooLarge(t *testing.T) {
	big := strings.Repeat("a", 1<<20+1)
	got, err := runCLI(t, big, "send", "--json", "--remote", "unix://", "--thread-id", id, "--stdin", "--client-id", "c1")
	want := `{"status":"failed","clientMessageId":"c1"}` + "\n"
	if err == nil || err.Error() != "standard input exceeds 1 MiB" || got != want {
		t.Fatalf("got %q, %v", got, err)
	}
	// Exactly 1 MiB is accepted.
	addr := queueServer(t, "ok")
	got, err = runCLI(t, strings.Repeat("a", 1<<20), "send", "--json", "--remote", addr, "--thread-id", id, "--stdin", "--client-id", "c1")
	if err != nil || !strings.Contains(got, `"status":"queued"`) {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestRenameJSON(t *testing.T) {
	addr := fakeserver.New(t, func(ws *websocket.Conn, req fakeserver.Request) {
		if req.Method == "thread/name/set" {
			fakeserver.Respond(ws, req.ID, map[string]any{})
		}
	})
	got, err := runCLI(t, "", "rename", "--json", "--remote", addr, "--thread-id", id, "New name")
	want := `{"id":"` + id + `","name":"New name"}` + "\n"
	if err != nil || got != want {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestValidationBeforeDial(t *testing.T) {
	unreachable := "unix://" + filepath.Join(t.TempDir(), "none.sock")
	cases := [][]string{
		{"steer", "--thread-id", id, "--message", "x"},
		{"steer", "--thread-id", id, "--turn", "t1", "--message", ""},
		{"rename", "--thread-id", id, " "},
	}
	for _, args := range cases {
		_, err := runCLI(t, "", append(args, "--remote", unreachable)...)
		if err == nil || strings.Contains(err.Error(), "connect") {
			t.Fatalf("%v: got %v", args, err)
		}
	}
}

func TestHelpAndVersion(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"-h"}, {"--help"}, {}, {"send", "-h"}} {
		got, err := runCLI(t, "", args...)
		if err != nil || !strings.HasPrefix(got, "Usage: codex-send") {
			t.Fatalf("%v: %q, %v", args, got, err)
		}
	}
	got, err := runCLI(t, "", "--version")
	if err != nil || got != "codex-send dev\n" {
		t.Fatalf("version: %q, %v", got, err)
	}
}

func TestTimeoutFlag(t *testing.T) {
	addr := fakeserver.New(t, func(*websocket.Conn, fakeserver.Request) {})
	start := time.Now()
	_, err := runCLI(t, "", "probe", "--remote", addr, "--timeout", "200ms")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 3*time.Second {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
	if _, err := runCLI(t, "", "probe", "--timeout", "0s"); err == nil {
		t.Fatal("zero timeout accepted")
	}
}
