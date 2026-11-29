package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode"

	codexsock "github.com/PeterSR/codex-socket-transport"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, display(err.Error()))
		os.Exit(1)
	}
}

const usage = `Usage: codex-send COMMAND [flags]

Commands:
  list [--loaded]                         list threads
  read   --thread-id UUID                 print one thread as JSON
  probe                                   check that the server responds
  send   --thread-id UUID --message TEXT  queue a message (or --stdin)
  steer  --thread-id UUID --turn ID --message TEXT
  rename --thread-id UUID NAME
  help, --version

read, send, steer and rename also accept --thread ID_OR_NAME instead of
--thread-id.

Common flags: --remote unix://PATH, --json, --timeout DURATION (default 10s)
`

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(out, usage)
		return nil
	}
	switch args[0] {
	case "help", "--help", "-h", "-help":
		fmt.Fprint(out, usage)
		return nil
	case "--version", "-version", "version":
		_, err := fmt.Fprintf(out, "codex-send %s\n", codexsock.Version())
		return err
	}
	command := args[0]
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	remote := f.String("remote", "unix://", "App Server Unix endpoint")
	jsonOutput := f.Bool("json", false, "output JSON")
	timeout := f.Duration("timeout", 10*time.Second, "limit for the operation after reading standard input, including connecting")
	var loaded, resume, stdin bool
	var target, id, turn, message, clientID string
	switch command {
	case "list":
		f.BoolVar(&loaded, "loaded", false, "list loaded threads only")
	case "read", "send", "steer", "rename":
		f.StringVar(&target, "thread", "", "thread ID or exact name")
		f.StringVar(&id, "thread-id", "", "pinned thread UUID")
		switch command {
		case "send", "steer":
			f.StringVar(&message, "message", "", "message text")
			f.BoolVar(&stdin, "stdin", false, "read message from standard input")
			if command == "send" {
				f.BoolVar(&resume, "resume", false, "try to resume after queueing")
				f.StringVar(&clientID, "client-id", "", "client message ID")
			} else {
				f.StringVar(&turn, "turn", "", "expected active turn ID")
			}
		}
	case "probe":
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	encode := json.NewEncoder(out).Encode
	fail := func(err error) error {
		if command == "send" && *jsonOutput {
			if writeErr := encode(codexsock.QueueResult{Status: codexsock.QueueFailed, ClientMessageID: clientID}); writeErr != nil {
				return writeErr
			}
		}
		return err
	}
	if err := f.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(out, usage)
			return nil
		}
		// Flags after the failing one were never parsed, so look for --json
		// and --client-id by hand to keep the JSON contract.
		// Best effort: skip the value of a flag that takes one.
		rest := args[1:]
		for i := 0; i < len(rest); i++ {
			a := rest[i]
			if a == "--" {
				break
			}
			if !strings.HasPrefix(a, "-") {
				continue
			}
			name, value, hasValue := strings.Cut(trimDashes(a), "=")
			switch {
			case name == "json":
				// The last occurrence wins, like the flag package.
				if !hasValue {
					*jsonOutput = true
				} else if b, perr := strconv.ParseBool(value); perr == nil {
					*jsonOutput = b
				}
			case name == "client-id":
				if !hasValue && i+1 < len(rest) {
					value = rest[i+1]
				}
				clientID = value
				if !hasValue {
					i++
				}
			case !hasValue && valueFlags[name]:
				i++
			}
		}
		return fail(err)
	}
	if *timeout <= 0 {
		return fail(errors.New("--timeout must be positive"))
	}
	if command == "rename" && f.NArg() != 1 || command != "rename" && f.NArg() != 0 {
		return fail(errors.New("rename requires one positional name; other commands take flags only"))
	}
	switch command {
	case "read", "send", "steer", "rename":
		if (target == "") == (id == "") {
			return fail(errors.New("specify either --thread ID_OR_NAME or --thread-id UUID"))
		}
		if id != "" && !codexsock.ValidThreadID(id) {
			return fail(errors.New("--thread-id must be a UUID"))
		}
	}
	if stdin {
		if message != "" {
			return fail(errors.New("choose one of --message and --stdin"))
		}
		const maxText = 1 << 20
		data, err := io.ReadAll(io.LimitReader(in, maxText+1))
		if err != nil {
			return fail(err)
		}
		if len(data) > maxText {
			return fail(errors.New("standard input exceeds 1 MiB"))
		}
		message = string(data)
	}
	switch command {
	case "send", "steer":
		if strings.TrimSpace(message) == "" {
			return fail(errors.New("message must not be empty"))
		}
		if command == "steer" && turn == "" {
			return fail(errors.New("steer requires --turn"))
		}
	case "rename":
		if strings.TrimSpace(f.Arg(0)) == "" {
			return fail(errors.New("rename requires a nonempty name"))
		}
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	c, err := codexsock.Dial(ctx, codexsock.Config{Address: *remote, Timeout: *timeout})
	if err != nil {
		return fail(err)
	}
	defer c.Close()
	if target != "" {
		t, err := c.FindThread(ctx, target)
		if err != nil {
			return fail(err)
		}
		id = t.ID
	}
	switch command {
	case "list":
		ts, err := c.ListThreads(ctx, codexsock.ListOptions{LoadedOnly: loaded})
		if err != nil {
			return err
		}
		if ts == nil {
			ts = []codexsock.Thread{}
		}
		if *jsonOutput {
			return encode(ts)
		}
		w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tSTATUS\tNAME\tCWD")
		for _, t := range ts {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", display(t.ID), display(t.Status.Type), display(t.Name), display(t.CWD))
		}
		return w.Flush()
	case "probe":
		return c.Probe(ctx)
	case "read":
		t, err := c.ReadThread(ctx, id)
		if err != nil {
			return err
		}
		return encode(t)
	case "rename":
		if err := c.Rename(ctx, id, f.Arg(0)); err != nil {
			return err
		}
		if *jsonOutput {
			return encode(map[string]string{"id": id, "name": f.Arg(0)})
		}
		return nil
	case "steer":
		got, err := c.Steer(ctx, id, turn, message)
		if err != nil {
			return err
		}
		if *jsonOutput {
			return encode(map[string]string{"turnId": got})
		}
		_, err = fmt.Fprintf(out, "Steering accepted for turn %s\n", display(got))
		return err
	case "send":
		res, err := c.Queue(ctx, id, codexsock.Message{Text: message, ClientMessageID: clientID}, codexsock.QueueOptions{Resume: resume})
		if *jsonOutput {
			if writeErr := encode(res); writeErr != nil {
				return writeErr
			}
		} else if res.Status == codexsock.QueueAccepted {
			fmt.Fprintf(out, "Queued %s on %s\n", display(res.SubmissionID), id)
			if res.ResumeError != "" {
				fmt.Fprintf(out, "Resume warning: %s\n", display(res.ResumeError))
			}
		} else if res.Status == codexsock.QueueUnknown {
			fmt.Fprintf(out, "Queue outcome unknown for client message %s\n", display(res.ClientMessageID))
		}
		return err
	}
	return nil
}

// valueFlags names the flags that consume the next argument as their value.
var valueFlags = map[string]bool{
	"remote": true, "timeout": true, "thread": true, "thread-id": true,
	"message": true, "turn": true, "client-id": true,
}

// trimDashes removes one or two leading dashes from a flag argument.
func trimDashes(a string) string {
	if s, ok := strings.CutPrefix(a, "--"); ok {
		return s
	}
	return strings.TrimPrefix(a, "-")
}

// display replaces control and Unicode format characters (such as bidi
// overrides) so server-provided text cannot disturb the terminal.
func display(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 32 || r >= 127 && r < 160 || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, s)
}
