package codexsock

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Thread describes one Codex thread as reported by the App Server.
type Thread struct {
	ID        string       `json:"id"`
	Name      string       `json:"name,omitempty"`
	CWD       string       `json:"cwd,omitempty"`
	CreatedAt int64        `json:"createdAt,omitempty"`
	UpdatedAt int64        `json:"updatedAt,omitempty"`
	Status    ThreadStatus `json:"status"`
}

// ThreadStatus is the runtime status of a thread. Type is a server-defined
// value such as "notLoaded", "idle" or "active"; ActiveFlags qualify an active
// thread.
type ThreadStatus struct {
	Type        string   `json:"type,omitempty"`
	ActiveFlags []string `json:"activeFlags,omitempty"`
}

// ListOptions selects which threads ListThreads returns.
type ListOptions struct {
	// LoadedOnly lists only threads currently loaded in the server's memory
	// instead of the saved-thread listing.
	LoadedOnly bool
}

type page[T any] struct {
	Data       []T    `json:"data"`
	NextCursor string `json:"nextCursor"`
}

// maxPages and pageSize bound a listing to maxPages*pageSize rows.
const (
	maxPages = 100
	pageSize = 100
)

func listPages[T any](ctx context.Context, c *Client, method string) ([]T, error) {
	var rows []T
	cursor := ""
	seen := make(map[string]bool)
	for range maxPages {
		args := map[string]any{"limit": pageSize}
		if cursor != "" {
			args["cursor"] = cursor
		}
		var p page[T]
		if _, err := c.call(ctx, method, args, &p); err != nil {
			return nil, err
		}
		if p.Data == nil {
			return nil, fmt.Errorf("%s returned no data array", method)
		}
		rows = append(rows, p.Data...)
		cursor = p.NextCursor
		if cursor == "" {
			return rows, nil
		}
		if seen[cursor] {
			return nil, fmt.Errorf("%s repeated a pagination cursor", method)
		}
		seen[cursor] = true
	}
	return nil, fmt.Errorf("%s returned more than %d threads (%d pages); look the thread up by its ID instead of its name", method, maxPages*pageSize, maxPages)
}

// ListThreads returns saved threads, or loaded threads when opt.LoadedOnly is
// set. It pages through the server's results with one call per page, so bound
// the whole operation with ctx. A listing of more than 10,000 threads fails
// with an error rather than returning a partial result.
func (c *Client) ListThreads(ctx context.Context, opt ListOptions) ([]Thread, error) {
	if !opt.LoadedOnly {
		return listPages[Thread](ctx, c, "thread/list")
	}
	ids, err := listPages[string](ctx, c, "thread/loaded/list")
	if err != nil {
		return nil, err
	}
	threads := make([]Thread, 0, len(ids))
	for _, id := range ids {
		thread := Thread{ID: id}
		var err error
		if ValidThreadID(id) {
			thread, err = c.ReadThread(ctx, id)
		}
		if err != nil {
			var rpc *RPCError
			if !errors.As(err, &rpc) || rpc.Code != -32602 {
				return nil, err
			}
			// A loaded thread can disappear or lack materialized metadata.
			thread = Thread{ID: id}
		}
		threads = append(threads, thread)
	}
	return threads, nil
}

var (
	// ErrNotFound is returned (wrapped) by FindThread when no thread matches.
	ErrNotFound = errors.New("thread not found")
	// ErrAmbiguous is returned (wrapped) by FindThread when more than one
	// thread has the requested exact name.
	ErrAmbiguous    = errors.New("ambiguous thread name")
	threadIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

// ValidThreadID reports whether id has the canonical 8-4-4-4-12 hexadecimal
// UUID form used for Codex thread IDs.
func ValidThreadID(id string) bool { return threadIDPattern.MatchString(id) }

// FindThread resolves a thread by ID or exact name. An ID match wins over a
// name match. A name lookup lists saved and loaded threads, which takes
// several calls, so bound the whole operation with ctx. It supports at most
// 10,000 threads per listing and fails with an error beyond that; use the
// thread ID instead. It returns ErrNotFound when nothing matches and
// ErrAmbiguous when several threads share the name.
func (c *Client) FindThread(ctx context.Context, idOrName string) (Thread, error) {
	if ValidThreadID(idOrName) {
		t, err := c.ReadThread(ctx, idOrName)
		if err == nil {
			return t, nil
		}
		var rpc *RPCError
		if !errors.As(err, &rpc) || rpc.Code != -32602 {
			return Thread{}, err
		}
	}
	threads, err := c.ListThreads(ctx, ListOptions{})
	if err != nil {
		return Thread{}, err
	}
	loaded, err := c.ListThreads(ctx, ListOptions{LoadedOnly: true})
	if err != nil {
		return Thread{}, err
	}
	byID := make(map[string]Thread)
	for _, t := range append(threads, loaded...) {
		if prior, ok := byID[t.ID]; ok && t.Name == "" && t.Status.Type == "" {
			t = prior
		}
		byID[t.ID] = t
	}
	if t, ok := byID[idOrName]; ok {
		return t, nil
	}
	var match Thread
	for _, t := range byID {
		if t.Name == idOrName && idOrName != "" {
			if match.ID != "" {
				return Thread{}, fmt.Errorf("%w: %q", ErrAmbiguous, idOrName)
			}
			match = t
		}
	}
	if match.ID == "" {
		return Thread{}, fmt.Errorf("%w: %q", ErrNotFound, idOrName)
	}
	return match, nil
}

// Probe makes one inexpensive read-only call to check that the server
// responds.
func (c *Client) Probe(ctx context.Context) error {
	_, err := c.call(ctx, "thread/loaded/list", map[string]int{"limit": 1}, nil)
	return err
}

// ReadThread returns the metadata of the thread with the given ID, without
// its turns. It rejects an invalid thread ID before contacting the server.
func (c *Client) ReadThread(ctx context.Context, id string) (Thread, error) {
	if !ValidThreadID(id) {
		return Thread{}, errors.New("read requires a thread UUID")
	}
	var res struct {
		Thread Thread `json:"thread"`
	}
	_, err := c.call(ctx, "thread/read", map[string]any{"threadId": id, "includeTurns": false}, &res)
	if err == nil && !strings.EqualFold(res.Thread.ID, id) {
		err = errors.New("thread/read returned no matching thread ID")
	}
	return res.Thread, err
}

// Rename sets the name of the thread with the given ID. It rejects an invalid
// thread ID and an empty name before contacting the server.
func (c *Client) Rename(ctx context.Context, id, name string) error {
	if !ValidThreadID(id) || strings.TrimSpace(name) == "" {
		return errors.New("rename requires a thread UUID and a nonempty name")
	}
	_, err := c.call(ctx, "thread/name/set", map[string]string{"threadId": id, "name": name}, nil)
	return err
}

// Resume asks the server to resume the thread with the given ID without
// loading its turns. It rejects an invalid thread ID before contacting the
// server.
func (c *Client) Resume(ctx context.Context, id string) error {
	if !ValidThreadID(id) {
		return errors.New("resume requires a thread UUID")
	}
	_, err := c.call(ctx, "thread/resume", map[string]any{"threadId": id, "excludeTurns": true}, nil)
	return err
}
