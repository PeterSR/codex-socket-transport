package codexsock

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
)

// Message is the text to deliver with Queue.
type Message struct {
	// Text is the message body. It must contain a non-blank character.
	Text string
	// ClientMessageID is an optional caller-chosen correlation ID. Queue
	// generates one when it is empty.
	ClientMessageID string
}

// QueueOptions adjusts Queue.
type QueueOptions struct {
	// Resume sends a separate thread resume request after the server has
	// accepted the message. A failed resume does not change the queue status;
	// it is reported in QueueResult.ResumeError.
	Resume bool
}

// QueueStatus is the outcome of Queue.
type QueueStatus string

const (
	// QueueAccepted ("queued") means the server accepted the submission and
	// returned a matching submission ID. It does not mean the thread has
	// started or finished processing the message.
	QueueAccepted QueueStatus = "queued"
	// QueueUnknown ("unknown") means the request may have reached the server,
	// for example after a timeout, a disconnect or an unusable reply, so the
	// message may or may not be queued. Check the thread before sending
	// again; do not retry blindly.
	QueueUnknown QueueStatus = "unknown"
	// QueueFailed ("failed") means the message was definitely not queued:
	// invalid input, a cancelled context before anything was written, or a
	// request the server rejected as invalid.
	QueueFailed QueueStatus = "failed"
)

// QueueResult is the structured outcome of Queue.
type QueueResult struct {
	// Status is the outcome. See the QueueStatus constants.
	Status QueueStatus `json:"status"`
	// ClientMessageID is the correlation ID sent with the message.
	ClientMessageID string `json:"clientMessageId,omitempty"`
	// SubmissionID is the server's ID for the queued submission when Status
	// is QueueAccepted.
	SubmissionID string `json:"submissionId,omitempty"`
	// ResumeError describes a failed resume request after an accepted queue.
	ResumeError string `json:"resumeError,omitempty"`
}

type userInput struct {
	Type     string     `json:"type"`
	Text     string     `json:"text"`
	Elements []struct{} `json:"text_elements"`
}

func textInput(text string) []userInput {
	return []userInput{{Type: "text", Text: text, Elements: []struct{}{}}}
}

// Queue adds one text message to the queue of the thread with the given ID.
// The result is always populated, including on error. An unknown status means
// the message may have been accepted, so a caller should keep the correlation
// ID and avoid blind retries.
func (c *Client) Queue(ctx context.Context, id string, msg Message, opt QueueOptions) (QueueResult, error) {
	result := QueueResult{Status: QueueFailed, ClientMessageID: msg.ClientMessageID}
	if !ValidThreadID(id) || strings.TrimSpace(msg.Text) == "" {
		return result, errors.New("queue requires a thread UUID and nonempty text")
	}
	if result.ClientMessageID == "" {
		result.ClientMessageID = rand.Text()
	}
	var res struct {
		Submission struct {
			ID              string `json:"id"`
			ClientMessageID string `json:"clientUserMessageId"`
		} `json:"queuedSubmission"`
	}
	sent, err := c.call(ctx, "thread/queue/add", map[string]any{
		"threadId": id, "clientUserMessageId": result.ClientMessageID, "input": textInput(msg.Text),
	}, &res)
	if err != nil {
		var rpc *RPCError
		if sent && (!errors.As(err, &rpc) || !definitelyRejected(rpc.Code)) {
			result.Status = QueueUnknown
		}
		return result, fmt.Errorf("queue on thread %q: %w", id, err)
	}
	if res.Submission.ID == "" || res.Submission.ClientMessageID != result.ClientMessageID {
		result.Status = QueueUnknown
		return result, errors.New("queue response lacks matching submission details")
	}
	result.Status, result.SubmissionID = QueueAccepted, res.Submission.ID
	if opt.Resume {
		if err := c.Resume(ctx, id); err != nil {
			result.ResumeError = err.Error()
		}
	}
	return result, nil
}

func definitelyRejected(code int) bool {
	switch code {
	case -32600, -32601, -32602:
		return true
	default:
		return false
	}
}

// Steer adds text to the active turn turnID of the thread with the given ID.
// The server rejects it when that turn is not the active one. It returns the
// turn ID the server confirmed.
func (c *Client) Steer(ctx context.Context, id, turnID, text string) (string, error) {
	if !ValidThreadID(id) || turnID == "" || strings.TrimSpace(text) == "" {
		return "", errors.New("steer requires a thread UUID, expected turn ID and nonempty text")
	}
	var res struct {
		TurnID string `json:"turnId"`
	}
	_, err := c.call(ctx, "turn/steer", map[string]any{
		"threadId": id, "expectedTurnId": turnID, "input": textInput(text),
	}, &res)
	if err == nil && res.TurnID != turnID {
		err = errors.New("steer response lacks matching turn ID")
	}
	return res.TurnID, err
}
