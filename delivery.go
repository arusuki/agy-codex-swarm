package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type postState uint8

const (
	postReserved postState = iota // ordered, but the reply has not started
	postPending                   // writing or awaiting an item receipt
	postConfirmed
	postDiscarded
)

type turnPost struct {
	turnID, callID string
	text           string
	state          postState
}

type readKey struct{ turn, call string }

type pendingRead struct {
	seqs      []int64
	confirmed bool // receipt preceded the turn/start response
}

// Writing a page to stdin doesn't mean that Codex delivered it to the
// caller. Retain just its sequence numbers until the item's final receipt.
func (c *codexClient) replyRead(req *toolRequest, page []BoardMessage, msg obj) error {
	if err := c.acquireWriter(req.ctx); err != nil {
		return err
	}
	defer c.releaseWriter()
	turn, _ := req.params["turnId"].(string)
	call, _ := req.params["callId"].(string)
	key := readKey{turn, call}
	read := &pendingRead{seqs: make([]int64, len(page))}
	for i, m := range page {
		read.seqs[i] = m.Seq
	}
	c.mu.Lock()
	if !c.validToolLocked(req) {
		c.mu.Unlock()
		return context.Canceled
	}
	if turn != "" && call != "" && len(page) > 0 && c.reads[key] == nil {
		if c.reads == nil {
			c.reads = make(map[readKey]*pendingRead)
		}
		c.reads[key] = read
	}
	c.mu.Unlock()
	// Finish the frame even if the individual RPC is retired during Write.
	err := c.writeLocked(c.ctx, msg)
	if err != nil {
		c.mu.Lock()
		if c.reads[key] == read && !read.confirmed {
			delete(c.reads, key)
			c.notifyChange()
		}
		c.mu.Unlock()
	}
	return err
}

func (c *codexClient) commitReadLocked(key readKey, read *pendingRead) {
	delete(c.reads, key)
	for _, seq := range read.seqs {
		c.markReadLocked(seq)
	}
}

// Reserve in readLoop order, before tool goroutines can race for stdin.
// The receipt belongs to the turn even after the JSON-RPC request retires.
func (c *codexClient) reservePostLocked(req *toolRequest) {
	turn, _ := req.params["turnId"].(string)
	call, _ := req.params["callId"].(string)
	args, _ := req.params["arguments"].(obj)
	text, _ := args["text"].(string)
	if turn == "" || call == "" || len(text) > maxPostBytes || strings.TrimSpace(text) == "" {
		return
	}
	for _, p := range c.posts {
		if p.turnID == turn && p.callID == call {
			return
		}
	}
	req.post = &turnPost{turnID: turn, callID: call, text: text}
	c.posts = append(c.posts, req.post)
}

func (c *codexClient) replyPost(req *toolRequest, msg obj) error {
	if err := c.acquireWriter(req.ctx); err != nil {
		return err
	}
	defer c.releaseWriter()
	c.mu.Lock()
	if req.post.state != postReserved {
		c.mu.Unlock()
		return context.Canceled
	}
	if !c.validToolLocked(req) {
		req.post.state = postDiscarded
		c.mu.Unlock()
		c.notifyChange()
		return context.Canceled
	}
	// A receipt can reach readLoop before Write returns. From here only a
	// write error or the item outcome can reject this post, not RPC cleanup.
	req.post.state = postPending
	c.mu.Unlock()
	err := c.writeLocked(c.ctx, msg)
	if err != nil {
		c.mu.Lock()
		// A matching item receipt may already have settled this post.
		if req.post.state == postPending {
			req.post.state = postDiscarded
			c.notifyChange()
		}
		c.mu.Unlock()
	}
	return err
}

func (c *codexClient) completeTool(params, item obj) {
	turn, _ := params["turnId"].(string)
	call, _ := item["id"].(string)
	status, _ := item["status"].(string)
	if call == "" || turn == "" || status == "inProgress" || (status == "" && item["success"] != false) {
		return
	}
	// Only a completed item can confirm a post. A new terminal rejection
	// status should retire the request immediately, even without success.
	failed := status != "completed" || item["success"] == false
	c.mu.Lock()
	before := c.cursor
	defer func() {
		advanced := c.cursor > before
		c.mu.Unlock()
		if advanced {
			c.syncRoster(c.ModelLabel())
		}
	}()
	if params["threadId"] != c.threadID {
		return
	}
	if failed {
		for key, req := range c.inFlight {
			p := req.params
			if p["threadId"] == c.threadID && p["turnId"] == turn && p["callId"] == call && p["tool"] == item["tool"] {
				c.cancelRequestLocked(key)
			}
		}
	}
	if item["tool"] == "read_board" {
		key := readKey{turn, call}
		if read := c.reads[key]; read != nil && !read.confirmed {
			switch {
			case failed || c.stopped || c.interrupting == turn:
				delete(c.reads, key)
			case c.startingTurn:
				read.confirmed = true
			default:
				c.commitReadLocked(key, read)
			}
			c.notifyChange()
		}
		return
	}
	if item["tool"] != "post_message" {
		return
	}
	for _, p := range c.posts {
		if p.turnID == turn && p.callID == call && p.state == postPending {
			if failed {
				p.state = postDiscarded
			} else {
				p.state = postConfirmed
			}
			c.notifyChange()
			return
		}
	}
}

const postReceiptTimeout = time.Second

func (c *codexClient) awaitingReceiptsLocked(turn string) bool {
	for key := range c.reads {
		if key.turn == turn {
			return true
		}
	}
	for _, p := range c.posts {
		if p.turnID == turn && p.state == postPending {
			return true
		}
	}
	return false
}

// Only the turn owner waits. readLoop must remain free to deliver late items.
// A single deadline covers the entire batch, regardless of receipt order.
func (c *codexClient) collectPosts(ctx context.Context, turn string, completed bool) (posts []string, missing int) {
	c.mu.Lock()
	if completed && c.awaitingReceiptsLocked(turn) {
		timer := time.NewTimer(postReceiptTimeout)
		defer timer.Stop()
		wait := true
		for wait && c.awaitingReceiptsLocked(turn) {
			c.mu.Unlock()
			select {
			case <-c.changed:
			case <-ctx.Done():
				wait = false
			case <-c.ctx.Done():
				wait = false
			case <-c.done:
				wait = false
			case <-timer.C:
				wait = false
			}
			c.mu.Lock()
		}
	}
	// Unconfirmed reads stay unread. Never roll back an overlapping page.
	c.reads = nil
	for _, p := range c.posts {
		// On a failed start we have no response ID, but still own the
		// confirmed posts in this start's isolated batch.
		if turn != "" && p.turnID != turn {
			continue
		}
		switch p.state {
		case postConfirmed:
			posts = append(posts, p.text)
		case postPending:
			p.state = postDiscarded
			missing++
		}
	}
	c.posts = nil
	if c.startingTurn {
		c.turnState = turnState{}
	}
	c.mu.Unlock()
	if missing > 0 {
		if !completed || ctx.Err() != nil || c.ctx.Err() != nil {
			c.note("codex_posts_abandoned", "turn", turn, "count", missing)
			return posts, 0
		}
		c.note("codex_post_receipt_missing", "turn", turn, "count", missing)
	}
	return posts, missing
}

// The hook only signals. One serial consumer per active turn owns its own
// scan position. A stale signal cannot cross the next turn's start boundary.
func (c *codexClient) notifySteer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.steerCh <- struct{}{}:
	default:
	}
}

func (c *codexClient) steerLoop(ctx context.Context, turn string, since int64, wake <-chan struct{}) {
	if ctx.Err() != nil {
		return
	}
	// Catch posts between the start snapshot and the turn/start response.
	_ = c.board.Refresh()
	for ctx.Err() == nil {
		for _, m := range c.board.mentionsSince(c.name, c.memberCID, since) {
			if ctx.Err() != nil {
				return
			}
			c.steer(ctx, turn, m)
			since = m.Seq
		}
		select {
		case <-ctx.Done():
			return
		case <-c.done:
			return
		case <-wake:
		}
	}
}

// Only a delivered read acknowledges a mention. A successful steer is a
// prompt to read from the contiguous cursor, never proof of consumption.
func (c *codexClient) steer(parent context.Context, turn string, m BoardMessage) {
	c.mu.Lock()
	tid, cursor := c.threadID, c.cursor
	skip := c.stopped || tid == "" || turn == "" || c.turnID != turn || c.interrupting != "" ||
		m.Seq <= cursor || c.readSeqs[m.Seq]
	c.mu.Unlock()
	if skip || parent.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	text := fmt.Sprintf("New swarm board message #%d from @%s. Call read_board(since=%d) now. Read all remaining pages before acting.", m.Seq, m.Agent, cursor)
	_, err := c.rpc(ctx, "turn/steer", obj{
		"threadId": tid, "expectedTurnId": turn,
		"input": []obj{{"type": "text", "text": text, "text_elements": []any{}}},
	})
	if err != nil {
		c.note("codex_steer_missed", "seq", m.Seq, "error", err.Error())
		return
	}
	c.note("codex_steered", "seq", m.Seq, "from", m.Agent)
}
