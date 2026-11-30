package ws

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// resubscribeTimeout bounds one restored subscription's ACK wait, so a silent
// server cannot pin the resubscribe goroutine forever.
const resubscribeTimeout = 30 * time.Second

func (c *Conn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// sleep waits out a backoff delay, reporting false if the connection was
// closed while waiting.
func (c *Conn) sleep(d time.Duration) bool {
	select {
	case <-c.done:
		return false
	case <-c.clock.After(d):
		return !c.isClosed()
	}
}

// reissue asks the provider for a fresh approval key. A failure here is not
// fatal: the loop keeps backing off and will try again with the key it has.
func (c *Conn) reissue() {
	ctx, cancel := context.WithTimeout(c.ctx, closeTimeout)
	defer cancel()
	key, err := c.approval.Reissue(ctx)
	if err != nil || key == "" {
		return
	}
	c.mu.Lock()
	c.key = key
	c.mu.Unlock()
}

// markRejection records that code caused a rejection and reports whether a
// reissue is warranted. A repeat of the code the current key was already
// reissued for is not.
func (c *Conn) markRejection(code string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reissuedFor == code {
		return false
	}
	c.reissuedFor = code
	return true
}

// clearRejection forgets the last rejection once the server accepts a request
// again, so a later rejection of the same code counts as new.
func (c *Conn) clearRejection() {
	c.mu.Lock()
	c.reissuedFor = ""
	c.mu.Unlock()
}

// redial opens a new socket and returns the generation it was installed as.
// Decryption material is discarded, because the new session issues its own.
func (c *Conn) redial() (int, error) {
	key, err := c.approval.ApprovalKey(c.ctx)
	if err != nil || key == "" {
		return 0, errApprovalUnavailable
	}
	transport, err := c.dialer.Dial(c.ctx, c.endpoint)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = transport.Close()
		return 0, errConnClosed
	}
	c.socket = newSocket(c.ctx, transport)
	c.key = key
	c.material = map[string]aesMaterial{}
	c.generation++
	generation := c.generation
	c.mu.Unlock()
	return generation, nil
}

// resubscribe restores the active subscriptions on a freshly dialled socket,
// in the order they were originally subscribed, and then reports the
// reconnect.
//
// The restore list is the single record of what belongs on the wire. The
// snapshot taken here only fixes the order: each pair is sent only if it is
// still in the list when its frame is written (see restore), and a restore
// never adds a pair back. A pair Unsubscribe removed while this pass runs is
// therefore never registered on the new socket.
//
// It aborts silently if the socket has already been replaced or dropped, so a
// burst of reconnects cannot leave two resubscribe passes interleaving frames.
func (c *Conn) resubscribe(generation, attempt int) {
	c.mu.Lock()
	subs := slices.Clone(c.subs)
	c.mu.Unlock()

	restored, unrestored := 0, 0
	for _, s := range subs {
		if c.generationChanged(generation) {
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, resubscribeTimeout)
		sent, err := c.restore(ctx, generation, s.tr, s.key)
		cancel()
		if errors.Is(err, ErrNotConnected) {
			return
		}
		if err != nil && c.generationChanged(generation) {
			return
		}
		switch {
		case sent && err == nil:
			restored++
		case sent:
			unrestored++
		}
	}
	if c.generationChanged(generation) {
		return
	}
	c.notify(ReconnectInfo{Attempt: attempt, Subscriptions: restored, Unrestored: unrestored, At: c.clock.Now()})
}

// restore re-sends one pair's subscribe frame on the socket of generation and
// waits for its ACK. It reports sent=false, sending nothing, when the pair has
// left the restore list or the socket has been replaced.
//
// The membership check and the write happen under writeMu, and Unsubscribe
// removes a pair under c.mu before it queues its own frame behind writeMu. So
// either the removal comes first and nothing is sent here, or this subscribe
// reaches the wire before that unsubscribe does. A refused restore drops the
// pair, as a refused Subscribe does; a successful one never re-adds it.
func (c *Conn) restore(ctx context.Context, generation int, tr, key string) (sent bool, err error) {
	c.writeMu.Lock()
	c.mu.Lock()
	if c.closed || c.generation != generation || !c.hasSubscription(tr, key) {
		c.mu.Unlock()
		c.writeMu.Unlock()
		return false, nil
	}
	sock, approvalKey := c.socket, c.key
	if sock == nil || sock.ctx.Err() != nil {
		c.mu.Unlock()
		c.writeMu.Unlock()
		return false, errNoSocket
	}
	wait := c.expect(tr, key)
	c.mu.Unlock()
	err = sock.Write(ctx, requestFrame(approvalKey, trTypeSubscribe, tr, key))
	if err != nil {
		c.abortWrite(sock, wait)
	}
	c.writeMu.Unlock()
	if err != nil {
		return true, err
	}
	err = c.await(ctx, sock, wait)
	if isRefusal(err) {
		c.dropSubscriptionOnFailure(trTypeSubscribe, tr, key)
	}
	return true, err
}

func (c *Conn) generationChanged(generation int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.generation != generation || c.socket == nil || c.socket.ctx.Err() != nil
}

func (c *Conn) notify(info ReconnectInfo) {
	if c.onReconnect != nil {
		c.onReconnect(info)
	}
}

// takePending removes the oldest outstanding request the ACK answers. An ACK
// that carries tr_key matches only a request for that same tr and key, so
// overlapping requests for different keys of one stream (every auction pair
// shares H0STANC0) never swap verdicts. An ACK without tr_key matches the
// oldest request of its tr, and one without tr_id the oldest of any.
func (c *Conn) takePending(tr, key string) *pendingAck {
	key = strings.TrimSpace(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.socket == nil || c.socket.ctx.Err() != nil {
		return nil
	}
	for i, wait := range c.pending {
		if tr == "" || (wait.tr == tr && (key == "" || strings.TrimSpace(wait.key) == key)) {
			c.pending = slices.Delete(c.pending, i, i+1)
			return wait
		}
	}
	return nil
}

// removePending removes a waiter under c.mu.
func (c *Conn) removePending(wait *pendingAck) {
	if i := slices.Index(c.pending, wait); i >= 0 {
		c.pending = slices.Delete(c.pending, i, i+1)
	}
}

// resolve delivers a verdict. The channel is buffered, so this never blocks
// even if the waiter has already given up.
func (c *Conn) resolve(wait *pendingAck, err error) {
	select {
	case wait.ch <- err:
	default:
	}
}
