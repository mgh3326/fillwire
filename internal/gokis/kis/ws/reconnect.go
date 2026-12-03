package ws

import (
	"context"
	"slices"
	"time"
)

// resubscribeTimeout bounds one restored subscription's ACK wait, so a silent
// server cannot pin the resubscribe goroutine forever.
const resubscribeTimeout = 30 * time.Second

const (
	restoreRetryMin = 5 * time.Second
	restoreRetryMax = 5 * time.Minute
)

// currentTransport returns the socket in use, or nil once the connection has
// been closed.
func (c *Conn) currentTransport() Transport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.transport
}

func (c *Conn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// dropTransport releases the failed socket before a reconnect, so no write
// lands on a connection the server has already abandoned.
func (c *Conn) dropTransport() {
	c.mu.Lock()
	transport := c.detachTransportLocked()
	c.mu.Unlock()
	if transport != nil {
		_ = transport.Close()
	}
}

func (c *Conn) detachTransportLocked() Transport {
	transport := c.transport
	c.transport = nil
	if transport != nil {
		c.signalTransportChangedLocked()
		clear(c.sent)
		at := c.clock.Now()
		for pair, proof := range c.proofs {
			if !slices.Contains(c.subs, pair) {
				delete(c.proofs, pair)
				continue
			}
			if !proof.ackedAt.IsZero() {
				c.proofs[pair] = subscriptionProof{lostAt: at}
			}
		}
	}
	return transport
}

// signalTransportChangedLocked wakes requests waiting for a usable socket.
func (c *Conn) signalTransportChangedLocked() {
	if c.changed != nil {
		close(c.changed)
	}
	c.changed = make(chan struct{})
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
	// Capture the desired restore set before publishing this socket to new
	// subscribers; requests added afterwards belong only to the new socket.
	c.restore = c.restore[:0]
	for _, s := range c.subs {
		if c.failed[s] == 0 {
			c.restore = append(c.restore, s)
		}
	}
	c.transport = transport
	c.key = key
	c.material = map[string]aesMaterial{}
	c.generation++
	c.signalTransportChangedLocked()
	generation := c.generation
	c.mu.Unlock()
	return generation, nil
}

// resubscribe restores active subscriptions on a freshly dialled socket and
// reports any pair whose preceding restore lost its ACK. Such a pair is
// skipped for this pass, then retried with backoff on the healthy socket.
//
// It aborts silently if the socket has already been replaced again, so a burst
// of reconnects cannot leave two resubscribe passes interleaving frames.
func (c *Conn) resubscribe(generation, attempt int) {
	c.mu.Lock()
	subs := slices.Clone(c.restore)
	c.mu.Unlock()

	for _, s := range subs {
		if c.generationChanged(generation) {
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, resubscribeTimeout)
		err := c.request(ctx, trTypeSubscribe, s.tr, s.key, &generation)
		cancel()
		if err != nil {
			if c.generationChanged(generation) {
				return
			}
			c.markRestoreFailure(s)
		}
	}
	info, ok := c.reconnectInfo(generation, attempt)
	if !ok {
		return
	}
	c.notify(info)
	c.retryFailed(generation)
}

func (c *Conn) reconnectInfo(generation, attempt int) (ReconnectInfo, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.transport == nil || c.generation != generation {
		return ReconnectInfo{}, false
	}
	info := ReconnectInfo{Attempt: attempt, At: c.clock.Now()}
	for _, s := range c.subs {
		if c.failed[s] != 0 {
			info.FailedSubscriptions = append(info.FailedSubscriptions, Subscription{TR: s.tr, Key: s.key})
		} else if !c.proofs[s].ackedAt.IsZero() {
			info.Subscriptions++
		}
	}
	return info, true
}

// retryFailed prefers the least-tried pair so a repeatedly silent one cannot
// prevent other failed registrations from getting a turn.
func (c *Conn) retryFailed(generation int) {
	for {
		c.mu.Lock()
		if c.closed || c.transport == nil || c.generation != generation {
			c.mu.Unlock()
			return
		}
		var candidate subscription
		tries := 0
		for _, s := range c.subs {
			if n := c.failed[s]; n > 0 && (tries == 0 || n < tries) {
				candidate, tries = s, n
			}
		}
		changed := c.changed
		c.mu.Unlock()
		if tries == 0 {
			return
		}
		select {
		case <-c.clock.After(restoreRetryDelay(tries)):
		case <-changed:
			return
		case <-c.ctx.Done():
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, resubscribeTimeout)
		err := c.request(ctx, trTypeSubscribe, candidate.tr, candidate.key, &generation)
		cancel()
		if err != nil {
			if c.generationChanged(generation) {
				return
			}
			c.markRestoreFailure(candidate)
		}
	}
}

func restoreRetryDelay(tries int) time.Duration {
	delay := restoreRetryMin
	for i := 1; i < tries && delay < restoreRetryMax; i++ {
		delay *= 2
		if delay > restoreRetryMax {
			delay = restoreRetryMax
		}
	}
	return delay
}

func (c *Conn) markRestoreFailure(pair subscription) {
	c.mu.Lock()
	notify := false
	if slices.Contains(c.subs, pair) && c.proofs[pair].ackedAt.IsZero() {
		if c.failed == nil {
			c.failed = make(map[subscription]int)
		}
		notify = c.failed[pair] == 0
		c.failed[pair]++
	}
	c.mu.Unlock()
	if notify && c.onRestoreFailure != nil {
		c.onRestoreFailure(Subscription{TR: pair.tr, Key: pair.key})
	}
}

func (c *Conn) generationChanged(generation int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.transport == nil || c.generation != generation
}

func (c *Conn) notify(info ReconnectInfo) {
	if c.onReconnect != nil {
		c.onReconnect(info)
	}
}

// takePending removes the oldest outstanding request matching tr. An ACK with
// no tr_id matches the oldest request of any transaction.
func (c *Conn) takePending(tr string) *pendingAck {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, wait := range c.pending {
		if tr == "" || wait.tr == tr {
			c.pending = slices.Delete(c.pending, i, i+1)
			return wait
		}
	}
	return nil
}

// forget removes a waiter that cannot receive an ACK.
func (c *Conn) forget(wait *pendingAck) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if i := slices.Index(c.pending, wait); i >= 0 {
		c.pending = slices.Delete(c.pending, i, i+1)
	}
}

// abandonACK retires the socket when a transmitted request loses its waiter.
// An unkeyed late ACK cannot safely be assigned to any subsequent request.
func (c *Conn) abandonACK(wait *pendingAck) {
	c.mu.Lock()
	if c.closed || c.transport == nil || c.generation != wait.generation || !slices.Contains(c.pending, wait) {
		c.mu.Unlock()
		return
	}
	pair := subscription{wait.tr, wait.key}
	notify := false
	if wait.restore && slices.Contains(c.subs, pair) {
		if c.failed == nil {
			c.failed = make(map[subscription]int)
		}
		notify = c.failed[pair] == 0
		c.failed[pair]++
	}
	transport := c.detachTransportLocked()
	waiters := c.pending
	c.pending = nil
	c.mu.Unlock()

	for _, waiter := range waiters {
		c.resolve(waiter, errConnClosed)
	}
	if notify && c.onRestoreFailure != nil {
		c.onRestoreFailure(Subscription{TR: pair.tr, Key: pair.key})
	}
	// The reader owns redial and restores the desired subscriptions. Abort
	// the socket without waiting for a protocol close ACK if supported.
	if abortable, ok := transport.(interface{ CloseNow() error }); ok {
		_ = abortable.CloseNow()
		return
	}
	_ = transport.Close()
}

// failPending releases every waiter when the socket dies, so no caller is left
// blocked on an ACK that can never arrive.
func (c *Conn) failPending(err error) {
	c.mu.Lock()
	waiters := c.pending
	c.pending = nil
	c.mu.Unlock()
	for _, wait := range waiters {
		c.resolve(wait, err)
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
