package ws

import (
	"context"
	"slices"
	"time"
)

// resubscribeTimeout bounds one restored subscription's ACK wait, so a silent
// server cannot pin the resubscribe goroutine forever.
const resubscribeTimeout = 30 * time.Second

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
		at := c.clock.Now()
		for pair, proof := range c.proofs {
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
// skipped for this pass, then retried on a later reconnect.
//
// It aborts silently if the socket has already been replaced again, so a burst
// of reconnects cannot leave two resubscribe passes interleaving frames.
func (c *Conn) resubscribe(generation, attempt int) {
	c.mu.Lock()
	var subs []subscription
	for _, s := range c.subs {
		if _, failed := c.failed[s]; !failed {
			subs = append(subs, s)
		}
	}
	c.mu.Unlock()

	for _, s := range subs {
		if c.generationChanged(generation) {
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, resubscribeTimeout)
		err := c.request(ctx, trTypeSubscribe, s.tr, s.key, &generation)
		cancel()
		if err != nil && c.generationChanged(generation) {
			return
		}
	}
	c.mu.Lock()
	if c.closed || c.transport == nil || c.generation != generation {
		c.mu.Unlock()
		return
	}
	info := ReconnectInfo{Attempt: attempt, At: c.clock.Now()}
	for _, s := range c.subs {
		if _, failed := c.failed[s]; failed {
			info.FailedSubscriptions = append(info.FailedSubscriptions, Subscription{TR: s.tr, Key: s.key})
		} else if !c.proofs[s].ackedAt.IsZero() {
			info.Subscriptions++
		}
	}
	clear(c.failed)
	c.mu.Unlock()
	c.notify(info)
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
	if wait.restore && slices.Contains(c.subs, subscription{wait.tr, wait.key}) {
		if c.failed == nil {
			c.failed = make(map[subscription]struct{})
		}
		c.failed[subscription{wait.tr, wait.key}] = struct{}{}
	}
	transport := c.detachTransportLocked()
	waiters := c.pending
	c.pending = nil
	c.mu.Unlock()

	for _, waiter := range waiters {
		c.resolve(waiter, errConnClosed)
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
