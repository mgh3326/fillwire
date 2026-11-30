package ratebudget

// Remaining is a read-only view of one key's budget, for callers that share
// work across several providers in proportion to what each can still spend.
// Tokens is what a request could take now: the smaller of the provider and
// endpoint buckets. Blocked is true, and Tokens zero, while the endpoint is
// closed after a 429, its circuit is open with no probe due, or the provider
// is blocked: an empty bucket refills at Rate, a blocked key does not serve
// at all. A key whose half-open probe is due is not blocked, so a caller that
// shares work by Remaining still sends the probe that can close the circuit. Rate
// is the refill rate that limits the key: the smaller of the scaled provider
// rate and the endpoint rate.
type Remaining struct {
	Tokens  float64
	Rate    float64
	Blocked bool
}

// Remaining reports k's budget without spending a token or touching a
// circuit. It refills the two buckets to the clock, which changes no amount
// Acquire would see. A key New did not configure is an ErrUnknownKey.
func (l *Limiter) Remaining(k Key) (Remaining, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ep, ps, err := l.lookup(k)
	if err != nil {
		return Remaining{}, err
	}
	now := l.clock.Now()
	rate := min(ps.global.rate, ep.bucket.rate)
	probe := ep.breaker.unhealthy() && ep.breaker.probeDue(now)
	blocked := (ep.breaker.unhealthy() && !probe) || now.Before(ep.bucket.closed) || now.Before(ps.global.closed)
	if !blocked && !probe {
		// Acquire lets a probe past the provider majority check; so does this.
		blocked, _ = ps.blocked(now)
	}
	if blocked {
		return Remaining{Rate: rate, Blocked: true}, nil
	}
	ep.bucket.refill(now)
	ps.global.refill(now)
	tokens := min(ep.bucket.tokens, ps.global.tokens)
	if tokens < 0 {
		tokens = 0
	}
	return Remaining{Tokens: tokens, Rate: rate}, nil
}

// Release returns a slot taken by Acquire whose request produced no broker
// outcome, because the caller cancelled it. A half-open probe it reserved is
// freed for the next caller, and nothing counts against the endpoint's
// health. The token is not refunded: the request may have reached the broker.
// A key New did not configure is ignored.
func (l *Limiter) Release(k Key) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ep, _, err := l.lookup(k)
	if err != nil {
		return
	}
	ep.breaker.abandonProbe()
}
