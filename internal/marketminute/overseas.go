package marketminute

import (
	"context"
	"errors"
)

// FetchOverseasPage reads one overseas minute page (HHDFS76950200) ending at
// keyb, an exchange-local timestamp in YYYYMMDDHHMMSS form. It is the
// documented continuation form: NEXT=1 and PINC=1 with KEYB set to the minute
// before the oldest bar already read (or to the requested end cursor). A retry
// must take a separate rate slot, so this method never retries internally.
// admit runs immediately before sending, after credentials are ready.
func (c *Client) FetchOverseasPage(ctx context.Context, target Target, keyb string, admit func(context.Context) error) FetchResult {
	if target.Market != "us" || target.validate() != nil || len(keyb) != 14 || !digits(keyb) {
		return FetchResult{Err: ErrMalformedResponse}
	}
	if err := ValidateHost(c.host()); err != nil {
		return FetchResult{Err: err}
	}
	query, path, tr := minuteRequest(target, c.now())
	query.Set("NEXT", "1")
	query.Set("KEYB", keyb)
	for attempt := range 2 {
		result, presented := c.fetchOnce(ctx, target, query, path, tr, admit)
		if attempt == 0 && errors.Is(result.Err, errTokenExpired) {
			if c.Reject != nil {
				if err := c.Reject(ctx, presented); err != nil {
					return FetchResult{Err: ErrTokenUnavailable}
				}
			}
			continue
		}
		return result
	}
	return FetchResult{Err: ErrTokenUnavailable}
}
