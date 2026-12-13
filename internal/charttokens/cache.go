package charttokens

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Source is what every chart adapter needs from a token holder.
type Source interface {
	Token(context.Context) (string, error)
	Reject(context.Context, string)
	Invalidate(string)
}

type cachedToken struct {
	getenv func(string) string
	name   string
	key    string
	redis  *kismockread.RedisGETClient
}

func (t cachedToken) Token(ctx context.Context) (string, error) {
	if t.redis != nil && t.key != "" {
		token, err := kismockread.LoadCachedToken(ctx, t.redis, t.key, time.Now())
		if err != nil {
			return "", marketminute.ErrTokenUnavailable
		}
		return token, nil
	}
	token := t.getenv(t.name + "_ACCESS_TOKEN")
	if token == "" {
		return "", marketminute.ErrTokenUnavailable
	}
	return token, nil
}

// The token owner rotates the shared cache. The command only reads it.
func (cachedToken) Reject(context.Context, string) {}
func (cachedToken) Invalidate(string)              {}

// Open prefers a token somebody else manages: the shared cache key, then
// <SOURCE>_ACCESS_TOKEN. Only Kiwoom, NH and KB with neither issue their own.
// A configured cache key never falls through to issuance.
func Open(name string, redis *kismockread.RedisGETClient, now func() time.Time, getenv func(string) string) (Source, error) {
	cached := cachedToken{getenv: getenv, name: name, redis: redis, key: getenv(name + "_TOKEN_CACHE_KEY")}
	if name == "KIS" && cached.key == "" {
		cached.key = "kis:access_token"
	}
	if (cached.redis != nil && cached.key != "") || getenv(name+"_ACCESS_TOKEN") != "" {
		return cached, nil
	}
	if _, ok := appEnvPrefix[name]; !ok {
		return nil, fmt.Errorf("%s cached access token is not configured", name)
	}
	if cached.key != "" {
		return nil, fmt.Errorf("%s_TOKEN_CACHE_KEY needs BACKFILL_TOKEN_REDIS_URL; a shared token is not reissued here", name)
	}
	return selfIssued(name, now, getenv)
}

// RedisFromEnv is nil without BACKFILL_TOKEN_REDIS_URL.
func RedisFromEnv(getenv func(string) string) (*kismockread.RedisGETClient, error) {
	url := getenv("BACKFILL_TOKEN_REDIS_URL")
	if url == "" {
		return nil, nil
	}
	if err := netpolicy.ValidateRedisURL(url); err != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	client, err := kismockread.NewRedisGETClient(url)
	if err != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	return client, nil
}
