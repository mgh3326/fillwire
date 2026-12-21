package main

import (
	"errors"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketevents"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/redis/go-redis/v9"
)

func newKSDSource() (*marketevents.Source, func(), error) {
	key := strings.TrimSpace(os.Getenv("KIS_APP_KEY"))
	secret := strings.TrimSpace(os.Getenv("KIS_APP_SECRET"))
	if key == "" || secret == "" {
		return nil, nil, errors.New("KSD requires KIS_APP_KEY and KIS_APP_SECRET")
	}
	url := os.Getenv("KIS_TOKEN_REDIS_URL")
	if err := netpolicy.ValidateRedisURL(url); err != nil {
		return nil, nil, errors.New("KSD requires a valid KIS_TOKEN_REDIS_URL")
	}
	options, err := redis.ParseURL(url)
	if err != nil {
		return nil, nil, errors.New("KSD token Redis URL invalid")
	}
	r := redis.NewClient(options)
	cache, err := kisread.NewCachedToken(r, kisread.AccessTokenLiveKey)
	if err != nil {
		r.Close()
		return nil, nil, err
	}
	client := kisread.NewLiveCachedClient(key, secret, cache)
	return &marketevents.Source{Name: marketevents.KISKSD, KSD: client.KSD}, func() { r.Close() }, nil
}
