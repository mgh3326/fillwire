package stratruncmd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/redis/go-redis/v9"
)

func redisStreams(watch watchlist) []string {
	var keys []string
	for i := range watch {
		switch i.Market {
		case "kr", "us_day":
			keys = append(keys, "minute:kis:"+i.Venue+":"+i.Symbol)
			if i.Market == "kr" && i.Venue == "KRX" {
				keys = append(keys, "book:kis:"+i.Symbol)
			}
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func readRedis(ctx context.Context, raw string, watch watchlist, handle func(feedEvent) error) error {
	return readRedisStreams(ctx, raw, redisStreams(watch), handle)
}

func readRedisStreams(ctx context.Context, raw string, keys []string, handle func(feedEvent) error) error {
	return readRedisStreamsFrom(ctx, raw, keys, nil, handle)
}

func readRedisStreamsFrom(ctx context.Context, raw string, keys []string, cursors *sync.Map, handle func(feedEvent) error) error {
	if err := netpolicy.ValidateRedisURL(raw); err != nil {
		return err
	}
	opts, err := redis.ParseURL(raw)
	if err != nil {
		return errors.New("invalid Redis URL")
	}
	if len(keys) == 0 {
		return errors.New("Redis mode needs a KIS instrument in the watchlist")
	}
	client := redis.NewClient(opts)
	defer client.Close()
	streams := append(slices.Clone(keys), make([]string, len(keys))...)
	index := make(map[string]int, len(keys))
	for k, key := range keys {
		index[key] = len(keys) + k
		if cursors != nil {
			if cursor, ok := cursors.Load(key); ok {
				streams[len(keys)+k] = cursor.(string)
				continue
			}
		}
		rows, err := client.XRevRangeN(ctx, key, "+", "-", 1).Result()
		if err != nil {
			return errors.New("Redis tail lookup failed")
		}
		streams[len(keys)+k] = "0-0"
		if len(rows) > 0 {
			streams[len(keys)+k] = rows[0].ID
		}
		if cursors != nil {
			cursors.Store(key, streams[len(keys)+k])
		}
	}
	for ctx.Err() == nil {
		batches, err := client.XRead(ctx, &redis.XReadArgs{Streams: streams, Count: 100, Block: time.Second}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			return errors.New("Redis stream read failed")
		}
		for _, batch := range batches {
			for _, message := range batch.Messages {
				ev, err := decodeRedis(batch.Stream, message.Values)
				if err != nil {
					err = fmt.Errorf("Redis stream %s entry %s: %w", batch.Stream, message.ID, err)
					if cursors == nil {
						return err
					}
					// Queue the rejection in order so its cursor cannot overtake
					// valid entries still waiting for the consumer.
					ev = feedEvent{redisError: err}
				}
				if cursors != nil {
					ev.redisStream, ev.redisID = batch.Stream, message.ID
				}
				if err := handle(ev); err != nil {
					return err
				}
				streams[index[batch.Stream]] = message.ID
			}
		}
	}
	return ctx.Err()
}

func decodeRedis(key string, values map[string]any) (feedEvent, error) {
	get := func(k string) string {
		v, _ := values[k].(string)
		return v
	}
	if symbol, ok := strings.CutPrefix(key, binanceBookKey); ok {
		return decodeBinanceBook(symbol, values)
	}
	if rest, ok := strings.CutPrefix(key, "book:kis:"); ok {
		if rest != get("symbol") {
			return feedEvent{}, errors.New("book stream identity mismatch")
		}
		return decodeKISBook(values)
	}
	if key != "minute:kis:"+get("venue")+":"+get("symbol") {
		return feedEvent{}, errors.New("bar stream identity mismatch")
	}
	return decodeBar(marketminute.RowJSON{
		TimeUTC: get("time_utc"), Symbol: get("symbol"), Venue: get("venue"), SessionSegment: get("session_segment"),
		Open: get("open"), High: get("high"), Low: get("low"), Close: get("close"), Volume: get("volume"),
	})
}
