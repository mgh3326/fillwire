package tossflows

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/tossapi"
)

const (
	source              = "toss_openapi"
	market              = "KR"
	duration            = "1d"
	providerTimeMissing = "not_provided"
)

type sectorTree struct {
	Hash    string   `json:"content_sha256"`
	Sectors []sector `json:"sectors"`
}

type sectorRanking struct {
	Type               string             `json:"type"`
	Duration           string             `json:"duration"`
	ProviderTime       *time.Time         `json:"provider_time"`
	ProviderTimeReason string             `json:"provider_time_reason"`
	Rows               []sectorRankingRow `json:"rows"`
}

type sink interface {
	investors(context.Context, time.Time, []investorSnapshot) error
	tree(context.Context, time.Time, sectorTree) error
	rankings(context.Context, time.Time, sectorRanking) error
}

type collector struct {
	investors, sectors, rankings *tossapi.FlowClient
	sink                         sink
	calendar                     map[string]bool
	now                          func() time.Time
	stderr                       io.Writer
	failures                     map[string]uint64
	treeAttempt                  string
}

func (c *collector) step(ctx context.Context, at time.Time) {
	local := at.In(kst.Zone)
	date := local.Format(time.DateOnly)
	minute := local.Hour()*60 + local.Minute()
	if minute >= 8*60 && minute <= 20*60 {
		switch trading, known := c.calendar[date]; {
		case !known:
			fmt.Fprintf(c.stderr, "toss-flows: investor rankings skipped: XKRX calendar unknown for %s\n", date)
		case trading:
			c.report("investors", c.collectInvestors(ctx, local.Hour() < 20))
		}
	}
	for _, kind := range []string{"TOP_GAINERS", "MARKET_TRADING_AMOUNT"} {
		c.report(kind, c.collectRankings(ctx, kind))
	}
}

func (c *collector) stepTree(ctx context.Context, at time.Time) {
	local := at.In(kst.Zone)
	date := local.Format(time.DateOnly)
	minute := local.Hour()*60 + local.Minute()
	if minute == 7*60 && c.treeAttempt != date {
		c.treeAttempt = date
		treeCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		c.report("sector_tree", c.collectTree(treeCtx))
		cancel()
	}
}

func (c *collector) report(surface string, err error) {
	if err != nil {
		c.failures[surface]++
		fmt.Fprintf(c.stderr, "toss-flows: %s failed (count=%d): %v\n", surface, c.failures[surface], err)
	}
}

func (c *collector) collectInvestors(ctx context.Context, provisional bool) error {
	raw, err := c.investors.InvestorRankings(ctx)
	if err != nil {
		return err
	}
	received := c.now().UTC()
	rows, err := parseInvestors(raw, provisional)
	if err != nil || len(rows) == 0 {
		return err
	}
	return c.sink.investors(ctx, received, rows)
}

func (c *collector) collectTree(ctx context.Context) error {
	raw, err := c.sectors.Sectors(ctx)
	if err != nil {
		return err
	}
	rows, err := parseSectors(raw)
	if err != nil {
		return err
	}
	for i := range rows {
		raw, err := c.sectors.SectorStocks(ctx, rows[i].ID)
		if err != nil {
			return err
		}
		rows[i].Members, err = parseMembers(raw)
		if err != nil {
			return err
		}
	}
	hash, err := contentHash(rows)
	if err != nil {
		return err
	}
	return c.sink.tree(ctx, c.now().UTC(), sectorTree{hash, rows})
}

func (c *collector) collectRankings(ctx context.Context, kind string) error {
	raw, err := c.rankings.SectorRankings(ctx, kind)
	if err != nil {
		return err
	}
	received := c.now().UTC()
	rows, err := parseSectorRankings(raw)
	if err != nil {
		return err
	}
	return c.sink.rankings(ctx, received, sectorRanking{Type: kind, Duration: duration, ProviderTimeReason: providerTimeMissing, Rows: rows})
}

func contentHash(content any) (string, error) {
	b, err := json.Marshal(content)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(b)
	return hex.EncodeToString(hash[:]), nil
}

// drySink keeps only comparison state and prints the payload planned for each write.
type drySink struct {
	out          *json.Encoder
	mu           sync.Mutex
	investorSeen map[investorKey]bool
	rankingHash  map[string]string
	treeSeen     map[string]bool
}

type investorKey struct {
	investor, side string
	rankedAt       time.Time
}

func (s *drySink) print(at time.Time, kind string, data any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.out.Encode(struct {
		Kind       string    `json:"kind"`
		Market     string    `json:"market"`
		Source     string    `json:"source"`
		ReceivedAt time.Time `json:"first_received_at"`
		Snapshot   any       `json:"snapshot"`
	}{kind, market, source, at, data})
}

func (s *drySink) investors(_ context.Context, at time.Time, data []investorSnapshot) error {
	changed := make([]investorSnapshot, 0, len(data))
	for _, row := range data {
		key := investorKey{row.Investor, row.Side, row.RankedAt}
		if !s.investorSeen[key] {
			changed = append(changed, row)
		}
	}
	if len(changed) == 0 {
		return nil
	}
	if err := s.print(at, "investor_rankings", changed); err != nil {
		return err
	}
	for _, row := range changed {
		s.investorSeen[investorKey{row.Investor, row.Side, row.RankedAt}] = true
	}
	return nil
}

func (s *drySink) tree(_ context.Context, at time.Time, data sectorTree) error {
	if s.treeSeen[data.Hash] {
		return nil
	}
	if err := s.print(at, "sector_tree", data); err != nil {
		return err
	}
	s.treeSeen[data.Hash] = true
	return nil
}

func (s *drySink) rankings(_ context.Context, at time.Time, data sectorRanking) error {
	hash, err := contentHash(data.Rows)
	if err != nil || hash == s.rankingHash[data.Type] {
		return err
	}
	if err := s.print(at, "sector_rankings", data); err != nil {
		return err
	}
	s.rankingHash[data.Type] = hash
	return nil
}
