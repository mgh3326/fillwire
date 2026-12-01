package tossflows

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

var (
	decimal  = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
	krSymbol = regexp.MustCompile(`^[A-Z0-9]{6}$`)
	sectorID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)
)

type investorRow struct {
	Rank     int    `json:"rank"`
	Symbol   string `json:"symbol"`
	Currency string `json:"currency"`
	Amount   string `json:"amount_krw"`
}

type investorSnapshot struct {
	Investor    string        `json:"investor"`
	Side        string        `json:"side"`
	RankedAt    time.Time     `json:"ranked_at"`
	Provisional bool          `json:"provisional"`
	Rows        []investorRow `json:"rows"`
}

type investorGroup struct {
	RankedAt json.RawMessage `json:"rankedAt"`
	Buy      []struct {
		investorRow
		Amount string `json:"netBuyAmount"`
	} `json:"netBuyRankings"`
	Sell []struct {
		investorRow
		Amount string `json:"netSellAmount"`
	} `json:"netSellRankings"`
}

func parseInvestors(raw json.RawMessage, provisional bool) ([]investorSnapshot, error) {
	var data struct {
		Foreign     *investorGroup `json:"foreigner"`
		Institution *investorGroup `json:"institution"`
		Individual  *investorGroup `json:"individual"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("investor rankings: %w", err)
	}
	var snapshots []investorSnapshot
	for _, entry := range []struct {
		name  string
		group *investorGroup
	}{{"foreign", data.Foreign}, {"institution", data.Institution}, {"individual", data.Individual}} {
		g := entry.group
		if g == nil || g.RankedAt == nil || g.Buy == nil || g.Sell == nil || len(g.Buy) > 100 || len(g.Sell) > 100 {
			return nil, fmt.Errorf("investor rankings: incomplete %s group", entry.name)
		}
		var rankedAt time.Time
		if err := json.Unmarshal(g.RankedAt, &rankedAt); err != nil {
			return nil, fmt.Errorf("investor rankings: invalid %s rankedAt", entry.name)
		}
		if rankedAt.IsZero() {
			if string(g.RankedAt) != "null" || len(g.Buy)+len(g.Sell) != 0 {
				return nil, fmt.Errorf("investor rankings: invalid %s rankedAt", entry.name)
			}
			continue
		}
		buy := make([]investorRow, len(g.Buy))
		for i, row := range g.Buy {
			buy[i] = row.investorRow
			buy[i].Amount = row.Amount
		}
		sell := make([]investorRow, len(g.Sell))
		for i, row := range g.Sell {
			sell[i] = row.investorRow
			sell[i].Amount = row.Amount
		}
		for _, side := range []struct {
			name string
			rows []investorRow
		}{{"buy", buy}, {"sell", sell}} {
			seen := make(map[string]bool)
			for i, row := range side.rows {
				if row.Rank != i+1 || row.Currency != "KRW" || !krSymbol.MatchString(row.Symbol) ||
					seen[row.Symbol] || !validDecimal(row.Amount) || strings.HasPrefix(row.Amount, "-") ||
					strings.Trim(row.Amount, "0.") == "" {
					return nil, fmt.Errorf("investor rankings: invalid %s %s row %d", entry.name, side.name, i+1)
				}
				seen[row.Symbol] = true
			}
			snapshots = append(snapshots, investorSnapshot{
				Investor: entry.name, Side: side.name, RankedAt: rankedAt.UTC(),
				Provisional: provisional && entry.name != "individual", Rows: side.rows,
			})
		}
	}
	return snapshots, nil
}

type sector struct {
	ID      string   `json:"sector_id"`
	Name    string   `json:"name"`
	Parent  *string  `json:"parent_id"`
	Level   int      `json:"level"`
	Members []string `json:"members"`
}

func parseSectors(raw json.RawMessage) ([]sector, error) {
	var data struct {
		Sectors []struct {
			ID     string          `json:"sectorId"`
			Name   string          `json:"name"`
			Parent json.RawMessage `json:"parentSectorId"`
			Depth  *int            `json:"depth"`
		} `json:"sectors"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("sector tree: %w", err)
	}
	if len(data.Sectors) == 0 {
		return nil, errors.New("sector tree: empty or missing sectors")
	}
	sectors := make([]sector, 0, len(data.Sectors))
	levels := make(map[string]int, len(data.Sectors))
	for _, row := range data.Sectors {
		var parent *string
		_, duplicate := levels[row.ID]
		if duplicate || !sectorID.MatchString(row.ID) || strings.TrimSpace(row.Name) == "" ||
			row.Depth == nil || *row.Depth < 0 || *row.Depth > 2 ||
			json.Unmarshal(row.Parent, &parent) != nil || (*row.Depth == 0) != (parent == nil) {
			return nil, errors.New("sector tree: invalid sector")
		}
		levels[row.ID] = *row.Depth
		sectors = append(sectors, sector{ID: row.ID, Name: row.Name, Parent: parent, Level: *row.Depth})
	}
	for _, row := range sectors {
		if row.Parent != nil {
			level, found := levels[*row.Parent]
			if !found || level != row.Level-1 {
				return nil, errors.New("sector tree: invalid parent")
			}
		}
	}
	sort.Slice(sectors, func(i, j int) bool { return sectors[i].ID < sectors[j].ID })
	return sectors, nil
}

func parseMembers(raw json.RawMessage) ([]string, error) {
	var data struct {
		Stocks []struct {
			Symbol        string          `json:"symbol"`
			Name          string          `json:"name"`
			Volume        json.RawMessage `json:"volume"`
			TradingAmount json.RawMessage `json:"tradingAmount"`
			MarketCap     json.RawMessage `json:"marketCapitalization"`
			Currency      string          `json:"currency"`
		} `json:"stocks"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("sector members: %w", err)
	}
	if data.Stocks == nil {
		return nil, errors.New("sector members: missing stocks")
	}
	members := make([]string, 0, len(data.Stocks))
	seen := make(map[string]bool, len(data.Stocks))
	for _, row := range data.Stocks {
		if !krSymbol.MatchString(row.Symbol) || strings.TrimSpace(row.Name) == "" || row.Currency != "KRW" || seen[row.Symbol] {
			return nil, errors.New("sector members: invalid stock")
		}
		for _, number := range []json.RawMessage{row.Volume, row.TradingAmount, row.MarketCap} {
			if _, err := nullableDecimal(number, false); err != nil {
				return nil, fmt.Errorf("sector members: %w", err)
			}
		}
		members = append(members, row.Symbol)
		seen[row.Symbol] = true
	}
	sort.Strings(members)
	return members, nil
}

type sectorRankingRow struct {
	Rank          int     `json:"rank"`
	ID            string  `json:"sector_id"`
	Name          string  `json:"name"`
	ChangeRate    *string `json:"change_rate"`
	TradingAmount *string `json:"trading_amount"`
	MarketCap     *string `json:"market_cap"`
	Currency      string  `json:"currency"`
}

func parseSectorRankings(raw json.RawMessage) ([]sectorRankingRow, error) {
	var data struct {
		Rankings []struct {
			Rank          int             `json:"rank"`
			ID            string          `json:"sectorId"`
			Name          string          `json:"name"`
			ChangeRate    json.RawMessage `json:"changeRate"`
			TradingAmount json.RawMessage `json:"tradingAmount"`
			MarketCap     json.RawMessage `json:"marketCapitalization"`
			Currency      string          `json:"currency"`
		} `json:"rankings"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("sector rankings: %w", err)
	}
	if data.Rankings == nil || len(data.Rankings) > 100 {
		return nil, errors.New("sector rankings: invalid rankings list")
	}
	rows := make([]sectorRankingRow, 0, len(data.Rankings))
	seen := make(map[string]bool)
	for i, row := range data.Rankings {
		change, changeErr := nullableDecimal(row.ChangeRate, true)
		trading, tradingErr := nullableDecimal(row.TradingAmount, false)
		cap, capErr := nullableDecimal(row.MarketCap, false)
		if row.Rank != i+1 || !sectorID.MatchString(row.ID) || strings.TrimSpace(row.Name) == "" ||
			seen[row.ID] || row.Currency != "KRW" || errors.Join(changeErr, tradingErr, capErr) != nil {
			return nil, fmt.Errorf("sector rankings: invalid row %d", i+1)
		}
		seen[row.ID] = true
		rows = append(rows, sectorRankingRow{row.Rank, row.ID, row.Name, change, trading, cap, row.Currency})
	}
	return rows, nil
}

func validDecimal(value string) bool {
	return len(value) <= 30 && decimal.MatchString(value)
}

func nullableDecimal(raw json.RawMessage, signed bool) (*string, error) {
	var value *string
	if err := json.Unmarshal(raw, &value); err != nil ||
		(value != nil && (!validDecimal(*value) || (!signed && strings.HasPrefix(*value, "-")))) {
		return nil, errors.New("invalid decimal")
	}
	return value, nil
}
