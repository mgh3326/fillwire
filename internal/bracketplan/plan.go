// Package bracketplan reads and checks the Factortrail bracket-plan/v1 contract.
package bracketplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	executioncontracts "github.com/mgh3326/fillwire/execution_contracts"
	"github.com/mgh3326/fillwire/internal/kismockedge"
)

const (
	SchemaVersion = "bracket-plan/v1"
	MockAccount   = "kis_mock"
	maxVersion    = 1<<53 - 1 // Largest interoperable JSON integer.
)

type Response struct {
	SchemaVersion string `json:"schema_version"`
	ReadAt        string `json:"read_at"`
	Plans         []Plan `json:"plans"`
	// NextCursor is null, or absent before the paging contract, on the last page.
	NextCursor *string `json:"next_cursor"`
	// PageReadAts is read_at of every page that Client.Approved joined.
	PageReadAts []string `json:"-"`
}

type Plan struct {
	ID          string    `json:"plan_id"`
	Version     int64     `json:"version"`
	CreatedAt   string    `json:"created_at"`
	CreatedBy   string    `json:"created_by"`
	State       string    `json:"state"`
	Account     string    `json:"account"`
	Market      string    `json:"market"`
	Venue       string    `json:"venue"`
	Symbol      string    `json:"symbol"`
	Side        string    `json:"side"`
	Quantity    string    `json:"quantity"`
	Entry       Entry     `json:"entry"`
	AutoStop    *bool     `json:"auto_stop,omitzero"`
	StopPrice   string    `json:"stop_price"`
	TargetPrice string    `json:"target_price"`
	ValidUntil  string    `json:"valid_until"`
	Approval    *Approval `json:"approval"`
}

type Entry struct {
	Type    string `json:"type"`
	Price   string `json:"price"`
	Trigger string `json:"trigger"`
}

type Approval struct {
	ID          string `json:"approval_id"`
	ApprovedBy  string `json:"approved_by"`
	ApprovedAt  string `json:"approved_at"`
	Channel     string `json:"channel"`
	PlanVersion int64  `json:"plan_version"`
	PlanSHA256  string `json:"plan_sha256"`
}

// Decode refuses unknown members, ambiguous object keys and trailing JSON.
// Invalid semantic fields remain available for per-plan refusal diagnostics.
func Decode(data []byte) (Response, error) {
	var response Response
	if err := json.Unmarshal(data, &response, json.RejectUnknownMembers(true)); err != nil {
		return Response{}, errors.New("브래킷 계획 JSON 형식이 올바르지 않습니다")
	}
	if response.SchemaVersion != SchemaVersion || response.Plans == nil {
		return Response{}, errors.New("브래킷 응답 스키마 또는 plans가 올바르지 않습니다")
	}
	if _, err := time.Parse(time.RFC3339, response.ReadAt); err != nil {
		return Response{}, errors.New("브래킷 응답 read_at이 올바르지 않습니다")
	}
	return response, nil
}

// CanonicalJSON removes approval before applying RFC 8785. Decimal and
// timestamp strings retain their original spelling.
func (p Plan) CanonicalJSON() ([]byte, error) {
	if p.Version < 1 || p.Version > maxVersion {
		return nil, errors.New("계획 version이 범위를 벗어났습니다")
	}
	p.Approval = nil
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	var members map[string]jsontext.Value
	if err := json.Unmarshal(raw, &members); err != nil {
		return nil, err
	}
	delete(members, "approval")
	raw, err = json.Marshal(members)
	if err != nil {
		return nil, err
	}
	canonical := jsontext.Value(raw)
	if err := canonical.Canonicalize(); err != nil {
		return nil, err
	}
	return canonical, nil
}

func (p Plan) SHA256() (string, error) {
	raw, err := p.CanonicalJSON()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

var decimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func positiveDecimal(value string) (*big.Rat, bool) {
	if !decimal.MatchString(value) {
		return nil, false
	}
	num, ok := new(big.Rat).SetString(value)
	return num, ok && num.Sign() > 0
}

func validID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && strings.EqualFold(id.String(), raw)
}

func operator(value string) bool {
	email, ok := strings.CutPrefix(value, "operator:")
	return ok && strings.Contains(email, "@") && !strings.ContainsAny(email, " \t\r\n") &&
		!strings.HasPrefix(email, "@") && !strings.HasSuffix(email, "@")
}

func (p Plan) validateApproval() error {
	a := p.Approval
	if a == nil || a.PlanVersion != p.Version || !validID(a.ID) ||
		!operator(a.ApprovedBy) || (a.Channel != "board" && a.Channel != "pickle") {
		return errors.New("계획 버전에 유효한 운영자 승인이 없습니다")
	}
	if _, err := time.Parse(time.RFC3339, a.ApprovedAt); err != nil {
		return errors.New("승인 시각이 올바르지 않습니다")
	}
	hash, err := p.SHA256()
	if err != nil || !strings.EqualFold(a.PlanSHA256, hash) {
		return errors.New("운영자 승인 SHA-256이 계획과 일치하지 않습니다")
	}
	return nil
}

// Refusal returns the reason a plan cannot arm under the v1 account policy.
func (p Plan) Refusal(now time.Time) error {
	switch p.Account {
	case "kis_live", "toss_live", "upbit_live", "binance_spot_live":
		if err := p.validateApproval(); err != nil {
			return err
		}
	}
	if p.Account != MockAccount {
		return errors.New("v1 계좌는 kis_mock이어야 합니다")
	}
	if !validID(p.ID) || p.Version < 1 || p.Version > maxVersion ||
		(p.CreatedBy != "pickle" && !operator(p.CreatedBy)) {
		return errors.New("계획 ID, 버전 또는 작성자가 올바르지 않습니다")
	}
	if _, err := time.Parse(time.RFC3339, p.CreatedAt); err != nil {
		return errors.New("계획 생성 시각이 올바르지 않습니다")
	}
	until, err := time.Parse(time.RFC3339, p.ValidUntil)
	if err != nil {
		return errors.New("만료 시각이 올바르지 않습니다")
	}
	if p.State == "expired" || !now.Before(until) {
		return errors.New("계획이 만료되었습니다")
	}
	if p.State != "approved" {
		return errors.New("계획이 approved 상태가 아닙니다")
	}
	if p.Market != "kr" || p.Venue != "KRX" || p.Side != "buy" || p.Entry.Type != "limit" ||
		(p.Entry.Trigger != "ask_at_or_below" && p.Entry.Trigger != "none") {
		return errors.New("종목 또는 진입 조건이 올바르지 않습니다")
	}
	qty, ok := positiveDecimal(p.Quantity)
	if !ok || !qty.IsInt() {
		return errors.New("주문 수량이 올바르지 않습니다")
	}
	entry, entryOK := positiveDecimal(p.Entry.Price)
	stop, stopOK := positiveDecimal(p.StopPrice)
	target, targetOK := positiveDecimal(p.TargetPrice)
	if !entryOK || !stopOK || !targetOK || target.Cmp(entry) <= 0 || entry.Cmp(stop) <= 0 {
		return errors.New("가격은 목표가 > 진입가 > 손절가 > 0이어야 합니다")
	}
	if !entry.IsInt() {
		return errors.New("KIS 모의 진입가는 원 단위 정수여야 합니다")
	}
	// Only the validation command uses integer text. The plan retains its wire
	// strings, including trailing zeros, for the approval hash.
	command := executioncontracts.ExecutionCommandV1{
		SchemaVersion: executioncontracts.ExecutionCommandV1SchemaVersion,
		CommandID:     p.ID,
		AccountScope:  executioncontracts.AccountScopeKISMock,
		Side:          p.Side,
		StockCode:     p.Symbol,
		Quantity:      qty.Num().String(),
		Price:         entry.Num().String(),
		OrderType:     p.Entry.Type,
		IssuedAt:      p.CreatedAt,
	}
	if code := kismockedge.ValidateCommand(command); code != "" {
		return fmt.Errorf("KIS 모의 진입 주문 형식 또는 호가 단위 오류 (%s)", code)
	}
	if code := kismockedge.ValidateOrderCaps(command); code != "" {
		return fmt.Errorf("KIS 모의 진입 주문 수량 또는 금액 한도 오류 (%s)", code)
	}
	return nil
}
