package bracketplan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

const (
	TokenHeader      = "X-Bracket-Plans-Token"
	MaxResponseBytes = 4 << 20
	requestTimeout   = 5 * time.Second
	maxPages         = 50
)

type Client struct {
	endpoint url.URL
	token    string
	http     http.Client
}

func NewClient(baseURL, token string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawPath != "" ||
		u.ForceQuery || u.RawQuery != "" || strings.Contains(baseURL, "#") ||
		(u.Scheme != "https" && !(u.Scheme == "http" && netpolicy.IsLoopbackHost(u.Hostname()))) {
		return nil, errors.New("Factortrail URL은 HTTPS 또는 루프백 HTTP 오리진이어야 합니다")
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return nil, errors.New("Factortrail 토큰이 비어 있거나 올바르지 않습니다")
	}
	u.Path = "/api/bracket-plans"
	var transport http.RoundTripper
	if u.Scheme == "http" {
		// Loopback plaintext is safe only when the request stays off proxies.
		transport = &http.Transport{}
	}
	return &Client{
		endpoint: *u,
		token:    token,
		http: http.Client{
			Timeout:   requestTimeout,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Approved follows next_cursor to the end. It returns every approved plan or
// an error, because a caller reads a missing plan as a cancelled one.
func (c *Client) Approved(ctx context.Context, account string) (Response, error) {
	var all Response
	cursor := ""
	for page := range maxPages {
		response, err := c.approvedPage(ctx, account, cursor)
		if err != nil {
			return Response{}, err
		}
		if page == 0 {
			all = response
		} else {
			all.Plans = append(all.Plans, response.Plans...)
		}
		all.PageReadAts = append(all.PageReadAts, response.ReadAt)
		if response.NextCursor == nil {
			all.NextCursor = nil
			return all, nil
		}
		if *response.NextCursor == "" || *response.NextCursor == cursor {
			return Response{}, errors.New("Factortrail next_cursor가 올바르지 않습니다")
		}
		cursor = *response.NextCursor
	}
	return Response{}, errors.New("Factortrail 계획 페이지 수가 제한을 초과했습니다")
}

func (c *Client) approvedPage(ctx context.Context, account, cursor string) (Response, error) {
	u := c.endpoint
	query := url.Values{"state": {"approved"}, "account": {account}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Response{}, errors.New("Factortrail 요청을 만들 수 없습니다")
	}
	req.Header.Set(TokenHeader, c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return Response{}, errors.New("Factortrail 요청에 실패했습니다")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Response{}, fmt.Errorf("Factortrail 응답 HTTP %d", resp.StatusCode)
	}
	return Read(resp.Body)
}

// Read applies the same bound and wire decoding to an API response or fixture.
func Read(body io.Reader) (Response, error) {
	raw, err := io.ReadAll(io.LimitReader(body, MaxResponseBytes+1))
	if err != nil || len(raw) > MaxResponseBytes {
		return Response{}, errors.New("브래킷 계획 본문을 읽을 수 없거나 크기 제한을 초과했습니다")
	}
	return Decode(raw)
}
