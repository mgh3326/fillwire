package quote

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// tossRESTFiles are the production files outside gatewayd that may name the
// Toss REST host (operator decision decision/2026-11-30/fillwire-toss-rest-
// allowed). Adding a file is a reviewed change to this list.
var tossRESTFiles = []string{"internal/sourcepool/tosschart/tosschart.go"}

// The daily candle writer's US Toss lane (hk 7495) is the second Toss REST
// file; it pins the same origin and path allowlist.
func init() { tossRESTFiles = append(tossRESTFiles, "internal/dailycandle/toss.go") }

// tossRESTPaths is the allowlist of Toss REST paths fillwire may call: GET
// market-data reads only. No token issuance, account or order path is ever
// added here.
var tossRESTPaths = []string{"/api/v1/candles"}

// TestNoFillwireCodeCanReachTheTossTokenEndpoint scans every non-test Go
// file in the module. fillwire is a read-only consumer of the cached Toss
// token: Toss allows one valid token per client, so a fillwire issue or
// refresh would invalidate the token auto_trader orders with. Outside gatewayd
// (the issuer) no file holds a token path or a credential grant; the Toss REST
// host appears only in tossRESTFiles, which call only GET tossRESTPaths with
// a token from the token manager; the websocket Endpoint stays pinned in Dial.
func TestNoFillwireCodeCanReachTheTossTokenEndpoint(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("module root not found at %s", root)
	}
	// gatewayd owns the Toss/KIS OAuth issuance. NHPLUG has one separately
	// pinned token issuer file; keep that exception file-scoped so unrelated Go
	// code remains covered by the generic credential-marker scan.
	issuerDirs := map[string]bool{
		filepath.Join(root, "internal", "gatewayd"): true,
		filepath.Join(root, "cmd", "gatewayd"):      true,
		// Check consumers of the copied go-toss library separately. Its
		// OAuth API remains isolated from fillwire.
		filepath.Join(root, "internal", "tossapi"): true,
	}
	for dir := range issuerDirs {
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			t.Fatalf("token issuer directory %s not found", dir)
		}
	}
	nhplugIssuer := filepath.Join(root, "internal", "nhplugws", "token.go")
	if info, err := os.Stat(nhplugIssuer); err != nil || info.IsDir() {
		t.Fatalf("NHPLUG token issuer file %s not found", nhplugIssuer)
	}
	kiwoomIssuer := filepath.Join(root, "internal", "kiwoomws", "oauth.go")
	if info, err := os.Stat(kiwoomIssuer); err != nil || info.IsDir() {
		t.Fatalf("Kiwoom mock token issuer file %s not found", kiwoomIssuer)
	}
	// The shared chart token reader issues the read-only chart tokens of Kiwoom and KB in
	// one file (hk 8896). Its hosts are the chart adapters' pinned constants.
	chartIssuer := filepath.Join(root, "internal", "charttokens", "issue.go")
	if info, err := os.Stat(chartIssuer); err != nil || info.IsDir() {
		t.Fatalf("chart token issuer file %s not found", chartIssuer)
	}
	// The KIS client's own token and approval-key requests (go-kis, folded
	// into internal/gokis by hk 7577; linked into the binaries before that
	// too) are KIS OAuth, file-scoped like the issuers above: they must hold
	// no Toss marker, and every other gokis file stays fully scanned.
	kisIssuers := map[string]bool{}
	for _, rel := range []string{"internal/gokis/kis/auth.go", "internal/gokis/kis/request.go"} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if info, err := os.Stat(path); err != nil || info.IsDir() {
			t.Fatalf("KIS token issuer file %s not found", path)
		}
		kisIssuers[path] = true
	}
	forbidden := []string{"oauth2", "/oauth", "client_secret", "client_credentials", "grant_type", "openapi.tossinvest.com", "toss_api_client"}
	restFiles := map[string]bool{}
	for _, rel := range tossRESTFiles {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if info, err := os.Stat(path); err != nil || info.IsDir() {
			t.Fatalf("Toss REST file %s not found", path)
		}
		restFiles[path] = true
	}
	tossHosts := 0
	restHosts := 0
	scanned := 0
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (entry.Name() == ".git" || entry.Name() == "testdata") {
			return filepath.SkipDir
		}
		if entry.IsDir() && issuerDirs[path] {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		scanned++
		text := strings.ToLower(string(raw))
		if hasTossTokenEndpoint(text) {
			t.Errorf("%s can reach the Toss token endpoint", path)
		}
		if path == nhplugIssuer || kisIssuers[path] {
			for _, needle := range []string{"openapi.tossinvest.com", "toss_api_client"} {
				if strings.Contains(text, needle) {
					t.Errorf("%s contains Toss-specific marker %q", path, needle)
				}
			}
		} else if path == kiwoomIssuer {
			if !strings.Contains(text, `mockrestendpoint+"/oauth2/token"`) {
				t.Errorf("%s no longer pins the Kiwoom mock token path to MockRESTEndpoint", path)
			}
			for _, needle := range []string{"openapi.tossinvest.com", "toss_api_client", "tossbaseurl"} {
				if strings.Contains(text, needle) {
					t.Errorf("%s contains Toss-specific marker %q", path, needle)
				}
			}
		} else if path == chartIssuer {
			for _, needle := range []string{"guard.target{host: kiwoomchart.host,", "guard.target{host: kbchart.host,", `"https://"+s.target.host+tokenpath`} {
				if !strings.Contains(text, needle) {
					t.Errorf("%s no longer holds %q", path, needle)
				}
			}
			if strings.Count(text, "://") != 1 {
				t.Errorf("%s names a URL besides the pinned one", path)
			}
			for _, needle := range []string{"openapi.tossinvest.com", "toss_api_client", "tossbaseurl"} {
				if strings.Contains(text, needle) {
					t.Errorf("%s contains Toss-specific marker %q", path, needle)
				}
			}
		} else if restFiles[path] {
			// The REST host is allowed here; everything else stays forbidden.
			for _, needle := range forbidden {
				if needle != "openapi.tossinvest.com" && strings.Contains(text, needle) {
					t.Errorf("%s contains %q", path, needle)
				}
			}
			for _, violation := range tossRESTViolations(text, tossRESTPaths) {
				t.Errorf("%s: %s", path, violation)
			}
			restHosts += strings.Count(text, "openapi.tossinvest.com")
		} else {
			for _, needle := range forbidden {
				if strings.Contains(text, needle) {
					t.Errorf("%s contains %q", path, needle)
				}
			}
		}
		tossHosts += strings.Count(text, "tossinvest.com")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if scanned < 10 {
		t.Fatalf("scanned only %d files", scanned)
	}
	if tossHosts-restHosts != 1 || !strings.Contains(Endpoint, "openapi-ws.tossinvest.com") {
		t.Fatalf("tossinvest.com appears %d times outside the Toss REST files; want exactly the websocket Endpoint", tossHosts-restHosts)
	}
	if restHosts != len(tossRESTFiles) {
		t.Fatalf("the Toss REST host appears %d times in %d REST files; want one pinned host per file", restHosts, len(tossRESTFiles))
	}
}

// TestTossAPIRestrictedToFlowReads keeps the copied OAuth client isolated.
// Only the collector may import its narrow, read-only FlowClient.
func TestTossAPIRestrictedToFlowReads(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	flowProtocol := filepath.Join(root, "internal", "tossapi", "flows.go")
	raw, err := os.ReadFile(flowProtocol)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ToLower(string(raw))
	if strings.Contains(text, "oauth") {
		t.Errorf("%s refers to OAuth issuance", flowProtocol)
	}
	paths := []string{"/api/v1/rankings/investor-trading", "/api/v1/sectors", "/api/v1/sectors/", "/stocks", "/api/v1/sectors/rankings"}
	for _, violation := range tossRESTViolations(text, paths) {
		t.Errorf("%s: %s", flowProtocol, violation)
	}
	flowUses := map[string][]string{
		"collector.go":      {"FlowClient"},
		"main.go":           {"FlowClient", "NewFlowClient", "TokenProvider", "WithLimiter"},
		"symbol_master.go":  {"FlowClient", "NewFlowClient", "Stocks", "Prices", "TokenProvider", "Limiter", "WithLimiter", "ErrTransportFailure"},
		"collector_test.go": {"NewFlowClient", "WithHTTPClient"},
	}
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (entry.Name() == ".git" || entry.Name() == "testdata" || path == filepath.Join(root, "internal", "tossapi")) {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		allowed := flowUses[entry.Name()]
		collectorFile := filepath.Dir(path) == filepath.Join(root, "internal", "tossflows") && allowed != nil
		mode := parser.ImportsOnly
		if collectorFile {
			mode = 0
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, mode)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			if !isTossAPIImport(spec.Path.Value) {
				continue
			}
			if !collectorFile || (spec.Name != nil && spec.Name.Name != "tossapi") {
				t.Errorf("%s imports the isolated Toss API package", path)
				continue
			}
			ast.Inspect(file, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if ok {
					pkg, qualified := selector.X.(*ast.Ident)
					if qualified && pkg.Name == "tossapi" && !slices.Contains(allowed, selector.Sel.Name) {
						t.Errorf("%s uses non-allowlisted Toss API symbol %s", path, selector.Sel.Name)
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func isTossAPIImport(literal string) bool {
	const importPath = "github.com/mgh3326/fillwire/internal/" + "tossapi"
	path, err := strconv.Unquote(literal)
	return err == nil && path == importPath
}

func TestTossAPIImportGuardDecodesGoStringLiterals(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "fixture.go", `package fixture; import "github.com/mgh3326/fillwire/internal/toss\u0061pi"`, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	if len(file.Imports) != 1 || !isTossAPIImport(file.Imports[0].Path.Value) {
		t.Fatalf("escaped import literal was not identified as internal/tossapi: %+v", file.Imports)
	}
}

var (
	tossPathLiteral = regexp.MustCompile(`"(/[a-z0-9_.-][a-z0-9_/.-]*)"`)
	nonGETMethod    = regexp.MustCompile(`method(post|put|patch|delete)|"(post|put|patch|delete)"`)
	// accountOrOrder marks account, order and credential vocabulary that a
	// market-data reader never needs.
	accountOrOrder = regexp.MustCompile(`/(oauth|token|account|accounts|order|orders|trading|trade|balance|balances|assets|holdings|positions)\b|client_id|client_secret|appsecret`)
)

// tossRESTViolations checks one lower-cased Toss REST file: every path
// literal is an allowlisted GET market-data path, no non-GET method is named,
// and no token, account or order vocabulary appears.
func tossRESTViolations(text string, paths []string) []string {
	var violations []string
	for _, match := range tossPathLiteral.FindAllStringSubmatch(text, -1) {
		if !slices.Contains(paths, match[1]) {
			violations = append(violations, "path "+match[1]+" is not an allowlisted Toss market-data path")
		}
	}
	if nonGETMethod.MatchString(text) {
		violations = append(violations, "names a non-GET HTTP method")
	}
	if found := accountOrOrder.FindString(text); found != "" {
		violations = append(violations, "contains token, account or order vocabulary "+found)
	}
	return violations
}

func TestTossRESTViolationsCatchesForbiddenCalls(t *testing.T) {
	allowed := `const host = "https://openapi.tossinvest.com"; const p = "/api/v1/candles"; getjson(ctx, host+p)`
	if got := tossRESTViolations(allowed, tossRESTPaths); len(got) != 0 {
		t.Fatalf("allowed reader flagged: %v", got)
	}
	for name, code := range map[string]string{
		"token path":      `const p = "/oauth2/token"`,
		"account path":    `const p = "/api/v1/accounts"`,
		"order path":      `const p = "/api/v1/orders"`,
		"other read path": `const p = "/api/v1/quotes"`,
		"post method":     `http.newrequestwithcontext(ctx, http.methodpost, url, nil)`,
		"post literal":    `req.method = "post"`,
		"client secret":   `form.set("client_secret", s)`,
	} {
		if got := tossRESTViolations(strings.ToLower(code), tossRESTPaths); len(got) == 0 {
			t.Errorf("%s: not flagged", name)
		}
	}
}

func hasTossTokenEndpoint(text string) bool {
	tossBase := strings.Contains(text, "openapi.tossinvest.com") || strings.Contains(text, "tossbaseurl")
	tokenPath := strings.Contains(text, "/oauth2/token") || strings.Contains(text, "toss_oauth_token_path")
	return tossBase && tokenPath
}

func TestTossTokenEndpointGuardScopesOAuthPathByTossHost(t *testing.T) {
	tests := []struct {
		name string
		code string
		want bool
	}{
		{
			name: "Toss token endpoint is caught",
			code: `http.Post("https://openapi.tossinvest.com/oauth2/token", body)`,
			want: true,
		},
		{
			name: "Kiwoom mock token endpoint is allowed",
			code: `http.Post(MockRESTEndpoint+"/oauth2/token", body)`,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hasTossTokenEndpoint(strings.ToLower(tt.code)); got != tt.want {
				t.Fatalf("hasTossTokenEndpoint(%q) = %v, want %v", tt.code, got, tt.want)
			}
		})
	}
}
