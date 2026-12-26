// Package conventions keeps each shared policy in the one package that owns it.
// It reads every non-test Go file in the repository and fails on a new private
// copy. Fix a failure by calling the named package.
package conventions

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/mgh3326/fillwire/"

// noShared lists the packages whose own link test forbids importing the shared
// ones (the read-only and order-boundary binaries). They keep a private copy.
var noShared = map[string]string{
	"internal/binancebars":    "cmd/binance-bars links only its own packages",
	"internal/binancebarscmd": "cmd/binance-bars links only its own packages",
	"internal/binancefills":   "links only netpolicy",
	"internal/bookreccmd":     "cmd/bookrec has a closed dependency list",
	"internal/upbit":          "cmd/execupbit has a closed dependency list",
}

// plaintextStores are the packages that do not yet require TLS to a remote
// database. Remove a line when its deployed DSNs are confirmed and it moves to
// dbconn.RequireTLS. Do not add one.
var plaintextStores = []string{
	"cmd/bracketrun",
	"internal/chartstore",
	"internal/dailycandle",
	"internal/krcandles",
	"internal/krcomparecmd",
	"internal/krdisclosure",
	"internal/minutebackfill", // pinned to loopback instead
	"internal/stratruncmd",
	"internal/tossflows",
	"internal/upbitminute",
}

type finding struct {
	pos  token.Pos
	rule string
}

// check returns the private copies of shared policies in one file of package
// directory dir.
func check(dir string, file *ast.File) []finding {
	var out []finding
	add := func(n ast.Node, rule string) { out = append(out, finding{n.Pos(), rule}) }
	names := map[string]string{} // local name -> import path
	for _, spec := range file.Imports {
		path, _ := strconv.Unquote(spec.Path.Value)
		name := path[strings.LastIndex(path, "/")+1:]
		if path == "github.com/jackc/pgx/v5" {
			name = "pgx"
		}
		if spec.Name != nil {
			name = spec.Name.Name
		}
		names[name] = path
	}
	// called is the import path and name of a package-level call or reference.
	called := func(expr ast.Expr) (string, string) {
		selector, ok := expr.(*ast.SelectorExpr)
		if !ok {
			return "", ""
		}
		pkg, ok := selector.X.(*ast.Ident)
		if !ok {
			return "", ""
		}
		return names[pkg.Name], selector.Sel.Name
	}
	command := strings.HasPrefix(dir, "cmd/") || strings.HasSuffix(dir, "cmd")
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			path, name := called(n.Fun)
			switch {
			case dir != "internal/kst" && path == "time" && (name == "FixedZone" ||
				name == "LoadLocation" && len(n.Args) == 1 && literal(n.Args[0]) == "Asia/Seoul"):
				add(n, "use kst.Zone for Korean time")
			case dir != "internal/dbconn" && (path == "github.com/jackc/pgx/v5" && (name == "ParseConfig" || name == "Connect") ||
				path == "github.com/jackc/pgx/v5/pgxpool" && (name == "ParseConfig" || name == "New")):
				add(n, "parse a Postgres DSN with dbconn")
			case path == "os" && name == "Exit" && len(n.Args) == 1 && code(n.Args[0]):
				add(n, "name exit codes with exitcode")
			}
			if selector, ok := n.Fun.(*ast.SelectorExpr); ok && selector.Sel.Name == "Get" && len(n.Args) == 1 &&
				strings.EqualFold(literal(n.Args[0]), "Retry-After") && names["retryafter"] == "" {
				add(n, "read Retry-After with retryafter")
			}
		case *ast.BasicLit:
			if dir != "internal/dbconn" && strings.HasPrefix(strings.ToUpper(literal(n)), "SET ROLE ") && !strings.Contains(literal(n), "refused") {
				add(n, "take the writer role with dbconn.AssumeRole")
			}
		case *ast.SelectorExpr:
			if path, name := called(n); path == module+"internal/dbconn" && name == "AllowPlaintext" && !slices.Contains(plaintextStores, dir) {
				add(n, "open the database with dbconn.RequireTLS")
			}
		case *ast.ValueSpec:
			for i, name := range n.Names {
				if strings.HasPrefix(strings.ToLower(name.Name), "exit") && i < len(n.Values) && dir != "internal/exitcode" && code(n.Values[i]) {
					add(n, "name exit codes with exitcode")
				}
			}
		case *ast.FuncDecl:
			if n.Body == nil {
				return true
			}
			if command && returnsInt(n.Type) {
				ast.Inspect(n.Body, func(inner ast.Node) bool {
					if ret, ok := inner.(*ast.ReturnStmt); ok && len(ret.Results) == 1 && code(ret.Results[0]) {
						add(ret, "name exit codes with exitcode")
					}
					_, closure := inner.(*ast.FuncLit)
					return !closure
				})
			}
		case *ast.BlockStmt:
			if dir != "internal/ctxwait" && sleeps(n.List) {
				add(n, "wait with ctxwait.Sleep")
			}
		}
		return true
	})
	return out
}

// sleeps reports a block that ends in the cancellable sleep: a select of
// exactly ctx.Done returning ctx.Err() and a timer returning nil.
func sleeps(list []ast.Stmt) bool {
	if len(list) == 0 {
		return false
	}
	sel, ok := list[len(list)-1].(*ast.SelectStmt)
	if !ok || len(sel.Body.List) != 2 {
		return false
	}
	var canceled, elapsed bool
	for _, stmt := range sel.Body.List {
		clause := stmt.(*ast.CommClause)
		if len(clause.Body) != 1 {
			return false
		}
		ret, ok := clause.Body[0].(*ast.ReturnStmt)
		if !ok || len(ret.Results) != 1 {
			return false
		}
		receive, ok := clause.Comm.(*ast.ExprStmt)
		if !ok {
			return false
		}
		from, ok := receive.X.(*ast.UnaryExpr)
		if !ok {
			return false
		}
		switch channel := from.X.(type) {
		case *ast.CallExpr:
			selector, ok := channel.Fun.(*ast.SelectorExpr)
			canceled = canceled || ok && selector.Sel.Name == "Done"
			if ok && selector.Sel.Name == "After" {
				pkg, plain := selector.X.(*ast.Ident) // an injected clock's After is not a copy
				elapsed = elapsed || plain && pkg.Name == "time"
			}
		case *ast.SelectorExpr:
			result, ok := ret.Results[0].(*ast.Ident)
			elapsed = elapsed || channel.Sel.Name == "C" && ok && result.Name == "nil"
		}
	}
	return canceled && elapsed
}

func literal(expr ast.Expr) string {
	if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.STRING {
		value, _ := strconv.Unquote(lit.Value)
		return value
	}
	return ""
}

// code reports a non-zero integer literal. A plain 0 reads as success.
func code(expr ast.Expr) bool {
	lit, ok := expr.(*ast.BasicLit)
	return ok && lit.Kind == token.INT && lit.Value != "0"
}

func returnsInt(f *ast.FuncType) bool {
	if f.Results == nil || len(f.Results.List) != 1 || len(f.Results.List[0].Names) > 1 {
		return false
	}
	name, ok := f.Results.List[0].Type.(*ast.Ident)
	return ok && name.Name == "int"
}

func TestSharedPoliciesHaveOneCopy(t *testing.T) {
	root := filepath.Join("..", "..")
	files := 0
	for _, top := range []string{"cmd", "internal", "execution_contracts"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			dir := filepath.ToSlash(filepath.Dir(rel))
			files++
			if noShared[dir] != "" {
				return nil
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			for _, f := range check(dir, file) {
				t.Errorf("%s:%d: %s", filepath.ToSlash(rel), fset.Position(f.pos).Line, f.rule)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if files < 100 {
		t.Fatalf("read only %d files", files)
	}
	for dir := range noShared {
		if _, err := os.Stat(filepath.Join(root, dir)); err != nil {
			t.Errorf("noShared names a missing package: %v", err)
		}
	}
	for _, dir := range plaintextStores {
		if _, err := os.Stat(filepath.Join(root, dir)); err != nil {
			t.Errorf("plaintextStores names a missing package: %v", err)
		}
	}
}

func TestCheckFindsEachCopy(t *testing.T) {
	const head = `package p
import ("context"; "net/http"; "os"; "time"
 "github.com/jackc/pgx/v5"; "github.com/jackc/pgx/v5/pgxpool"
 "github.com/mgh3326/fillwire/internal/dbconn")
`
	for name, tc := range map[string]struct {
		body string
		want int
	}{
		"fixed zone":     {`var z = time.FixedZone("KST", 32400)`, 1},
		"seoul":          {`var z, _ = time.LoadLocation("Asia/Seoul")`, 1},
		"new york":       {`var z, _ = time.LoadLocation("America/New_York")`, 0},
		"pool dsn":       {`var c, _ = pgxpool.ParseConfig("")`, 1},
		"pool open":      {`func f(c context.Context) { pgxpool.New(c, "") }`, 1},
		"connect":        {`func f(c context.Context) { pgx.Connect(c, "") }`, 1},
		"set role":       {`var q = "SET ROLE " + "x"`, 1},
		"plaintext":      {`var t = dbconn.AllowPlaintext`, 1},
		"tls":            {`var t = dbconn.RequireTLS`, 0},
		"retry header":   {`func f(h http.Header) string { return h.Get("Retry-After") }`, 1},
		"exit literal":   {`func main() { os.Exit(2) }`, 1},
		"exit constant":  {`const exitConfig = 78`, 1},
		"return literal": {`func run() int { return 2 }`, 1},
		"return zero":    {`func run() int { return 0 }`, 0},
		"timer sleep": {`func f(ctx context.Context) error { t := time.NewTimer(1); defer t.Stop()
 select { case <-ctx.Done(): return ctx.Err()
 case <-t.C: return nil } }`, 1},
		"after sleep": {`func f(ctx context.Context) error {
 select { case <-time.After(1): return nil
 case <-ctx.Done(): return ctx.Err() } }`, 1},
		"clock sleep": {`func f(ctx context.Context, c clock) error {
 select { case <-c.now.After(1): return nil
 case <-ctx.Done(): return ctx.Err() } }`, 0},
		"event wait": {`func f(ctx context.Context, done chan int) error {
 select { case <-done: return nil
 case <-ctx.Done(): return ctx.Err() } }`, 0},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "p.go", head+tc.body, 0)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := check("internal/pcmd", file); len(got) != tc.want {
			t.Errorf("%s: %d findings, want %d: %v", name, len(got), tc.want, got)
		}
	}
}
