package zoneplan

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The package does no I/O and reads no clock. binancespotdemo also holds the
// exchange client, so the names used from it are listed too.
func TestImports(t *testing.T) {
	const demo = "github.com/mgh3326/fillwire/internal/binancespotdemo"
	allowed := []string{"cmp", "errors", "fmt", "math/big", "slices", "strings", "time", demo}
	names := map[string][]string{
		"binancespotdemo": {"Decimal", "ParseDecimal", "Filters", "FilterError", "RuleMinQuantity", "RuleMinNotional"},
		// time holds the clock as well as the type of the times given.
		"time": {"Time", "Duration", "Second", "Minute", "Hour"},
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for _, spec := range parsed.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil || !slices.Contains(allowed, path) || spec.Name != nil {
				t.Errorf("%s imports %s", file, spec.Path.Value)
			}
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			selector, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if x, ok := selector.X.(*ast.Ident); ok {
				if list, listed := names[x.Name]; listed && !slices.Contains(list, selector.Sel.Name) {
					t.Errorf("%s uses %s.%s", file, x.Name, selector.Sel.Name)
				}
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no file was checked")
	}
}
