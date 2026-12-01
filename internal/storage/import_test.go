package storage

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestStorageImportsOnlySim enforces the Stage 3 dependency direction:
// internal/storage may import the standard library and internal/sim, and
// nothing else from the module.
func TestStorageImportsOnlySim(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	checked := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		checked++
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("%s: bad import %q", path, imp.Path.Value)
			}
			if p == "raftkv/internal/sim" {
				continue
			}
			first := p
			if i := strings.IndexByte(p, '/'); i >= 0 {
				first = p[:i]
			}
			if !strings.Contains(first, ".") {
				continue // standard library
			}
			t.Errorf("%s imports %q; only standard library and raftkv/internal/sim are allowed", path, p)
		}
	}
	if checked == 0 {
		t.Fatalf("no non-test storage files were checked")
	}
}

// TestSimDoesNotImportStorage keeps the layering one-way.
func TestSimDoesNotImportStorage(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "sim", "*.go"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("%s: bad import %q", path, imp.Path.Value)
			}
			if p == "raftkv/internal/storage" || p == "raftkv/internal/raft" {
				t.Errorf("%s imports %q; internal/sim must not depend on higher layers", path, p)
			}
		}
	}
}
