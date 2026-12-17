package unit_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArchitectureLayerBoundaries(t *testing.T) {
	const modPrefix = "github.com/TheGoodDevil00/argus-forge/go/"
	allowed := map[string]map[string]bool{
		"core":        {},
		"resilience":  {"core": true},
		"concurrency": {"core": true, "resilience": true},
		"db":          {"core": true, "resilience": true},
		"data":        {"core": true, "resilience": true, "concurrency": true, "db": true},
		"mail":        {"core": true, "resilience": true, "concurrency": true, "db": true},
	}

	root := filepath.Join("..", "..")
	fset := token.NewFileSet()

	for pkg, allowedDeps := range allowed {
		pkgDir := filepath.Join(root, pkg)
		err := filepath.WalkDir(pkgDir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return err
			}
			file, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if parseErr != nil {
				return parseErr
			}
			for _, imp := range file.Imports {
				impPath := strings.Trim(imp.Path.Value, `"`)
				if !strings.HasPrefix(impPath, modPrefix) {
					continue
				}
				rest := strings.TrimPrefix(impPath, modPrefix)
				targetPkg := strings.Split(rest, "/")[0]
				if targetPkg == pkg {
					continue
				}
				if !allowedDeps[targetPkg] {
					t.Errorf("layering violation: %s (%s) imports disallowed sibling %q", pkg, path, impPath)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", pkg, err)
		}
	}
}
