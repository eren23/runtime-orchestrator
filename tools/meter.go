// meter.go is the Go half of meter.py. It reads Go file paths from stdin and prints one JSON object for each file:
// the branches, the cyclomatic complexity of each function and the identifiers that the file names.
// Stdlib only, so `go run meter.go` needs no download.
package main

import (
	"bufio"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
)

type function struct {
	Name string `json:"name"`
	Line int    `json:"line"`
	CC   int    `json:"cc"`
}

type result struct {
	Path     string     `json:"path"`
	Branches int        `json:"branches"`
	Funcs    []function `json:"funcs"`
	Refs     []string   `json:"refs"`
	Error    string     `json:"error,omitempty"`
}

// decisions counts the branch points under n: if, for, range, a case or comm clause that is not default, && and ||.
func decisions(n ast.Node) int {
	count := 0
	ast.Inspect(n, func(x ast.Node) bool {
		switch v := x.(type) {
		case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt:
			count++
		case *ast.CaseClause:
			if v.List != nil {
				count++
			}
		case *ast.CommClause:
			if v.Comm != nil {
				count++
			}
		case *ast.BinaryExpr:
			if v.Op == token.LAND || v.Op == token.LOR {
				count++
			}
		}
		return true
	})
	return count
}

// receiver gives the type name of a method receiver: T, *T, T[P] and *T[P] all give T.
func receiver(t ast.Expr) string {
	switch v := t.(type) {
	case *ast.StarExpr:
		return receiver(v.X)
	case *ast.IndexExpr:
		return receiver(v.X)
	case *ast.IndexListExpr:
		return receiver(v.X)
	case *ast.Ident:
		return v.Name
	}
	return "?"
}

func measure(path string) result {
	r := result{Path: path, Funcs: []function{}, Refs: []string{}}
	fset := token.NewFileSet()
	tree, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		r.Error = err.Error()
		return r
	}
	r.Branches = decisions(tree)
	own := map[*ast.Ident]bool{} // The name of a declaration is not a reference to it.
	for _, d := range tree.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok {
			continue
		}
		own[fd.Name] = true
		name := fd.Name.Name
		if fd.Recv != nil && len(fd.Recv.List) > 0 {
			name = receiver(fd.Recv.List[0].Type) + "." + name
		}
		r.Funcs = append(r.Funcs, function{name, fset.Position(fd.Pos()).Line, 1 + decisions(fd)})
	}
	seen := map[string]bool{}
	ast.Inspect(tree, func(x ast.Node) bool {
		if id, ok := x.(*ast.Ident); ok && !own[id] && !seen[id.Name] {
			seen[id.Name] = true
			r.Refs = append(r.Refs, id.Name)
		}
		return true
	})
	return r
}

func main() {
	out := json.NewEncoder(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		if path := strings.TrimSpace(in.Text()); path != "" {
			if err := out.Encode(measure(path)); err != nil {
				os.Exit(1)
			}
		}
	}
	if in.Err() != nil {
		os.Exit(1)
	}
}
