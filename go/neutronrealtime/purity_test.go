package neutronrealtime

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// deprecatedDriverFiles are the only files in this package allowed to import
// the database driver, because they hold the deprecated NucleusStream and
// NucleusHubBridge. When they are removed, delete this list, and the test
// below checks the whole package with a plain `go list -deps`.
var deprecatedDriverFiles = map[string]bool{"nucleus_stream.go": true}

// driverImport reports whether an import path belongs to the database
// driver: pgx and its helpers, or the nucleus client that wraps them.
func driverImport(path string) bool {
	return strings.Contains(path, "github.com/jackc/") ||
		path == "github.com/neutron-build/neutron/go/nucleus" ||
		strings.HasPrefix(path, "github.com/neutron-build/neutron/go/nucleus/")
}

// goListDeps runs `go list -deps` on args from dir and returns every
// dependency's import path.
func goListDeps(t *testing.T, dir string, args ...string) []string {
	t.Helper()
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go command not found")
	}
	cmd := exec.Command(gobin, append([]string{"list", "-deps", "-f", "{{.ImportPath}}"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps %v: %v\n%s", args, err, out)
	}
	return strings.Fields(string(out))
}

// TestCorePackagesStayDriverFree is the Go counterpart of TypeScript's
// root-export-purity test: realtime and scheduling are database-free
// features, so importing them must not link pgx (AGENTS.md: other models are
// opt-in imports). The Nucleus bridges live in nucleusbridge for that reason.
//
// neutronrealtime itself is checked file by file until the deprecated
// bridges are removed: every non-test file except deprecatedDriverFiles,
// listed together as one package, must be driver-free.
func TestCorePackagesStayDriverFree(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var core []string
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || deprecatedDriverFiles[f] {
			continue
		}
		core = append(core, f)
	}
	if len(core) == 0 {
		t.Fatal("no source files found")
	}

	checks := map[string][]string{
		"neutronrealtime (without the deprecated bridges)": goListDeps(t, ".", core...),
		"neutronjobs/scheduler":                            goListDeps(t, ".", "../neutronjobs/scheduler"),
	}
	for name, deps := range checks {
		for _, dep := range deps {
			if driverImport(dep) {
				t.Errorf("%s depends on %s; database bridges belong in an opt-in package", name, dep)
			}
		}
	}

	// The bridges' new home does depend on the driver; if it stopped
	// matching, driverImport would be checking for the wrong paths.
	found := false
	for _, dep := range goListDeps(t, ".", "./nucleusbridge") {
		if strings.Contains(dep, "github.com/jackc/") {
			found = true
			break
		}
	}
	if !found {
		t.Error("nucleusbridge no longer depends on github.com/jackc/...; update driverImport")
	}
}
