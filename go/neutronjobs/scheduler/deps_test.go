package scheduler

import (
	"os/exec"
	"strings"
	"testing"
)

// The scheduler is the database-free path: an app that only needs a timer
// must not link a driver or the HTTP framework by importing it. This is the
// Go counterpart of TypeScript's root-export-purity test.
func TestSchedulerStaysDatabaseFree(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	out, err := exec.Command(gobin, "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps: %v\n%s", err, out)
	}
	for _, dep := range strings.Fields(string(out)) {
		switch {
		case strings.Contains(dep, "jackc/"),
			strings.HasPrefix(dep, "github.com/neutron-build/neutron/go/") && dep != "github.com/neutron-build/neutron/go/neutronjobs/scheduler":
			t.Errorf("scheduler depends on %s", dep)
		}
	}
}
