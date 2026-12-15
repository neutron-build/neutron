package neutron

import (
	"net"
	"os"
)

// RunWithSignals runs app.run with quit in place of the process's
// SIGINT/SIGTERM channel and reports the bound address on listening. It lets
// the external tests in this directory (package neutron_test) drive the real
// drain end to end with clients from packages that import neutron.
func RunWithSignals(app *App, addr string, quit <-chan os.Signal, listening func(net.Addr)) error {
	return app.run(addr, runHooks{
		signals:   func() (<-chan os.Signal, func()) { return quit, func() {} },
		listening: listening,
	})
}
