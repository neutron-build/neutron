#!/bin/sh
# Binary size of small Neutron programs, with and without the validator.
#
# Builds three sample programs against the checked-out go/ module, once by
# default and once with -tags neutron_novalidate, and prints their sizes:
#
#   middleware  neutron.Recover() + neutron.RequestID() around a stdlib mux
#   typed       neutron.New() + one typed route (untagged input) + Handler()
#   stdlib      a stdlib ServeMux hello world, for reference
#
# The build flags match the measurement the neutron_novalidate tag was sized
# from: CGO_ENABLED=0 -trimpath -ldflags="-s -w". Sizes depend on Go version
# and target, so compare the two columns, not absolute numbers across hosts.
#
#   sh go/benchmarks/binary-size/size.sh            # print the table
#   MIN_SAVED_BYTES=2500000 sh .../size.sh          # also fail if the
#                                                   # middleware saving is lower
set -eu

here=$(cd "$(dirname "$0")" && pwd)
sdk=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

cat > "$work/go.mod" <<MOD
module neutronsize

go 1.26.0

require github.com/neutron-build/neutron/go v0.0.0

replace github.com/neutron-build/neutron/go => "$sdk"
MOD
cp "$sdk/go.sum" "$work/go.sum"

mkdir -p "$work/middleware" "$work/typed" "$work/stdlib"
cat > "$work/middleware/main.go" <<'GO'
package main

import (
	"net/http"

	"github.com/neutron-build/neutron/go/neutron"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	_ = http.ListenAndServe(":8080", neutron.Chain(neutron.RequestID(), neutron.Recover())(mux))
}
GO
cat > "$work/typed/main.go" <<'GO'
package main

import (
	"context"
	"net/http"

	"github.com/neutron-build/neutron/go/neutron"
)

type in struct {
	Name string `json:"name"`
}

type out struct {
	Hello string `json:"hello"`
}

func main() {
	app := neutron.New()
	neutron.Post(app.Router(), "/hello", func(_ context.Context, i in) (out, error) {
		return out{Hello: i.Name}, nil
	})
	_ = http.ListenAndServe(":8080", app.Handler())
}
GO
cat > "$work/stdlib/main.go" <<'GO'
package main

import "net/http"

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	_ = http.ListenAndServe(":8080", mux)
}
GO

cd "$work"
GOFLAGS=-mod=mod go mod tidy >/dev/null 2>&1 || GOFLAGS=-mod=mod go mod download

size() { wc -c < "$1" | tr -d ' '; }
build() { # name tags
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" ${2:+-tags "$2"} -o "$work/bin-$1-${2:-default}" "./$1"
	size "$work/bin-$1-${2:-default}"
}

printf '%s\n' "$(go version)"
printf '%-12s %12s %14s %12s\n' program default novalidate saved
saved_mw=0
for p in middleware typed stdlib; do
	d=$(build "$p" "")
	n=$(build "$p" neutron_novalidate)
	s=$((d - n))
	[ "$p" = middleware ] && saved_mw=$s
	printf '%-12s %12d %14d %12d\n' "$p" "$d" "$n" "$s"
done

if [ -n "${MIN_SAVED_BYTES:-}" ] && [ "$saved_mw" -lt "$MIN_SAVED_BYTES" ]; then
	echo "middleware binary saved $saved_mw bytes, want at least $MIN_SAVED_BYTES" >&2
	exit 1
fi
