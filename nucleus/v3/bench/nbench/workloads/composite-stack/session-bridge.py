#!/usr/bin/env python3
"""Private-socket transport relay for the composite-stack smoke (card NB-1).

WHY THIS EXISTS (diagnosed 2026-11-27/28 on the n5000 runner sandboxes;
minimal repro in the card's RESULT): the harness starts and stops every
server container through the user systemd manager
(`systemd-run --user --unit ...` / `systemctl --user ...`, src/podman.rs,
card-untouchable). Those commands connect to the manager's *private
socket* at $XDG_RUNTIME_DIR/systemd/private, and sd-bus validates the
socket's peer credentials before speaking: in these sandboxes
SO_PEERCRED reports pid 0 (the manager lives in an ancestor PID
namespace) and SO_PEERGROUPS returns mostly unmapped ids (the sandbox
user namespace maps a single gid), so the check fails with ENODATA
("Failed to connect to user scope bus via local transport") before a
single byte is sent. The same session is healthy everywhere else: the
user-bus path (`systemd-run --user --wait --pipe`, every nb-podman
call) works, and the manager's private socket itself accepts plain
connections from the sandbox — only the sd-bus client-side check
fails.

WHAT THIS DOES: it binds a socket at a shim path with the sandbox's
own credentials (so sd-bus's SO_PEERCRED check passes) and relays
every byte, verbatim and in both directions, to the real manager's
private socket. The client then speaks its native private-socket
protocol end to end — the SASL handshake, the
org.freedesktop.systemd1 method calls, and the manager's native
signal push (job removal, unit state changes) all flow unmodified.
It is a relay, not a policy: no dbus message is inspected, rewritten,
filtered or synthesized.

The smoke only starts this relay when its probe shows the breakage;
on a healthy host the smoke runs exactly as written, without it.

Usage: session-bridge.py <listen-socket-path> <manager-private-socket>
Runs until killed; one thread per connection.
"""

import os
import select
import socket
import sys
import threading


def pump(client: socket.socket, upstream: socket.socket) -> None:
    """Relay bytes verbatim between the two sockets of one connection.

    Either side closing or erroring ends the relay for that connection
    (the peer then sees the socket close, which is the loudest honest
    signal a relay can give). An idle connection is left open: the
    manager holds private-socket connections for the client's lifetime.
    """
    log = os.environ.get("SESSION_BRIDGE_LOG")
    pair = [client, upstream]
    try:
        while True:
            readable, _, _ = select.select(pair, [], [], 60.0)
            if not readable:
                continue  # idle: keep the connection, poll again
            for src in readable:
                data = src.recv(65536)
                if not data:
                    return
                if log:
                    with open(log, "a") as trace:
                        trace.write(
                            "c2m %d\n" % len(data)
                            if src is client
                            else "m2c %d\n" % len(data)
                        )
                (upstream if src is client else client).sendall(data)
    except OSError:
        pass
    finally:
        for s in pair:
            try:
                s.close()
            except OSError:
                pass


def serve(client: socket.socket, target: str) -> None:
    """Relay one client connection to the real manager private socket."""
    upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        upstream.connect(target)
    except OSError:
        # The real socket is unreachable: close the client so sd-bus
        # reports a connection failure instead of hanging.
        try:
            client.close()
        except OSError:
            pass
        return
    pump(client, upstream)


def main() -> int:
    listen_path, target = sys.argv[1], sys.argv[2]
    try:
        os.unlink(listen_path)
    except FileNotFoundError:
        pass
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(listen_path)
    server.listen(32)
    while True:
        client, _ = server.accept()
        threading.Thread(target=serve, args=(client, target), daemon=True).start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
