#!/usr/bin/env python3
"""Run RDMA recovery tests on two hosts over SSH and print client JSON Lines."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import shlex
import signal
import subprocess
import sys


@contextmanager
def remote(host, timeout, command, stdin=subprocess.PIPE):
    # Bound the remote process group even if the controller disappears.
    command = ["timeout", "--kill-after=5s", f"{timeout}s", *command]
    ssh = ["ssh", "-T", "-oBatchMode=yes", "-oConnectTimeout=10", "--", host]
    with subprocess.Popen(
        [*ssh, "exec " + shlex.join(command)], stdin=stdin, stdout=subprocess.PIPE
    ) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def run(args, mode):
    recovery = str(args.bin_dir / "recovery")
    server_cmd = [
        recovery,
        "server",
        "--address",
        args.address,
        "--device",
        args.server_device,
    ]
    client_cmd = [
        "env",
        "RUST_LOG=off",
        recovery,
        "client",
        "--device",
        args.client_device,
    ]
    if mode == "managed":
        client_cmd.extend(["--ruapcd", str(args.bin_dir / "ruapcd")])
    for option in ("bytes", "workers", "cycles", "faults"):
        value = getattr(args, option)
        if value is not None:
            client_cmd.append(f"--{option}={value}")

    # Also bound local SSH startup, stalled pipes and exit after remote timeout.
    signal.alarm(args.timeout + 20)
    with (
        remote(args.server, args.timeout, server_cmd) as server,
        remote(args.client, args.timeout, client_cmd, server.stdout) as client,
    ):
        # SSH forwards server replies straight to client stdin via a local pipe.
        server.stdout.close()
        last = {}
        for line in client.stdout:
            if line.startswith(b">"):
                server.stdin.write(line[1:])
                server.stdin.flush()
            else:
                last = json.loads(line)
                if not isinstance(last, dict) or last.get("mode") != mode:
                    sys.exit(f"invalid {mode} recovery report")
                sys.stdout.buffer.write(line)
                sys.stdout.buffer.flush()
        server.stdin.close()
        client_rc = client.wait()
        server_rc = server.wait()
        if client_rc or server_rc:
            sys.exit(f"{mode} recovery failed (client {client_rc}, server {server_rc})")
        if last.get("audit") != "passed":
            sys.exit(f"missing successful {mode} recovery audit")
    signal.alarm(0)


def stop(signum, _frame):
    if signum == signal.SIGALRM:
        sys.exit("recovery controller timed out")
    sys.exit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--server", required=True, metavar="HOST")
    parser.add_argument("--client", required=True, metavar="HOST")
    parser.add_argument("--address", required=True, metavar="IP:PORT")
    parser.add_argument("--server-device", required=True, metavar="NIC")
    parser.add_argument("--client-device", required=True, metavar="NIC")
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=("direct", "managed", "both"), default="both")
    parser.add_argument("--timeout", type=int, default=300, help="seconds per mode")
    parser.add_argument("--bytes", type=int)
    parser.add_argument("--workers", type=int)
    parser.add_argument("--cycles", type=int)
    parser.add_argument("--faults", help="comma-separated fault sequence")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, stop)
    for mode in ("direct", "managed") if args.mode == "both" else (args.mode,):
        run(args, mode)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        sys.exit(f"recovery controller failed: {error}")
