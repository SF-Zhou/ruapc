#!/usr/bin/env python3
"""Run RDMA recovery tests over SSH and print client JSON Lines."""

import argparse
from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
import shlex
import signal
import subprocess
import sys


@contextmanager
def remote(host, timeout, command):
    # Bound the remote process group even if the controller disappears.
    command = ["timeout", "--kill-after=5s", f"{timeout}s", *command]
    ssh = ["ssh", "-T", "-oBatchMode=yes", "-oConnectTimeout=10", "--", host]
    with subprocess.Popen(
        [*ssh, "exec " + shlex.join(command)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def reply(server, client):
    line = server.stdout.readline()
    if not line.endswith(b"\n"):
        sys.exit("recovery server disconnected before sending a complete reply")
    client.stdin.write(line)
    client.stdin.flush()


def run(args, mode):
    recovery = str(args.bin_dir / "recovery")

    def server(host, address, device):
        command = [recovery, "server", "--address", address, "--device", device]
        return remote(host, args.timeout, command)

    client_cmd = [
        "env",
        "RUST_LOG=off",
        recovery,
        "client",
        "--device",
        args.client_device,
    ]
    if mode == "managed":
        client_cmd.extend(["--ruapcd-bin", str(args.bin_dir / "ruapcd")])
    if args.isolation:
        client_cmd.append("--isolation")
    for option in ("bytes", "workers", "cycles", "faults"):
        value = getattr(args, option)
        if value is not None:
            client_cmd.append(f"--{option}={value}")

    # Also bound local SSH startup, stalled pipes and exit after remote timeout.
    signal.alarm(args.timeout + 20)
    with ExitStack() as stack:
        servers = {
            b">": stack.enter_context(
                server(args.server, args.address, args.server_device)
            )
        }
        if args.isolation:
            servers[b"@"] = stack.enter_context(
                server(args.healthy_server, args.healthy_address, args.healthy_device)
            )
        client = stack.enter_context(remote(args.client, args.timeout, client_cmd))
        # Forward the bootstrap addresses in primary, healthy order. Each
        # subsequent command has exactly one reply from its selected server.
        for child in servers.values():
            reply(child, client)
        last = {}
        finished = set()
        for line in client.stdout:
            if not line.endswith(b"\n"):
                sys.exit("incomplete recovery client message")
            marker = line[:1]
            if marker in servers:
                last = {}
                command = line[1:]
                if marker == b"@" and command not in (b'"Status"\n', b'"Finish"\n'):
                    sys.exit("invalid command for healthy peer")
                child = servers[marker]
                child.stdin.write(command)
                child.stdin.flush()
                reply(child, client)
                if command == b'"Finish"\n':
                    finished.add(marker)
            else:
                last = json.loads(line)
                if not isinstance(last, dict) or last.get("mode") != mode:
                    sys.exit(f"invalid {mode} recovery report")
                sys.stdout.buffer.write(line)
                sys.stdout.buffer.flush()
        for child in servers.values():
            child.stdin.close()
        client_rc = client.wait()
        server_rcs = [child.wait() for child in servers.values()]
        if client_rc or any(server_rcs):
            sys.exit(
                f"{mode} recovery failed (client {client_rc}, servers {server_rcs})"
            )
        if finished != servers.keys() or last.get("audit") != "passed":
            sys.exit(f"missing successful {mode} recovery audit")
        if args.isolation:
            healthy = last.get("healthy")
            if (
                not isinstance(healthy, dict)
                or healthy.get("audit") != "passed"
                or healthy.get("failed") != 0
                or not healthy.get("issued")
            ):
                sys.exit(f"missing successful {mode} healthy peer audit")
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
    parser.add_argument(
        "--isolation", action="store_true", help="run a second server without faults"
    )
    parser.add_argument("--healthy-server", metavar="HOST", help="defaults to --server")
    parser.add_argument(
        "--healthy-address",
        metavar="IP:PORT",
        help="defaults to the server IP with port 0",
    )
    parser.add_argument(
        "--healthy-device", metavar="NIC", help="defaults to --server-device"
    )
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=("direct", "managed", "both"), default="both")
    parser.add_argument("--timeout", type=int, default=300, help="seconds per mode")
    parser.add_argument("--bytes", type=int)
    parser.add_argument("--workers", type=int)
    parser.add_argument("--cycles", type=int)
    parser.add_argument(
        "--faults",
        help=(
            "Comma-separated sequence, defaults to one,all,restart,pause. "
            "Include capacity to block path replacement with CQ pressure."
        ),
    )
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    if not args.isolation and any(
        (args.healthy_server, args.healthy_address, args.healthy_device)
    ):
        parser.error("--healthy-* options require --isolation")
    if args.isolation:
        args.healthy_server = args.healthy_server or args.server
        if args.healthy_server != args.server and not (
            args.healthy_address and args.healthy_device
        ):
            parser.error("a separate host needs --healthy-address and --healthy-device")
        args.healthy_address = (
            args.healthy_address or args.address.rsplit(":", 1)[0] + ":0"
        )
        args.healthy_device = args.healthy_device or args.server_device

    for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, stop)
    for mode in ("direct", "managed") if args.mode == "both" else (args.mode,):
        run(args, mode)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        sys.exit(f"recovery controller failed: {error}")
