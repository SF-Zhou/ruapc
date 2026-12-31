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

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_units import byte_count, milliseconds, seconds  # noqa: E402

# A single-slot acquisition can try another remote after 250 ms. Leave
# another 250 ms for that handshake, the echo and a control round trip.
SERIAL_BLOCK_MIN_MS = 500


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


def run(args, mode, rtr=None, cycle=1):
    recovery = str(args.bin_dir / "recovery")
    block_args = []
    if args.rtr_block_ms:
        block_args = [
            "--rtr-block",
            f"{args.rtr_block_ms}ms",
            "--rtr-block-count",
            str(args.rtr_block_count),
        ]

    def server(host, address, device):
        command = [recovery, "server", "--address", address, "--device", device]
        if args.source_credits:
            command.append("--source-credits")
        if rtr:
            command.extend(["--rtr-fail-device", args.rtr_fail_device])
        if args.rtr_block_ms:
            command.extend(
                [
                    *block_args,
                    "--server-workers",
                    str(args.server_workers),
                    "--server-dispatch-workers",
                    str(args.server_dispatch_workers),
                ]
            )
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
    if args.source_credits:
        client_cmd.append("--source-credits")
    if rtr:
        client_cmd.extend(["--rtr", rtr])
    client_cmd.extend(block_args)
    if args.bytes is not None:
        client_cmd.append(f"--bytes={args.bytes}B")
    for option in ("workers", "cycles", "faults"):
        if rtr and option == "cycles":
            continue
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
                if rtr:
                    if last.get("rtr") != rtr:
                        sys.exit(f"missing {rtr} RTR report")
                    if args.rtr_block_ms:
                        starts = {"observer": args.rtr_block_count}
                        if args.rtr_block_count == 2:
                            starts["secondary"] = 1
                        if len(
                            last.get("blocks_ms", [])
                        ) != args.rtr_block_count or any(
                            last.get(name, {}).get("blocked_at_start") != count
                            for name, count in starts.items()
                        ):
                            sys.exit("missing blocked RTR or independent client result")
                        last["primary"]["require_before_release"] = (
                            rtr == "parallel"
                            or args.rtr_block_ms >= SERIAL_BLOCK_MIN_MS
                        )
                        last["server_workers"] = args.server_workers
                        last["server_dispatch_workers"] = args.server_dispatch_workers
                    line = (json.dumps(dict(last, cycle=cycle)) + "\n").encode()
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
    return last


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
        "--rtr-block",
        dest="rtr_block_ms",
        type=milliseconds,
        metavar="TIME",
        help=(
            "Block failing server RTRs for 1–4000 ms. At "
            f"{SERIAL_BLOCK_MIN_MS} ms or longer the serial primary must also "
            "reply before release."
        ),
    )
    parser.add_argument(
        "--rtr-block-count",
        type=int,
        choices=(1, 2),
        help="Number of simultaneous blocked opens before the observer starts (default 1)",
    )
    parser.add_argument(
        "--server-workers",
        type=int,
        help="Tokio server worker count for --rtr-block (default 8)",
    )
    parser.add_argument(
        "--server-dispatch-workers",
        type=int,
        help="RDMA receive dispatch tasks for --rtr-block (default 8)",
    )
    parser.add_argument(
        "--rtr-fail-device",
        metavar="NIC",
        help=(
            "Run serial and parallel cold starts with a second UP server NIC "
            "that fails every INIT to RTR transition. Each cycle uses fresh processes."
        ),
    )
    parser.add_argument(
        "--isolation", action="store_true", help="run a second server without faults"
    )
    parser.add_argument(
        "--source-credits",
        action="store_true",
        help="exercise one client peer-read credit and one server write slot per NIC",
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
    parser.add_argument(
        "--timeout",
        type=seconds,
        default="5m",
        help="timeout in whole seconds per run (default 5m), reset for each RTR cycle and strategy",
    )
    parser.add_argument(
        "--bytes", type=byte_count, metavar="SIZE", help="payload size (e.g. 1MiB)"
    )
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
    if args.cycles is not None and args.cycles <= 0:
        parser.error("--cycles must be positive")
    if args.rtr_block_ms is not None:
        if args.rtr_block_count is None:
            args.rtr_block_count = 1
        if not args.rtr_fail_device or not 1 <= args.rtr_block_ms <= 4000:
            parser.error("--rtr-block requires --rtr-fail-device and 1ms to 4s")
        if args.bytes is not None or args.workers is not None:
            parser.error("--rtr-block uses cold clients with fixed-size echo requests")
        if args.server_workers is None:
            args.server_workers = 8
        if args.server_dispatch_workers is None:
            args.server_dispatch_workers = 8
        if (
            not 1 <= args.server_workers <= 256
            or not 1 <= args.server_dispatch_workers <= 256
        ):
            parser.error("server worker counts must be in 1–256")
    elif args.rtr_block_count is not None:
        parser.error("--rtr-block-count requires --rtr-block")
    elif args.server_workers is not None or args.server_dispatch_workers is not None:
        parser.error("server worker counts require --rtr-block")
    if args.rtr_fail_device is not None:
        if not args.rtr_fail_device or args.rtr_fail_device == args.server_device:
            parser.error("--rtr-fail-device must name a second server NIC")
        if args.faults is not None or args.isolation or args.source_credits:
            parser.error(
                "--rtr-fail-device runs separately from --faults, --isolation and --source-credits"
            )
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
    cold_failures = 0
    missed_blocks = 0
    for mode in ("direct", "managed") if args.mode == "both" else (args.mode,):
        if args.rtr_fail_device:
            for cycle in range(1, (args.cycles or 1) + 1):
                for rtr in ("serial", "parallel"):
                    report = run(args, mode, rtr, cycle)
                    if args.rtr_block_ms:
                        cold_failures += report["failed"]
                        required = ["observer"]
                        if report["primary"]["require_before_release"]:
                            required.append("primary")
                        if args.rtr_block_count == 2:
                            required.append("secondary")
                        missed_blocks += sum(
                            report[name]["error"] is None
                            and not report[name]["completed_while_blocked"]
                            for name in required
                        )
        else:
            run(args, mode)
    if cold_failures or missed_blocks:
        sys.exit(
            f"Cold RPC failures: {cold_failures}. "
            f"Replies missing evidence of completion before RTR release: {missed_blocks}."
        )


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        sys.exit(f"recovery controller failed: {error}")
