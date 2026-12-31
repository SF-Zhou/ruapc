#!/usr/bin/env python3
"""Compare direct and managed RDMA on one Linux host. See ruapc-demo/README.md."""

import argparse
from contextlib import ExitStack, contextmanager
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import signal
from statistics import median
import subprocess
import tempfile
import time

from bench_units import microseconds, seconds


KIB = 1024
MIB = KIB * KIB
DEFAULT_CORES = 4
DEFAULT_POLL_THREADS = 1
DEFAULT_DISPATCH_WORKERS = 32
DEFAULT_RECV_QUEUE_LEN = 8

# Each tuple is one client process (method, bytes, coroutines).
CASES = {
    "echo16": [("echo", 16, 1)],
    "echo4k": [("echo", 4 * KIB, 1)],
    "echo1m": [("echo", MIB, 1)],
    "echo16-c64": [("echo", 16, 64)],
    "echo16-c256": [("echo", 16, 256)],
    "echo16-c512": [("echo", 16, 512)],
    "echo16-c768": [("echo", 16, 768)],
    "echo16-c1024": [("echo", 16, 1024)],
    "echo16-c2048": [("echo", 16, 2048)],
    "read64k": [("read", 64 * KIB, 1)],
    "read1m": [("read", MIB, 1)],
    "read1m-c8": [("read", MIB, 8)],
    "write64k": [("write", 64 * KIB, 1)],
    "write1m": [("write", MIB, 1)],
    "lent1m": [("write-lent", MIB, 1)],
    "lent1m-c8": [("write-lent", MIB, 8)],
    "echo16-p4": [("echo", 16, 8)] * 4,
    "echo16-p4-c256": [("echo", 16, 256)] * 4,
    "mixed-p4": [("echo", 16, 4)]
    + [(method, 64 * KIB, 4) for method in ("read", "write", "write-lent")],
}


def build_features(binary):
    # Older binaries reject this option. An empty list means a successful
    # query with all features disabled, while null means unknown.
    result = subprocess.run(
        [binary.resolve(), "--build-features"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    return result.stdout.splitlines() if result.returncode == 0 else None


def record_environment(args):
    output = args.output
    output.mkdir(parents=True)
    manifest = vars(args).copy()
    binaries = ["server", "client"]
    if args.mode != "direct":
        binaries.append("ruapcd")
    manifest.update(
        {
            "cases": CASES,
            "binaries": {
                name: sha256((args.bin_dir / name).read_bytes()).hexdigest()
                for name in binaries
            },
            "features": {
                name: build_features(args.bin_dir / name) for name in binaries
            },
            "lock": sha256(Path("Cargo.lock").read_bytes()).hexdigest(),
            "revision": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True
            ).strip(),
            "changes": subprocess.check_output(["git", "status", "--short"], text=True),
            "toolchain": subprocess.check_output(["rustc", "-Vv"], text=True),
            "cpu": subprocess.check_output(["lscpu"], text=True),
            "rate": (
                Path("/sys/class/infiniband") / args.device / "ports/1/rate"
            ).read_text(),
        }
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str))
    daemon = {
        "buffer_pool_memory": "1GiB",
        "rdma": {
            "path": {"device_filter": [args.device]},
            "peers": {
                "connections_per_remote_nic": args.conns_per_remote_nic,
                "connections_per_peer": args.conns_per_peer,
            },
            "polling": {
                "poll_spin": f"{args.poll_spin_us}us",
                "dispatch_spin": f"{args.dispatch_spin_us}us",
                "poll_threads_per_device": getattr(
                    args, "poll_threads", DEFAULT_POLL_THREADS
                ),
                "dispatch_workers": getattr(
                    args, "dispatch_workers", DEFAULT_DISPATCH_WORKERS
                ),
            },
            "connection": {
                "recv_queue_len": getattr(
                    args, "recv_queue_len", DEFAULT_RECV_QUEUE_LEN
                )
            },
        },
    }
    if getattr(args, "manager_lanes", None) is not None:
        daemon["rdma_manager_lanes"] = args.manager_lanes
    if getattr(args, "manager_workers", None) is not None:
        daemon["rdma_manager_workers"] = args.manager_workers
    (output / "daemon.json").write_text(json.dumps(daemon, indent=2))


@contextmanager
def process(args, log, offset, binary, *flags):
    low = args.cpu_base + offset
    high = low + getattr(args, "cores_per_process", DEFAULT_CORES) - 1
    cmd = [
        "numactl",
        f"--physcpubind={low}-{high}",
        f"--membind={args.numa_node}",
        str(args.bin_dir / binary),
        *map(str, flags),
    ]
    workers = args.worker_threads
    if binary == "ruapcd":
        workers = getattr(args, "daemon_workers", None) or workers
    env = dict(
        os.environ,
        TOKIO_WORKER_THREADS=str(workers),
        RUST_LOG="info,ruapc::rdma::rdma_socket_pool::accept=debug",
    )
    with log.open("w") as out:
        print(json.dumps(cmd), file=out, flush=True)
        child = subprocess.Popen(cmd, env=env, stdout=out, stderr=subprocess.STDOUT)
        try:
            yield child
        finally:
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                    raise
            if child.returncode not in (0, -signal.SIGINT):
                raise RuntimeError(f"{binary} exited {child.returncode}, see {log}")


def ready(child, check, log):
    deadline = time.monotonic() + 15
    while child.poll() is None and time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.01)
    raise RuntimeError(f"startup failed, see {log}")


def usage(child):
    root = Path("/proc") / str(child.pid)
    text = (root / "status").read_text() + (root / "smaps_rollup").read_text()
    stats = {
        k: int(v) for k, v in re.findall(r"^(Pss|VmPin|Threads):\s+(\d+)", text, re.M)
    }
    stats["uverbs"] = sum(
        p.resolve().name.startswith("uverbs") for p in (root / "fd").iterdir()
    )
    return stats


def cpu_seconds(child):
    # utime and stime, fields 14 and 15 in /proc/pid/stat. comm can contain spaces.
    stat = (
        (Path("/proc") / str(child.pid) / "stat").read_text().rsplit(")", 1)[1].split()
    )
    return (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")


def results(log, offered=None):
    text = log.read_text()
    counts = re.search(r"requests: (\d+) ok, (\d+) fails, (\d+) req/s", text)
    if not counts or int(counts[2]) or int(counts[1]) == 0:
        raise RuntimeError(f"no verified sample, see {log}")
    timings = {
        q: float(re.search(rf" {re.escape(q)}=([\d.]+)", text)[1])
        for q in ("p50", "p99", "p99.9")
    }
    result = {"ok": int(counts[1]), "rate": int(counts[3]), **timings}
    if offered is not None:
        pace = re.search(
            r"arrivals: (\d+) offered, (\d+) unissued, dispatch delay p99_us=([\d.]+)",
            text,
        )
        if (
            not pace
            or int(pace[1]) != offered
            or int(pace[2]) + result["ok"] != offered
        ):
            raise RuntimeError(f"inconsistent arrival count, see {log}")
        result.update(
            offered=offered, unissued=int(pace[2]), delay_p99_us=float(pace[3])
        )
    return result


def trial(args, number, case, managed):
    mode = "managed" if managed else "direct"
    run = args.output / f"{number}-{case}-{mode}"
    run.mkdir()
    print(run, flush=True)
    with tempfile.TemporaryDirectory() as local, ExitStack() as stack:
        sock = Path(local) / "control.sock"

        def start(binary, offset, *flags, label=None):
            log = run / f"{label or binary}.log"
            child = stack.enter_context(process(args, log, offset, binary, *flags))
            return child, log

        runtime = f"--worker-threads={args.worker_threads}"
        rdma = [
            f"--rdma-devices={args.device}",
            f"--conns-per-remote-nic={args.conns_per_remote_nic}",
            f"--conns-per-peer={args.conns_per_peer}",
            f"--poll-spin={args.poll_spin_us}us",
            f"--dispatch-spin={args.dispatch_spin_us}us",
            f"--poll-threads={args.poll_threads}",
            f"--dispatch-workers={args.dispatch_workers}",
            f"--recv-queue-len={args.recv_queue_len}",
        ]
        server, listener = start("server", 0, "127.0.0.1:0", runtime, *rdma)
        match = ready(
            server,
            lambda: re.search(
                r"Serving .* on (127\.0\.0\.1:\d+)", listener.read_text()
            ),
            listener,
        )
        participants = []
        if managed:
            daemon, log = start(
                "ruapcd",
                args.cores_per_process,
                "--sock",
                sock,
                "--config",
                args.output / "daemon.json",
            )
            ready(daemon, sock.is_socket, log)
            participants.append(daemon)
            route = [f"--ruapcd={sock}"]
        else:
            route = rdma
        if managed and args.sdk_workers:
            runtime = f"--worker-threads={args.sdk_workers}"
        clients = []
        logs = []
        for i, (rpc, size, workers) in enumerate(CASES[case]):
            size_flag = "--payload-size" if rpc == "echo" else "--buffer-size"
            client, log = start(
                "client",
                (2 + i) * args.cores_per_process,
                f"tcp+rdma://{match[1]}",
                *route,
                runtime,
                "--bench",
                "--use-msgpack",
                f"--rpc={rpc}",
                f"{size_flag}={size}B",
                f"--coroutines={workers}",
                f"--warmup={args.warmup}s",
                f"--duration={args.warmup + args.seconds}s",
                *([f"--offered-rps={args.offered_rps}"] if args.offered_rps else []),
                label=f"client-{i}",
            )
            clients.append(client)
            logs.append(log)
        participants.extend(clients)
        time.sleep(args.warmup + args.seconds / 4)
        t_start = time.monotonic()
        before = [cpu_seconds(p) for p in participants]
        time.sleep(args.seconds / 2)
        after = [cpu_seconds(p) for p in participants]
        elapsed = time.monotonic() - t_start
        snapshot = [usage(p) for p in participants]
        for stats, t0, t1 in zip(snapshot, before, after):
            stats["cpu_cores"] = round((t1 - t0) / elapsed, 3)
        resources = {"server": usage(server), "client_side": snapshot}
        (run / "resources.json").write_text(json.dumps(resources, indent=2))
        expected = [True] + [False] * len(clients) if managed else [True] * len(clients)
        if [bool(s["uverbs"]) for s in snapshot] != expected:
            raise RuntimeError(
                f"unexpected RDMA device ownership, see {run}/resources.json"
            )
        for client, log in zip(clients, logs):
            if client.wait(timeout=args.seconds + 30):
                raise RuntimeError(f"client failed, see {log}")
        if server.poll() is not None or (managed and daemon.poll() is not None):
            raise RuntimeError(f"daemon or server exited, see {run}")
        qps = listener.read_text().count("RDMA accepted connection activated")
        if not qps:
            raise RuntimeError(f"no confirmed RDMA connection, see {listener}")
    offered = args.offered_rps * args.seconds if args.offered_rps else None
    rows = [results(log, offered) for log in logs]
    sample = {
        "round": number,
        "case": case,
        "mode": mode,
        "activated_qps": qps,
        "ok": sum(r["ok"] for r in rows),
        "req_s": sum(r["rate"] for r in rows),
        **{q: max(r[q] for r in rows) for q in ("p50", "p99", "p99.9")},
        **{
            key: round(sum(stat[key] for stat in snapshot), 3)
            for key in ("Pss", "VmPin", "Threads", "cpu_cores")
        },
    }
    if offered is not None:
        sample.update(
            offered=sum(r["offered"] for r in rows),
            unissued=sum(r["unissued"] for r in rows),
            delay_p99_us=max(r["delay_p99_us"] for r in rows),
        )
    return sample


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--cpu-base", type=int, required=True)
    parser.add_argument("--numa-node", type=int, required=True)
    parser.add_argument("--cores-per-process", type=int, default=DEFAULT_CORES)
    parser.add_argument(
        "--conns-per-remote-nic", type=int, default=1, help="target per remote NIC"
    )
    parser.add_argument(
        "--conns-per-peer", type=int, default=1, help="minimum total per peer"
    )
    parser.add_argument(
        "--manager-lanes",
        type=int,
        choices=range(17),
        help="ring pairs per client (0 for auto)",
    )
    parser.add_argument(
        "--manager-workers",
        type=int,
        choices=range(65),
        metavar="0..64",
        help="ruapcd data workers shared by all SDKs (0 for auto)",
    )
    parser.add_argument("--worker-threads", type=int, default=3)
    parser.add_argument(
        "--sdk-workers", type=int, help="override managed SDK worker count"
    )
    parser.add_argument(
        "--daemon-workers", type=int, help="override ruapcd Tokio thread count"
    )
    for name in ("poll", "dispatch"):
        parser.add_argument(
            f"--{name}-spin",
            dest=f"{name}_spin_us",
            type=microseconds,
            default="50us",
            metavar="TIME",
            help="spin window in whole microseconds (default 50us)",
        )
    parser.add_argument("--poll-threads", type=int, default=DEFAULT_POLL_THREADS)
    parser.add_argument(
        "--dispatch-workers", type=int, default=DEFAULT_DISPATCH_WORKERS
    )
    parser.add_argument("--recv-queue-len", type=int, default=DEFAULT_RECV_QUEUE_LEN)
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument(
        "--warmup", type=seconds, default="1s", help="warmup time (default 1s)"
    )
    parser.add_argument(
        "--duration",
        dest="seconds",
        type=seconds,
        default="2s",
        metavar="TIME",
        help="measurement time after warmup, in whole seconds (default 2s)",
    )
    parser.add_argument(
        "--offered-rps", type=int, help="scheduled requests per second per client"
    )
    parser.add_argument("--mode", choices=("direct", "managed", "both"), default="both")
    args = parser.parse_args()
    if any(n is not None and n < 1 for n in (args.sdk_workers, args.daemon_workers)):
        parser.error("SDK and daemon worker counts must be positive")
    if min(args.rounds, args.warmup, args.seconds, args.worker_threads) < 1:
        parser.error(
            "rounds, warmup, measured seconds and worker count must be positive"
        )
    if not 0 <= args.conns_per_remote_nic < 2**32:
        parser.error("connections per remote NIC must fit in a u32")
    if not 1 <= args.conns_per_peer < 2**32:
        parser.error("connections per peer must be a positive u32")
    if min(args.cores_per_process, args.poll_threads, args.dispatch_workers) < 1:
        parser.error(
            "cores per process, poll threads and dispatch workers must be positive"
        )
    if not 2 <= args.recv_queue_len <= 64:
        parser.error("receive queue length must be 2–64 for the demo QP limits")
    if args.offered_rps is not None and not 1 <= args.offered_rps <= 1_000_000_000:
        parser.error("offered requests per second must be 1–1000000000")
    record_environment(args)
    samples = []
    with (args.output / "results.csv").open("w") as f:
        for number in range(1, args.rounds + 1):
            for case in args.case or CASES:
                for managed in (False, True) if number % 2 else (True, False):
                    if args.mode != "both" and managed != (args.mode == "managed"):
                        continue
                    sample = trial(args, number, case, managed)
                    if not samples:
                        writer = csv.DictWriter(f, fieldnames=list(sample))
                        writer.writeheader()
                    samples.append(sample)
                    writer.writerow(sample)
                    f.flush()
    keys = ["p50", "p99", "p99.9", "activated_qps"]
    suffix = ""
    if args.offered_rps:
        keys.extend(["offered", "unissued", "delay_p99_us"])
        suffix = " offered unissued delay_p99_us"
    print(
        "case mode median_req/s min_req/s max_req/s p50_us p99_us p99.9_us connections"
        + suffix
    )
    for case, mode in sorted({(s["case"], s["mode"]) for s in samples}):
        rows = [s for s in samples if (s["case"], s["mode"]) == (case, mode)]
        rates = [r["req_s"] for r in rows]
        print(
            case,
            mode,
            median(rates),
            min(rates),
            max(rates),
            *(median(r[k] for r in rows) for k in keys),
        )


if __name__ == "__main__":
    main()
