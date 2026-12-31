#!/usr/bin/env python3
"""Exercise persistent SDKs while abruptly killing a fifth, disposable SDK."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_rdma import cpu_seconds, process, ready, results, usage  # noqa: E402
from bench_units import seconds  # noqa: E402


def snapshot(args, sock):
    return json.loads(
        subprocess.check_output(
            [args.bin_dir / "ruapc", "admin", "stats", "--ruapcd", sock, "--json"],
            timeout=5,
        )
    )


def fds(child):
    return len(list(Path(f"/proc/{child.pid}/fd").iterdir()))


def stop(signum, _frame):
    # Unwind the process stack even when a supervisor signals only the runner.
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)
    raise SystemExit(128 + signum)


def busy_seconds(first, count):
    # Include other workloads on the benchmark CPUs. Compare the delta to
    # the child process CPU time before attributing a stall to the daemon.
    ticks = 0
    with Path("/proc/stat").open() as counters:
        for line in counters:
            cpu, *fields = line.split()
            if not cpu.startswith("cpu") or not cpu[3:].isdigit():
                continue
            if first <= int(cpu[3:]) < first + count:
                # Exclude idle, iowait and guest time already in user/nice.
                ticks += sum(int(fields[i]) for i in (0, 1, 2, 5, 6, 7))
    return ticks / os.sysconf("SC_CLK_TCK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument(
        "--duration",
        dest="seconds",
        type=seconds,
        default="5m",
        metavar="TIME",
        help="run time in whole seconds (default 5m)",
    )
    parser.add_argument(
        "--interval",
        type=seconds,
        default="10s",
        help="time between SIGKILLs (default 10s)",
    )
    parser.add_argument("--cpu-base", type=int, default=0)
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--cores-per-process", type=int, default=4)
    parser.add_argument("--worker-threads", type=int, default=3)
    args = parser.parse_args()
    if args.interval < 2 or args.seconds < args.interval + 4:
        parser.error("allow at least two seconds per wave and four seconds of slack")
    if args.cores_per_process < 1 or args.worker_threads < 1:
        parser.error("core and worker counts must be positive")
    out = args.output
    out.mkdir(parents=True)
    config = {
        "buffer_pool_memory": "1GiB",
        "rdma_manager_lanes": 4,
        "rdma": {
            "path": {"device_filter": [args.device]},
            "peers": {"connections_per_remote_nic": 2},
            "polling": {"poll_threads_per_device": 1, "dispatch_workers": 4},
        },
    }
    (out / "config.json").write_text(json.dumps(config, indent=2))
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        sock = Path(folder) / "manager.sock"

        def start(index, binary, *flags):
            log = out / f"{binary}-{index}.log"
            proc = stack.enter_context(
                process(args, log, index * args.cores_per_process, binary, *flags)
            )
            return proc, log

        server, log = start(
            0,
            "server",
            "127.0.0.1:0",
            f"--rdma-devices={args.device}",
            "--conns-per-remote-nic=2",
            "--pool-mem=1GiB",
            "--poll-threads=1",
            "--dispatch-workers=4",
            f"--worker-threads={args.worker_threads}",
        )
        addr = ready(
            server,
            lambda: re.search(r"Serving .* on (127\.0\.0\.1:\d+)", log.read_text()),
            log,
        )[1]
        daemon, log = start(
            1,
            "ruapcd",
            "--sock",
            sock,
            "--config",
            out / "config.json",
        )
        ready(daemon, sock.is_socket, log)

        def flags(rpc, secs):
            return [
                f"tcp+rdma://{addr}",
                f"--ruapcd={sock}",
                f"--worker-threads={args.worker_threads}",
                "--bench",
                "--use-msgpack",
                f"--rpc={rpc}",
                "--payload-size=16B",
                "--buffer-size=1MiB",
                "--coroutines=16" if rpc == "echo" else "--coroutines=4",
                "--warmup=0s",
                f"--duration={secs}s",
            ]

        workload = ["echo", "read", "write", "write-lent"]
        clients = [
            start(i + 2, "client", *flags(rpc, args.seconds))
            for i, rpc in enumerate(workload)
        ]
        expected = {client.pid for client, _ in clients}
        samples = stack.enter_context((out / "samples.jsonl").open("w"))
        start_time = time.monotonic()

        def sample(expected_pids):
            end = time.monotonic() + 3
            while True:
                status = snapshot(args, sock)
                accounts = {c["pid"]: c for c in status["clients"]}
                if expected_pids == set(accounts):
                    break
                if time.monotonic() >= end:
                    raise RuntimeError(
                        f"expected {expected_pids}, found {set(accounts)}"
                    )
                time.sleep(0.025)
            record = {
                "elapsed": round(time.monotonic() - start_time, 3),
                "fds": fds(daemon),
                "server_cpu_s": cpu_seconds(server),
                "daemon_cpu_s": cpu_seconds(daemon),
                "server_group_busy_s": busy_seconds(
                    args.cpu_base, args.cores_per_process
                ),
                "daemon_group_busy_s": busy_seconds(
                    args.cpu_base + args.cores_per_process, args.cores_per_process
                ),
                **usage(daemon),
                "status": status,
            }
            print(json.dumps(record), file=samples, flush=True)
            return accounts, record["fds"]

        previous, _ = sample(expected)
        if any(c["admitted"] is None for c in previous.values()):
            raise RuntimeError("build ruapcd with the metrics feature for this test")
        steady_fds = []
        skipped = 0
        cutoff = start_time + args.seconds - 3
        for offset in range(args.interval, args.seconds - 3, args.interval):
            due = start_time + offset
            delay = due - time.monotonic()
            if delay <= 0:
                skipped += 1
                continue
            time.sleep(delay)
            if time.monotonic() >= min(cutoff, due + args.interval):
                skipped += 1
                continue
            # Kill only a child created by this invocation, after it has
            # submitted real work. Keep one log file even for long runs.
            cpus = args.cpu_base + 6 * args.cores_per_process
            with (out / "disposable.log").open("w") as log:
                proc = subprocess.Popen(
                    [
                        "numactl",
                        f"-C{cpus}-{cpus + args.cores_per_process - 1}",
                        f"-m{args.numa_node}",
                        args.bin_dir / "client",
                        *flags("write-lent", 30),
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                try:
                    end = time.monotonic() + 2
                    while True:
                        accounts, _ = sample(expected | {proc.pid})
                        active = accounts[proc.pid]
                        if (active["admitted"] or 0) >= 16 and active[
                            "application_bytes"
                        ]:
                            break
                        if time.monotonic() > end:
                            raise RuntimeError(
                                "disposable SDK did not reach steady traffic"
                            )
                        time.sleep(0.025)
                finally:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.returncode != -signal.SIGKILL:
                    raise RuntimeError(
                        f"unexpected disposable SDK exit {proc.returncode}"
                    )
            current, count = sample(expected)
            for pid, old in previous.items():
                if (
                    current[pid]["id"] != old["id"]
                    or current[pid]["admitted"] <= old["admitted"]
                ):
                    raise RuntimeError(f"SDK {pid} restarted or made no progress")
            previous = current
            steady_fds.append(count)
        if not steady_fds:
            raise RuntimeError("all fault injections missed their scheduled windows")
        summary = {
            "waves": len(steady_fds),
            "skipped": skipped,
            "post_kill_fds": [min(steady_fds), max(steady_fds)],
        }
        for rpc, (client, log) in zip(workload, clients):
            remaining = max(0, start_time + args.seconds - time.monotonic())
            if client.wait(timeout=remaining + 15) != 0:
                raise RuntimeError(f"surviving SDK failed, see {log}")
            summary[rpc] = results(log)
        sample(set())
        end = time.monotonic() + 5
        while True:
            idle = snapshot(args, sock)
            if (
                not idle["application_bytes"]
                and not idle["staging_bytes"]
                and not idle["rx_bytes"]
                and not any(d["read_wrs_in_use"] for d in idle["rdma"]["devices"])
            ):
                break
            if time.monotonic() > end:
                raise RuntimeError("arena budgets or READ credits still in use")
            time.sleep(0.05)
        summary.update(idle_fds=fds(daemon), idle=idle)
        (out / "summary.json").write_text(json.dumps(summary, indent=2))
        # Compare like-for-like samples with the same four live SDKs and warm
        # transport pool. Ignore a one-time increase or an isolated spike.
        window = len(steady_fds) // 3
        if window >= 5:
            first = steady_fds[:window]
            middle = steady_fds[window:-window]
            last = steady_fds[-window:]
            if min(middle) > max(first) and min(last) > max(middle):
                raise RuntimeError("daemon FD count increased across all three windows")
        print(json.dumps({k: v for k, v in summary.items() if k != "idle"}))


if __name__ == "__main__":
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, stop)
    main()
