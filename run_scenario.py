import argparse
import csv
import glob
import os
import subprocess
import sys
import time
from datetime import datetime


def main():
    p = argparse.ArgumentParser(description="Run one RJDAP Phase 2 test scenario")
    p.add_argument("--scenario", choices=["baseline", "worker_crash", "severe_loss", "delayed_acks"], required=True)
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--frag-every", type=int, default=100)
    p.add_argument("--out-dir", default="")
    args = p.parse_args()

    if args.out_dir:
        log_dir = args.out_dir
    else:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_dir = os.path.join("logs", f"{args.scenario}_{stamp}_seed{args.seed}")
    os.makedirs(log_dir, exist_ok=True)

    py = sys.executable
    srv_proc = subprocess.Popen([
        py, "server.py",
        "--host", "127.0.0.1", "--port", str(args.port),
        "--tasks", str(args.tasks), "--min-workers", str(args.workers),
        "--seed", str(args.seed), "--frag-every", str(args.frag_every),
        "--log-dir", log_dir,
    ])
    time.sleep(0.3)

    worker_procs = []
    for i in range(1, args.workers + 1):
        worker_procs.append(subprocess.Popen([
            py, "worker.py",
            "--host", "127.0.0.1", "--port", str(args.port),
            "--name", f"worker{i}", "--seed", str(args.seed + i),
            "--log-dir", log_dir,
        ]))

    if args.scenario == "worker_crash":
        time.sleep(0.25)
        if worker_procs[0].poll() is None:
            worker_procs[0].kill()
            print(f"[Runner] Hard-killed worker1 (PID={worker_procs[0].pid}) during execution")

    srv_rc = srv_proc.wait()
    for wp in worker_procs:
        try:
            wp.wait(timeout=10)
        except subprocess.TimeoutExpired:
            wp.terminate()

    with open(os.path.join(log_dir, "server_metrics.csv"), encoding="utf-8") as f:
        sm = list(csv.DictReader(f))[0]

    idle_vals = []
    for wf in sorted(glob.glob(os.path.join(log_dir, "worker_*_metrics.csv"))):
        with open(wf, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
            if rows:
                idle_vals.append(float(rows[0]["worker_idle_time_ms"]))
    mean_idle_ms = sum(idle_vals) / len(idle_vals) if idle_vals else 0.0

    run_csv = os.path.join(log_dir, "run_metrics.csv")
    with open(run_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "scenario", "seed", "completed_tasks", "num_tasks",
            "total_completion_time_ms", "reassigned_task_count",
            "duplicate_results_dropped", "worker_idle_time_ms",
        ])
        w.writerow([
            args.scenario, args.seed, sm["completed_tasks"], sm["num_tasks"],
            sm["total_completion_time_ms"], sm["reassigned_task_count"],
            sm["duplicate_results_dropped"], f"{mean_idle_ms:.3f}",
        ])

    print(
        f"[{args.scenario}] seed={args.seed} rc={srv_rc} "
        f"tasks={sm['completed_tasks']}/{sm['num_tasks']} "
        f"time={sm['total_completion_time_ms']}ms "
        f"reassigned={sm['reassigned_task_count']} "
        f"dup_dropped={sm['duplicate_results_dropped']} "
        f"mean_idle={mean_idle_ms:.2f}ms"
    )


if __name__ == "__main__":
    main()
