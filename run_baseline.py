import argparse
import csv
import os
import subprocess
import sys
import time
from datetime import datetime


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--port", type=int, default=9000)
    args = p.parse_args()

    log_dir = os.path.join("logs", f"baseline_{datetime.now().strftime('%Y%m%d_%H%M%S')}_seed{args.seed}")
    os.makedirs(log_dir, exist_ok=True)
    py = sys.executable

    srv = subprocess.Popen([py, "server.py", "--port", str(args.port), "--tasks", str(args.tasks),
                            "--workers", str(args.workers), "--seed", str(args.seed), "--log-dir", log_dir])
    time.sleep(0.3)
    workers = [subprocess.Popen([py, "worker.py", "--port", str(args.port),
                                 "--name", f"worker{i}", "--log-dir", log_dir])
               for i in range(1, args.workers + 1)]

    srv.wait()
    for w in workers:
        w.wait()

    with open(os.path.join(log_dir, "server_metrics.csv"), encoding="utf-8") as f:
        print("\n=== Baseline Result ===", list(csv.DictReader(f))[0])


if __name__ == "__main__":
    main()
