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
