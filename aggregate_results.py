import csv
import glob
import os
import statistics
import sys


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "results_phase2"
    files = sorted(glob.glob(os.path.join(root, "*", "run_*", "run_metrics.csv")))
    if not files:
        print("No run_metrics.csv files found.")
        return

    grouped = {}
    all_rows = []
    for path in files:
        with open(path, encoding="utf-8") as f:
            for row in csv.DictReader(f):
                all_rows.append(row)
                grouped.setdefault(row["scenario"], []).append(row)

    with open(os.path.join(root, "all_runs.csv"), "w", newline="", encoding="utf-8") as f:
        fields = list(all_rows[0].keys())
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(all_rows)

    metrics = [
        "total_completion_time_ms",
        "reassigned_task_count",
        "duplicate_results_dropped",
        "worker_idle_time_ms",
    ]
    summary_path = os.path.join(root, "summary_min_median_max.csv")
    with open(summary_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "runs", "metric", "min", "median", "max"])
        for scen, rows in grouped.items():
            for m in metrics:
                vals = [float(r[m]) for r in rows]
                w.writerow([
                    scen, len(vals), m,
                    f"{min(vals):.3f}",
                    f"{statistics.median(vals):.3f}",
                    f"{max(vals):.3f}",
                ])
    print(f"Saved {summary_path} and {os.path.join(root, 'all_runs.csv')}")


if __name__ == "__main__":
    main()