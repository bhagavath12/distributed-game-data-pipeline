import argparse
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from storage.cluster_health import check_cluster_nodes


def run_step(label: str, cmd: list[str]):
    print(f"\n{'=' * 40}\n[STEP] {label}\n{'=' * 40}")
    start = time.time()
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"[ERROR] {label} failed (exit code {result.returncode})")
        sys.exit(result.returncode)
    print(f"[OK] {label} finished in {time.time() - start:.1f}s")


def main():
    parser = argparse.ArgumentParser(description="Run Game Data Engineering Pipeline")
    parser.add_argument("--limit", type=int, default=500, help="Games per store (default: 500)")
    parser.add_argument("--skip-scrape", action="store_true", help="Skip Step 1 and reuse local raw files")
    parser.add_argument("--interactive", action="store_true", help="Launch interactive SQL explorer after pipeline finishes")
    args = parser.parse_args()

    check_cluster_nodes("Pipeline Pre-Flight")

    py = sys.executable
    if not args.skip_scrape:
        run_step("1. Scrape Storefronts", [py, "scraper.py", "--limit", str(args.limit)])
    run_step("2. Upload Raw Data & Media to HDFS", [py, "storage/hdfs_client.py"])
    run_step("3. Distributed Spark ETL -> PostgreSQL", [py, "etl/spark_etl.py"])
    run_step("4. Replicate Cleaned Warehouse to All Laptops", [py, "storage/pg_sync.py"])
    run_step("5. Generate Analytics Charts", [py, "analytics/visualize.py"])
    run_step("6. Query Warehouse Summary Tables", [py, "analytics/query_tables.py", "--summary"])

    print("\n[SUCCESS] End-to-end pipeline finished.")
    if args.interactive:
        subprocess.run([py, "analytics/query_tables.py"])


if __name__ == "__main__":
    main()
