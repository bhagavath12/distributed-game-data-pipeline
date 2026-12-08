import argparse
import subprocess
import sys
import time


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
    parser.add_argument("--limit", type=int, default=350, help="Games per store (default: 350)")
    args = parser.parse_args()

    py = sys.executable
    run_step("1. Scrape Storefronts", [py, "scraper.py", "--limit", str(args.limit)])
    run_step("2. Upload Raw Data & Media to HDFS", [py, "storage/hdfs_client.py"])
    run_step("3. Distributed Spark ETL -> PostgreSQL", [py, "etl/spark_etl.py"])
    run_step("4. Generate Analytics Charts", [py, "analytics/visualize.py"])
    print("\n[SUCCESS] End-to-end pipeline finished.")


if __name__ == "__main__":
    main()
