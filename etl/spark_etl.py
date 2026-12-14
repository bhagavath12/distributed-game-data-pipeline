from collections import Counter, defaultdict
from datetime import datetime
import os
import sys
import time
import psycopg2
import requests
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
from storage.cluster_health import CLUSTER_NODES, check_cluster_nodes, check_spark_workers

load_dotenv(os.path.join(PROJECT_ROOT, ".env"))

MASTER_IP = "100.72.241.126"
SPARK_MASTER = os.getenv("SPARK_MASTER", f"spark://{MASTER_IP}:7077")
RAW_TAILSCALE = os.getenv("TAILSCALE_IP", "")
DRIVER_HOST = RAW_TAILSCALE if RAW_TAILSCALE and "x.y.z" not in RAW_TAILSCALE else MASTER_IP

HDFS_INPUT_PATH = f"hdfs://{MASTER_IP}:9000/project/raw/metadata/games_raw.json"
HDFS_MEDIA_DIR = "/project/raw/media"
NUM_CHUNKS = 8

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "project_db"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "adminpassword"),
}


def parse_release_date(date_str):
    if not date_str or not isinstance(date_str, str):
        return None
    cleaned = date_str.strip()
    for fmt in ("%Y-%m-%d", "%Y.%m.%d", "%d %b, %Y", "%b %d, %Y", "%d %B, %Y", "%B %d, %Y"):
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


def get_alive_spark_worker_count() -> int:
    try:
        r = requests.get(f"http://{MASTER_IP}:8080/json/", timeout=3)
        r.raise_for_status()
        workers = r.json().get("workers", [])
        return sum(1 for w in workers if w.get("state") == "ALIVE")
    except Exception:
        return 1


def wait_for_executors(spark: SparkSession, expected_workers: int, timeout_s: int = 10) -> list[str]:
    """Wait briefly so remote worker executors finish starting before chunk dispatch."""
    ui_url = spark.sparkContext.uiWebUrl
    app_id = spark.sparkContext.applicationId
    if not ui_url:
        return []

    deadline = time.time() + timeout_s
    hosts = []
    while time.time() < deadline:
        try:
            r = requests.get(f"{ui_url}/api/v1/applications/{app_id}/executors", timeout=2)
            if r.ok:
                execs = [
                    e for e in r.json()
                    if str(e.get("id")) != "driver" and e.get("isActive", True)
                ]
                hosts = [str(e.get("hostPort", "")).split(":")[0] for e in execs]
                if len(hosts) >= max(1, expected_workers):
                    break
        except Exception:
            pass
        time.sleep(0.5)

    if hosts:
        names = [f"{CLUSTER_NODES.get(h, h)} ({h})" for h in hosts]
        print(f"[Spark] Active worker executors ({len(hosts)}/{expected_workers}): {', '.join(names)}", flush=True)
    return hosts


def parse_spark_ts(ts_str: str):
    if not ts_str:
        return None
    try:
        return datetime.strptime(ts_str.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z")
    except ValueError:
        return None


def print_parallel_chunk_report(spark: SparkSession, chunk_row_counts: Counter, total_rows: int, num_chunks: int):
    """Query Spark Driver REST API (:4040) to print exact per-chunk parallel worker execution."""
    ui_url = spark.sparkContext.uiWebUrl
    app_id = spark.sparkContext.applicationId

    print(f"\n[Spark] Parallel Chunk Execution ({total_rows} rows split across {num_chunks} chunks):", flush=True)
    if not ui_url:
        for cid in range(num_chunks):
            print(f"  [CHUNK {cid + 1}/{num_chunks}] {chunk_row_counts.get(cid, 0)} rows", flush=True)
        return

    try:
        r = requests.get(f"{ui_url}/api/v1/applications/{app_id}/stages", timeout=3)
        r.raise_for_status()
        stages = r.json()

        # First completed stage matching num_chunks is the repartition + transform + collect stage
        candidates = [
            s for s in stages
            if s.get("status") == "COMPLETE" and int(s.get("numTasks", 0)) == num_chunks
        ]
        if not candidates:
            for cid in range(num_chunks):
                print(f"  [CHUNK {cid + 1}/{num_chunks}] {chunk_row_counts.get(cid, 0)} rows", flush=True)
            return

        target_stage = min(candidates, key=lambda s: int(s.get("stageId", 0)))
        stage_id = target_stage["stageId"]
        attempt_id = target_stage.get("attemptId", 0)

        detail = requests.get(
            f"{ui_url}/api/v1/applications/{app_id}/stages/{stage_id}/{attempt_id}",
            timeout=3,
        ).json()
        tasks = list((detail.get("tasks") or {}).values())
        tasks.sort(key=lambda t: int(t.get("index", 0)))

        launch_times = [parse_spark_ts(t.get("launchTime")) for t in tasks]
        valid_launches = [dt for dt in launch_times if dt is not None]
        t0 = min(valid_launches) if valid_launches else None

        worker_chunks = defaultdict(int)
        worker_rows = defaultdict(int)

        for t in tasks:
            idx = int(t.get("index", 0))
            host = t.get("host", "unknown")
            node_name = CLUSTER_NODES.get(host, host)
            status = t.get("status", "UNKNOWN")
            dur_ms = int(t.get("duration", 0))
            rows_in_chunk = chunk_row_counts.get(
                idx,
                int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("recordsRead", 0)),
            )

            dt = parse_spark_ts(t.get("launchTime"))
            if t0 and dt:
                rel_start = (dt - t0).total_seconds()
                rel_end = rel_start + (dur_ms / 1000.0)
                timing = f"t=+{rel_start:.2f}s -> +{rel_end:.2f}s ({dur_ms} ms)"
            else:
                timing = f"{dur_ms} ms"

            worker_chunks[host] += 1
            worker_rows[host] += rows_in_chunk
            print(
                f"  [CHUNK {idx + 1}/{num_chunks}] {node_name:<20} ({host:<14}) | "
                f"{rows_in_chunk:>4} rows | {timing} | {status}",
                flush=True,
            )

        print("\n[Spark] Parallel Distribution Summary:", flush=True)
        for host in sorted(worker_chunks.keys()):
            node_name = CLUSTER_NODES.get(host, host)
            pct = (worker_rows[host] / total_rows * 100.0) if total_rows else 0.0
            print(
                f"  - {node_name:<20} ({host:<14}): {worker_chunks[host]} chunk(s), "
                f"{worker_rows[host]:>4} rows ({pct:5.1f}%)",
                flush=True,
            )
        print(flush=True)
    except Exception as exc:
        print(f"  [INFO] Could not query Spark task telemetry ({exc}); showing chunk row counts:", flush=True)
        for cid in range(num_chunks):
            print(f"  [CHUNK {cid + 1}/{num_chunks}] {chunk_row_counts.get(cid, 0)} rows", flush=True)


def run_spark_etl():
    check_cluster_nodes("Spark")
    check_spark_workers(MASTER_IP)
    expected_workers = get_alive_spark_worker_count()

    spark = (
        SparkSession.builder.appName("GameStorefrontDistributedETL")
        .master(SPARK_MASTER)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", DRIVER_HOST)
        .config("spark.locality.wait", "0s")
        .config("spark.sql.shuffle.partitions", str(NUM_CHUNKS))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Spark] Connected to {SPARK_MASTER} (driver={DRIVER_HOST})", flush=True)
    wait_for_executors(spark, expected_workers)

    raw_df = spark.read.option("multiline", "true").json(HDFS_INPUT_PATH)

    for col_name in ("rating", "release_date", "image_url", "local_image_path", "game_url"):
        if col_name not in raw_df.columns:
            raw_df = raw_df.withColumn(col_name, F.lit(None).cast("string"))

    cleaned_df = (
        raw_df.repartition(NUM_CHUNKS)
        .withColumn("display_title", F.trim(F.coalesce(F.col("title"), F.lit("Unknown"))))
        .withColumn(
            "canonical_title",
            F.trim(
                F.regexp_replace(
                    F.regexp_replace(
                        F.regexp_replace(F.lower(F.col("display_title")), r"[™®©]", ""),
                        r"[^a-z0-9\s]",
                        " ",
                    ),
                    r"\s+",
                    " ",
                )
            ),
        )
        .withColumn("price_usd", F.coalesce(F.col("price_usd").cast("double"), F.lit(0.0)))
        .withColumn("original_price_usd", F.coalesce(F.col("original_price_usd").cast("double"), F.col("price_usd")))
        .withColumn("discount_percent", F.coalesce(F.col("discount_percent").cast("int"), F.lit(0)))
        .withColumn("chunk_id", F.spark_partition_id())
        .cache()
    )

    print(f"[Spark] Dispatching {NUM_CHUNKS} parallel chunks across cluster workers...", flush=True)
    rows = cleaned_df.collect()
    chunk_row_counts = Counter(row["chunk_id"] for row in rows)

    unique_games_df = cleaned_df.groupBy("canonical_title").agg(
        F.first("display_title", ignorenulls=True).alias("display_title")
    )
    unique_count_spark = unique_games_df.count()

    print_parallel_chunk_report(spark, chunk_row_counts, len(rows), NUM_CHUNKS)
    print(f"[Spark] Processed {len(rows)} listings ({unique_count_spark} unique titles) across cluster workers.", flush=True)
    spark.stop()

    load_into_postgres(rows)


def ensure_source_id(cur, source_map: dict, source_name: str, source_cols: set[str]):
    if not source_name:
        return None
    if source_name in source_map:
        return source_map[source_name]

    default_urls = {
        "steam": "https://store.steampowered.com",
        "gog": "https://www.gog.com",
        "epic": "https://store.epicgames.com",
        "epic_games": "https://store.epicgames.com",
        "epic games": "https://store.epicgames.com",
    }
    if "base_url" in source_cols:
        cur.execute(
            "INSERT INTO sources (name, base_url) VALUES (%s, %s) RETURNING source_id;",
            (source_name, default_urls.get(source_name.lower(), "https://storefront.local")),
        )
    else:
        cur.execute(
            "INSERT INTO sources (name) VALUES (%s) RETURNING source_id;",
            (source_name,),
        )
    sid = cur.fetchone()[0]
    source_map[source_name] = sid
    return sid


def load_into_postgres(rows):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'sources';")
    source_cols = {r[0] for r in cur.fetchall()}

    cur.execute("SELECT name, source_id FROM sources;")
    source_map = dict(cur.fetchall())

    listings_upserted = 0
    media_upserted = 0

    for row in rows:
        source_id = ensure_source_id(cur, source_map, row["source_site"], source_cols)
        if not source_id:
            continue

        canonical_title = row["canonical_title"] or "unknown"
        display_title = row["display_title"] or "Unknown"
        release_date = parse_release_date(row["release_date"])

        cur.execute(
            """
            INSERT INTO games (canonical_title, display_title, release_date)
            VALUES (%s, %s, %s)
            ON CONFLICT (canonical_title) DO UPDATE
                SET release_date = COALESCE(games.release_date, EXCLUDED.release_date)
            RETURNING game_id;
            """,
            (canonical_title, display_title, release_date),
        )
        game_id = cur.fetchone()[0]

        cur.execute(
            """
            INSERT INTO game_listings (
                game_id, source_id, source_game_id, price_usd,
                original_price_usd, discount_percent, rating, game_url, scraped_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_id, source_game_id) DO UPDATE SET
                price_usd = EXCLUDED.price_usd,
                original_price_usd = EXCLUDED.original_price_usd,
                discount_percent = EXCLUDED.discount_percent,
                rating = EXCLUDED.rating,
                scraped_at = EXCLUDED.scraped_at;
            """,
            (
                game_id,
                source_id,
                str(row["source_game_id"]),
                float(row["price_usd"]),
                float(row["original_price_usd"]),
                int(row["discount_percent"]),
                row["rating"],
                row["game_url"],
                row["scraped_at"],
            ),
        )
        listings_upserted += 1

        for genre_name in row["genres"] or []:
            g_clean = genre_name.strip()
            if not g_clean:
                continue
            cur.execute(
                "INSERT INTO genres (name) VALUES (%s) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING genre_id;",
                (g_clean,),
            )
            genre_id = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO game_genres (game_id, genre_id) VALUES (%s, %s) ON CONFLICT DO NOTHING;",
                (game_id, genre_id),
            )

        local_img = row["local_image_path"]
        if local_img:
            hdfs_media_path = f"{HDFS_MEDIA_DIR}/{os.path.basename(local_img)}"
            cur.execute(
                "INSERT INTO media_assets (game_id, source_id, image_url, hdfs_path) VALUES (%s, %s, %s, %s) ON CONFLICT (hdfs_path) DO NOTHING;",
                (game_id, source_id, row["image_url"], hdfs_media_path),
            )
            media_upserted += 1

    conn.commit()
    cur.execute("SELECT COUNT(*) FROM games;")
    db_games = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM game_listings;")
    db_listings = cur.fetchone()[0]
    cur.close()
    conn.close()
    print(f"[Postgres] Loaded {listings_upserted} listings & {media_upserted} media pointers. DB totals: {db_games} unique games / {db_listings} listings.", flush=True)


if __name__ == "__main__":
    run_spark_etl()
