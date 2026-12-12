import os
import sys
from datetime import datetime
import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.cluster_health import check_cluster_nodes, check_spark_workers

load_dotenv()

MASTER_IP = "100.72.241.126"
SPARK_MASTER = os.getenv("SPARK_MASTER", f"spark://{MASTER_IP}:7077")
RAW_TAILSCALE = os.getenv("TAILSCALE_IP", "")
DRIVER_HOST = RAW_TAILSCALE if RAW_TAILSCALE and "x.y.z" not in RAW_TAILSCALE else MASTER_IP

HDFS_INPUT_PATH = f"hdfs://{MASTER_IP}:9000/project/raw/metadata/games_raw.json"
HDFS_MEDIA_DIR = "/project/raw/media"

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


def run_spark_etl():
    check_cluster_nodes("Spark")
    check_spark_workers(MASTER_IP)

    spark = (
        SparkSession.builder.appName("GameStorefrontDistributedETL")
        .master(SPARK_MASTER)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", DRIVER_HOST)
        .config("spark.locality.wait", "0s")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Spark] Connected to {SPARK_MASTER} (driver={DRIVER_HOST})")
    raw_df = spark.read.option("multiline", "true").json(HDFS_INPUT_PATH)

    for col_name in ("rating", "release_date", "image_url", "local_image_path", "game_url"):
        if col_name not in raw_df.columns:
            raw_df = raw_df.withColumn(col_name, F.lit(None).cast("string"))

    cleaned_df = (
        raw_df.repartition(4)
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
    )

    unique_games_df = cleaned_df.groupBy("canonical_title").agg(
        F.first("display_title", ignorenulls=True).alias("display_title")
    )
    unique_count_spark = unique_games_df.count()
    rows = cleaned_df.collect()
    print(f"[Spark] Processed {len(rows)} listings ({unique_count_spark} unique titles) across cluster workers.")
    spark.stop()

    load_into_postgres(rows)


def load_into_postgres(rows):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("SELECT name, source_id FROM sources;")
    source_map = dict(cur.fetchall())

    listings_upserted = 0
    media_upserted = 0

    for row in rows:
        source_id = source_map.get(row["source_site"])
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
    print(f"[Postgres] Loaded {listings_upserted} listings & {media_upserted} media pointers. DB totals: {db_games} unique games / {db_listings} listings.")


if __name__ == "__main__":
    run_spark_etl()
