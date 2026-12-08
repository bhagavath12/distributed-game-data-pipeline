import json
import os
import re
import sys
from datetime import datetime
import psycopg2
from dotenv import load_dotenv

load_dotenv()

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.hdfs_client import get_hdfs_client

HDFS_JSON_PATH = "/project/raw/metadata/games_raw.json"
HDFS_MEDIA_DIR = "/project/raw/media"

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "project_db"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "adminpassword"),
}


def normalize_title(title: str) -> str:
    if not title:
        return "unknown"
    text = re.sub(r"[™®©]", "", title.lower())
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    return re.sub(r"\s+", " ", text).strip()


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


def read_raw_from_hdfs():
    client = get_hdfs_client()
    with client.read(HDFS_JSON_PATH, encoding="utf-8") as reader:
        data = json.load(reader)
    print(f"[ETL] Loaded {len(data)} raw records from HDFS ({HDFS_JSON_PATH})")
    return data


def load_into_postgres(records):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("SELECT name, source_id FROM sources;")
    source_map = dict(cur.fetchall())

    listings_upserted = 0
    media_upserted = 0

    for rec in records:
        source_id = source_map.get(rec.get("source_site"))
        if not source_id:
            continue

        display_title = (rec.get("title") or "Unknown").strip()
        canonical_title = normalize_title(display_title)
        release_date = parse_release_date(rec.get("release_date"))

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
                game_id, source_id, source_game_id,
                price_usd, original_price_usd, discount_percent,
                rating, game_url, scraped_at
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
                str(rec.get("source_game_id")),
                float(rec.get("price_usd") or 0.0),
                float(rec.get("original_price_usd") or 0.0),
                int(rec.get("discount_percent") or 0),
                rec.get("rating"),
                rec.get("game_url"),
                rec.get("scraped_at"),
            ),
        )
        listings_upserted += 1

        for genre_name in rec.get("genres") or []:
            g_clean = genre_name.strip()
            if not g_clean:
                continue
            cur.execute(
                """
                INSERT INTO genres (name) VALUES (%s)
                ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                RETURNING genre_id;
                """,
                (g_clean,),
            )
            genre_id = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO game_genres (game_id, genre_id)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING;
                """,
                (game_id, genre_id),
            )

        local_img = rec.get("local_image_path")
        if local_img:
            hdfs_media_path = f"{HDFS_MEDIA_DIR}/{os.path.basename(local_img)}"
            cur.execute(
                """
                INSERT INTO media_assets (game_id, source_id, image_url, hdfs_path)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (hdfs_path) DO NOTHING;
                """,
                (game_id, source_id, rec.get("image_url"), hdfs_media_path),
            )
            media_upserted += 1

    conn.commit()

    cur.execute("SELECT COUNT(*) FROM games;")
    unique_games = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM game_listings;")
    total_listings = cur.fetchone()[0]

    cur.close()
    conn.close()
    print(
        f"[ETL] Done! Processed {listings_upserted} listings & {media_upserted} media pointers. "
        f"DB totals: {unique_games} unique games across {total_listings} store listings."
    )


if __name__ == "__main__":
    raw_records = read_raw_from_hdfs()
    load_into_postgres(raw_records)
