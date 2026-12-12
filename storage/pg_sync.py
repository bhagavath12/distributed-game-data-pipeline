import os
import socket
import sys
import time
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.cluster_health import CLUSTER_NODES, MASTER_IP

load_dotenv()

DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "project_db")
DB_USER = os.getenv("DB_USER", "admin")
DB_PASSWORD = os.getenv("DB_PASSWORD", "adminpassword")
SCHEMA_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "schema.sql")

SYNC_TABLES = [
    ("sources", ["source_id", "name", "base_url"], "sources_source_id_seq", "source_id"),
    ("games", ["game_id", "canonical_title", "display_title", "release_date", "created_at"], "games_game_id_seq", "game_id"),
    ("genres", ["genre_id", "name"], "genres_genre_id_seq", "genre_id"),
    (
        "game_listings",
        ["listing_id", "game_id", "source_id", "source_game_id", "price_usd", "original_price_usd", "discount_percent", "rating", "game_url", "scraped_at"],
        "game_listings_listing_id_seq",
        "listing_id",
    ),
    ("game_genres", ["game_id", "genre_id"], None, None),
    ("media_assets", ["media_id", "game_id", "source_id", "image_url", "hdfs_path"], "media_assets_media_id_seq", "media_id"),
]


def _port_open(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def get_preferred_db_config() -> dict:
    """Prefer local PostgreSQL (127.0.0.1) if populated; otherwise fall back to Master."""
    base = {
        "port": DB_PORT,
        "dbname": DB_NAME,
        "user": DB_USER,
        "password": DB_PASSWORD,
    }
    if _port_open("127.0.0.1", DB_PORT, timeout=0.8):
        try:
            conn = psycopg2.connect(host="127.0.0.1", connect_timeout=2, **base)
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('public.games');")
                if cur.fetchone()[0]:
                    cur.execute("SELECT 1 FROM games LIMIT 1;")
                    if cur.fetchone():
                        conn.close()
                        return {"host": "127.0.0.1", **base}
            conn.close()
        except Exception:
            pass
    return {"host": os.getenv("DB_HOST", MASTER_IP), **base}


def sync_postgres_to_workers():
    """Replicate the cleaned 6-table PostgreSQL warehouse from Master to all online worker laptops."""
    worker_nodes = {ip: name for ip, name in CLUSTER_NODES.items() if ip != MASTER_IP}
    master_host = os.getenv("DB_HOST", MASTER_IP)

    print("\n[PG-Sync] Reading cleaned warehouse snapshot from Master...")
    try:
        src_conn = psycopg2.connect(
            host=master_host, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, connect_timeout=5
        )
    except Exception as exc:
        print(f"[PG-Sync] Could not connect to Master PostgreSQL ({master_host}:{DB_PORT}): {exc}")
        return

    snapshot = {}
    with src_conn.cursor() as cur:
        for table, cols, _, _ in SYNC_TABLES:
            cur.execute(f"SELECT {', '.join(cols)} FROM {table};")
            snapshot[table] = cur.fetchall()
    src_conn.close()

    with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
        schema_sql = f.read()

    for ip, name in worker_nodes.items():
        if not _port_open(ip, DB_PORT, timeout=1.5):
            print(f"  [OFFLINE] {name} ({ip}:{DB_PORT}) unreachable - skipped (will sync on next run)")
            continue

        start = time.time()
        try:
            dst_conn = psycopg2.connect(
                host=ip, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, connect_timeout=5
            )
            with dst_conn:
                with dst_conn.cursor() as cur:
                    cur.execute(schema_sql)
                    cur.execute(
                        "TRUNCATE media_assets, game_genres, genres, game_listings, games, sources RESTART IDENTITY CASCADE;"
                    )
                    for table, cols, seq_name, pk_col in SYNC_TABLES:
                        rows = snapshot[table]
                        if rows:
                            insert_sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s"
                            execute_values(cur, insert_sql, rows, page_size=500)
                        if seq_name and pk_col:
                            cur.execute(
                                f"SELECT setval('{seq_name}', COALESCE((SELECT MAX({pk_col}) FROM {table}), 1), (SELECT COUNT(*) > 0 FROM {table}));"
                            )
            dst_conn.close()
            print(f"  [SYNCED]  {name} ({ip}) - replicated {len(snapshot['games'])} games & {len(snapshot['game_listings'])} listings ({time.time() - start:.1f}s)")
        except Exception as exc:
            print(f"  [WARNING] {name} ({ip}) sync failed: {exc}")


if __name__ == "__main__":
    sync_postgres_to_workers()
