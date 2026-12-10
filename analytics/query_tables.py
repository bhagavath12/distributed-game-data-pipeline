import argparse
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "project_db"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "adminpassword"),
}

PRESET_QUERIES = {
    "1": (
        "Table Row Counts",
        """
        SELECT 'games' AS table_name, COUNT(*) AS rows FROM games
        UNION ALL SELECT 'game_listings', COUNT(*) FROM game_listings
        UNION ALL SELECT 'genres', COUNT(*) FROM genres
        UNION ALL SELECT 'game_genres', COUNT(*) FROM game_genres
        UNION ALL SELECT 'media_assets', COUNT(*) FROM media_assets
        UNION ALL SELECT 'sources', COUNT(*) FROM sources
        ORDER BY rows DESC;
        """,
    ),
    "2": (
        "Storefront Pricing & Discount Summary",
        """
        SELECT s.name AS storefront,
               COUNT(*) AS listings,
               ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd,
               COUNT(*) FILTER (WHERE gl.price_usd = 0) AS free_games,
               COUNT(*) FILTER (WHERE gl.discount_percent > 0) AS on_sale,
               MAX(gl.discount_percent) AS max_discount_pct
        FROM game_listings gl
        JOIN sources s ON gl.source_id = s.source_id
        GROUP BY s.name
        ORDER BY listings DESC;
        """,
    ),
    "3": (
        "Cross-Store Games (Listed on 2+ Storefronts)",
        """
        SELECT g.display_title AS game,
               COUNT(DISTINCT s.name) AS store_count,
               STRING_AGG(s.name || ' ($' || gl.price_usd || ')', ' | ' ORDER BY gl.price_usd) AS prices
        FROM games g
        JOIN game_listings gl ON g.game_id = gl.game_id
        JOIN sources s ON gl.source_id = s.source_id
        GROUP BY g.game_id, g.display_title
        HAVING COUNT(DISTINCT s.name) > 1
        ORDER BY store_count DESC, g.display_title
        LIMIT 15;
        """,
    ),
    "4": (
        "Top 15 Biggest Discounts Across Stores",
        """
        SELECT g.display_title AS game,
               s.name AS store,
               gl.original_price_usd AS orig_usd,
               gl.price_usd AS sale_usd,
               gl.discount_percent AS discount_pct
        FROM game_listings gl
        JOIN games g ON gl.game_id = g.game_id
        JOIN sources s ON gl.source_id = s.source_id
        WHERE gl.discount_percent > 0
        ORDER BY gl.discount_percent DESC, gl.price_usd ASC
        LIMIT 15;
        """,
    ),
    "5": (
        "Top 15 Genres by Game Count",
        """
        SELECT gr.name AS genre, COUNT(*) AS game_count
        FROM game_genres gg
        JOIN genres gr ON gg.genre_id = gr.genre_id
        GROUP BY gr.name
        ORDER BY game_count DESC
        LIMIT 15;
        """,
    ),
    "6": (
        "Sample HDFS Media Asset Pointers",
        """
        SELECT g.display_title AS game, s.name AS store, ma.hdfs_path
        FROM media_assets ma
        JOIN games g ON ma.game_id = g.game_id
        JOIN sources s ON ma.source_id = s.source_id
        LIMIT 10;
        """,
    ),
}


def print_table(headers, rows):
    if not rows:
        print("(0 rows returned)\n")
        return
    str_rows = [[str(val) if val is not None else "NULL" for val in row] for row in rows]
    widths = [max(len(str(h)), *(len(r[i]) for r in str_rows)) for i, h in enumerate(headers)]
    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    header_line = "| " + " | ".join(str(h).ljust(widths[i]) for i, h in enumerate(headers)) + " |"

    print(sep)
    print(header_line)
    print(sep)
    for r in str_rows:
        print("| " + " | ".join(r[i].ljust(widths[i]) for i in range(len(headers))) + " |")
    print(sep)
    print(f"({len(rows)} row{'s' if len(rows) != 1 else ''})\n")


def run_sql(cur, sql: str, title: str = None):
    if title:
        print(f"\n=== {title} ===")
    cur.execute(sql)
    if cur.description:
        headers = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
        print_table(headers, rows)
    else:
        print(f"[OK] Query executed ({cur.rowcount} rows affected).\n")


def run_summary():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    for key in ("1", "2", "3", "4"):
        title, sql = PRESET_QUERIES[key]
        run_sql(cur, sql, title)
    cur.close()
    conn.close()


def interactive_loop():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()

    print("\n" + "=" * 60)
    print("PostgreSQL Warehouse Explorer (project_db)")
    print("=" * 60)
    for k, (title, _) in PRESET_QUERIES.items():
        print(f"  [{k}] {title}")
    print("  [search <title>] Search games by title (e.g. search witcher)")
    print("  [SQL] Type any SELECT query directly (e.g. SELECT * FROM games LIMIT 5;)")
    print("  [q] Quit")

    while True:
        try:
            cmd = input("\nquery> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if not cmd:
            continue
        if cmd.lower() in ("q", "quit", "exit"):
            break
        if cmd in PRESET_QUERIES:
            title, sql = PRESET_QUERIES[cmd]
            try:
                run_sql(cur, sql, title)
            except Exception as exc:
                print(f"[ERROR] {exc}")
            continue
        if cmd.lower().startswith("search "):
            term = cmd[7:].strip()
            try:
                cur.execute(
                    """
                    SELECT g.display_title AS game, s.name AS store, gl.price_usd, gl.discount_percent, gl.rating
                    FROM games g
                    JOIN game_listings gl ON g.game_id = gl.game_id
                    JOIN sources s ON gl.source_id = s.source_id
                    WHERE g.display_title ILIKE %s
                    ORDER BY g.display_title, gl.price_usd
                    LIMIT 20;
                    """,
                    (f"%{term}%",),
                )
                headers = [d[0] for d in cur.description]
                print_table(headers, cur.fetchall())
            except Exception as exc:
                print(f"[ERROR] {exc}")
            continue

        try:
            run_sql(cur, cmd)
        except Exception as exc:
            print(f"[ERROR] {exc}")

    cur.close()
    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Query PostgreSQL Game Warehouse Tables")
    parser.add_argument("--summary", action="store_true", help="Print preset summary tables and exit")
    args = parser.parse_args()

    if args.summary:
        run_summary()
    else:
        interactive_loop()
