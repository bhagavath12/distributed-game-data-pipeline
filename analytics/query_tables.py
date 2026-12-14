import argparse
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.pg_sync import get_preferred_db_config

DB_CONFIG = get_preferred_db_config()

PRESET_QUERIES = {
    "1": (
        "Relational Query 1: Storefront Pricing & Discount Summary (2-Table JOIN)",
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
    "2": (
        "Relational Query 2: Cross-Store Games & Price Comparison (3-Table JOIN)",
        """
        SELECT g.display_title AS game,
               COUNT(DISTINCT s.name) AS store_count,
               ROUND((MAX(gl.price_usd) - MIN(gl.price_usd))::numeric, 2) AS price_diff_usd,
               STRING_AGG(s.name || ' ($' || gl.price_usd || ')', ' | ' ORDER BY gl.price_usd) AS prices
        FROM games g
        JOIN game_listings gl ON g.game_id = gl.game_id
        JOIN sources s ON gl.source_id = s.source_id
        GROUP BY g.game_id, g.display_title
        HAVING COUNT(DISTINCT s.name) > 1
        ORDER BY store_count DESC, price_diff_usd DESC, g.display_title
        LIMIT 15;
        """,
    ),
    "3": (
        "Relational Query 3: Top 5 Biggest Discounts per Storefront (3-Table JOIN)",
        """
        WITH ranked_discounts AS (
            SELECT s.name AS store,
                   g.display_title AS game,
                   gl.original_price_usd AS orig_usd,
                   gl.price_usd AS sale_usd,
                   ROUND(COALESCE(gl.original_price_usd - gl.price_usd, 0)::numeric, 2) AS savings_usd,
                   gl.discount_percent AS discount_pct,
                   ROW_NUMBER() OVER (
                       PARTITION BY s.name
                       ORDER BY gl.discount_percent DESC,
                                COALESCE(gl.original_price_usd - gl.price_usd, 0) DESC,
                                g.display_title ASC
                   ) AS rn
            FROM game_listings gl
            JOIN games g ON gl.game_id = g.game_id
            JOIN sources s ON gl.source_id = s.source_id
            WHERE gl.discount_percent > 0
        )
        SELECT store, game, orig_usd, sale_usd, savings_usd, discount_pct
        FROM ranked_discounts
        WHERE rn <= 5
        ORDER BY store, discount_pct DESC, savings_usd DESC;
        """,
    ),
    "4": (
        "Relational Query 4: Genre Pricing & Discount Analytics (4-Table JOIN)",
        """
        SELECT gr.name AS genre,
               COUNT(DISTINCT g.game_id) AS games_count,
               ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd,
               ROUND(AVG(gl.discount_percent)::numeric, 1) AS avg_discount_pct
        FROM genres gr
        JOIN game_genres gg ON gr.genre_id = gg.genre_id
        JOIN games g ON gg.game_id = g.game_id
        JOIN game_listings gl ON g.game_id = gl.game_id
        GROUP BY gr.name
        HAVING COUNT(DISTINCT g.game_id) >= 3
        ORDER BY games_count DESC, avg_price_usd DESC
        LIMIT 15;
        """,
    ),
    "5": (
        "Relational Query 5: Release Year Catalog Breakdown by Store (3-Table JOIN)",
        """
        SELECT EXTRACT(YEAR FROM g.release_date)::int AS release_year,
               s.name AS storefront,
               COUNT(*) AS titles,
               ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd
        FROM games g
        JOIN game_listings gl ON g.game_id = gl.game_id
        JOIN sources s ON gl.source_id = s.source_id
        WHERE g.release_date IS NOT NULL
        GROUP BY release_year, s.name
        ORDER BY release_year DESC, titles DESC
        LIMIT 15;
        """,
    ),
    "6": (
        "Relational Query 6: Top Genres per Storefront (5-Table JOIN)",
        """
        WITH ranked_genres AS (
            SELECT s.name AS storefront,
                   gr.name AS genre,
                   COUNT(DISTINCT g.game_id) AS game_count,
                   ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd,
                   ROW_NUMBER() OVER (
                       PARTITION BY s.name
                       ORDER BY COUNT(DISTINCT g.game_id) DESC, gr.name ASC
                   ) AS rn
            FROM sources s
            JOIN game_listings gl ON s.source_id = gl.source_id
            JOIN games g ON gl.game_id = g.game_id
            JOIN game_genres gg ON g.game_id = gg.game_id
            JOIN genres gr ON gg.genre_id = gr.genre_id
            GROUP BY s.name, gr.name
        )
        SELECT storefront, genre, game_count, avg_price_usd
        FROM ranked_genres
        WHERE rn <= 5
        ORDER BY storefront, game_count DESC;
        """,
    ),
    "7": (
        "Relational Query 7: Storefront Price-Tier Market Segmentation (3-Table JOIN)",
        """
        WITH tiered AS (
            SELECT s.name AS storefront,
                   g.game_id,
                   gl.price_usd,
                   gl.discount_percent,
                   CASE
                       WHEN gl.price_usd = 0 THEN 'Free ($0)'
                       WHEN gl.price_usd < 10 THEN 'Budget ($0.01-$9.99)'
                       WHEN gl.price_usd < 30 THEN 'Mid-Tier ($10-$29.99)'
                       ELSE 'Premium ($30+)'
                   END AS price_tier,
                   CASE
                       WHEN gl.price_usd = 0 THEN 1
                       WHEN gl.price_usd < 10 THEN 2
                       WHEN gl.price_usd < 30 THEN 3
                       ELSE 4
                   END AS tier_order
            FROM game_listings gl
            JOIN games g ON gl.game_id = g.game_id
            JOIN sources s ON gl.source_id = s.source_id
            WHERE gl.price_usd IS NOT NULL
        )
        SELECT storefront,
               price_tier,
               COUNT(*) AS listings,
               ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY storefront), 1) AS store_share_pct,
               ROUND(AVG(price_usd)::numeric, 2) AS avg_price_usd,
               ROUND(AVG(discount_percent)::numeric, 1) AS avg_discount_pct
        FROM tiered
        GROUP BY storefront, price_tier, tier_order
        ORDER BY storefront, tier_order;
        """,
    ),
    "8": (
        "Audit: Warehouse Table Row Counts",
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
    "9": (
        "Audit: Games with Verified HDFS Media Pointers (4-Table JOIN)",
        """
        SELECT g.display_title AS game,
               s.name AS store,
               gl.price_usd,
               ma.hdfs_path
        FROM media_assets ma
        JOIN games g ON ma.game_id = g.game_id
        JOIN sources s ON ma.source_id = s.source_id
        JOIN game_listings gl ON g.game_id = gl.game_id AND s.source_id = gl.source_id
        ORDER BY g.display_title
        LIMIT 12;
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
    for key in ("1", "2", "3", "4", "5", "6", "7"):
        title, sql = PRESET_QUERIES[key]
        run_sql(cur, sql, title)
    cur.close()
    conn.close()


def interactive_loop():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()

    print("\n" + "=" * 68)
    print("PostgreSQL Warehouse Explorer (project_db)")
    print("=" * 68)
    for k, (title, _) in PRESET_QUERIES.items():
        print(f"  [{k}] {title}")
    print("  [all] Run all 7 relational queries")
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
        if cmd.lower() == "all":
            for key in ("1", "2", "3", "4", "5", "6", "7"):
                title, sql = PRESET_QUERIES[key]
                run_sql(cur, sql, title)
            continue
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
    parser.add_argument("--summary", action="store_true", help="Print all 7 relational queries and exit")
    args = parser.parse_args()

    if args.summary:
        run_summary()
    else:
        interactive_loop()
