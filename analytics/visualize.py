import os
import matplotlib
matplotlib.use("Agg")  # Headless backend for Ubuntu VM / SSH terminals
import matplotlib.pyplot as plt
import psycopg2
from dotenv import load_dotenv

load_dotenv()

OUTPUT_DIR = os.path.join("analytics", "output")
STORE_COLORS = {
    "steam": "#1b2838",
    "gog": "#86328a",
    "itchio": "#fa5c5c",
}


def get_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "100.72.241.126"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "project_db"),
        user=os.getenv("DB_USER", "admin"),
        password=os.getenv("DB_PASSWORD", "adminpassword"),
    )


def plot_storefront_comparison(cur):
    cur.execute("""
        SELECT
            s.name AS storefront,
            COUNT(*) FILTER (WHERE gl.price_usd = 0) AS free_games,
            COUNT(*) FILTER (WHERE gl.price_usd > 0) AS paid_games,
            COALESCE(ROUND(AVG(NULLIF(gl.price_usd, 0))::numeric, 2), 0) AS avg_paid_price,
            COALESCE(ROUND(AVG(gl.discount_percent)::numeric, 1), 0) AS avg_discount
        FROM sources s
        LEFT JOIN game_listings gl ON s.source_id = gl.source_id
        GROUP BY s.name
        ORDER BY s.name;
    """)
    rows = cur.fetchall()
    if not rows:
        return

    stores = [r[0].upper() for r in rows]
    free_counts = [int(r[1]) for r in rows]
    paid_counts = [int(r[2]) for r in rows]
    avg_prices = [float(r[3]) for r in rows]
    avg_discounts = [float(r[4]) for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
    fig.suptitle("Storefront Business Model Comparison", fontsize=14, fontweight="bold")

    x = range(len(stores))
    ax1.bar(x, free_counts, label="Free Games", color="#4caf50")
    ax1.bar(x, paid_counts, bottom=free_counts, label="Paid Games", color="#2196f3")
    ax1.set_xticks(list(x))
    ax1.set_xticklabels(stores)
    ax1.set_ylabel("Number of Listings")
    ax1.set_title("Free vs. Paid Catalog Split")
    ax1.legend()
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    width = 0.35
    b1 = ax2.bar([i - width / 2 for i in x], avg_prices, width, label="Avg Paid Price ($)", color="#ff9800")
    b2 = ax2.bar([i + width / 2 for i in x], avg_discounts, width, label="Avg Discount (%)", color="#9c27b0")
    ax2.set_xticks(list(x))
    ax2.set_xticklabels(stores)
    ax2.set_title("Average Paid Price ($) vs. Discount (%)")
    ax2.legend()
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    for bar in b1:
        h = bar.get_height()
        ax2.annotate(f"${h:.2f}", (bar.get_x() + bar.get_width() / 2, h),
                     ha="center", va="bottom", fontsize=8)
    for bar in b2:
        h = bar.get_height()
        ax2.annotate(f"{h:.1f}%", (bar.get_x() + bar.get_width() / 2, h),
                     ha="center", va="bottom", fontsize=8)

    plt.tight_layout()
    out_path = os.path.join(OUTPUT_DIR, "storefront_comparison.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[Chart] Saved {out_path}")


def plot_top_discounts(cur):
    cur.execute("""
        SELECT
            g.display_title,
            s.name AS storefront,
            gl.price_usd AS sale_price_usd,
            gl.discount_percent
        FROM game_listings gl
        JOIN games g ON gl.game_id = g.game_id
        JOIN sources s ON gl.source_id = s.source_id
        WHERE gl.price_usd > 0 AND gl.discount_percent > 0
        ORDER BY gl.discount_percent DESC, gl.original_price_usd DESC
        LIMIT 15;
    """)
    rows = cur.fetchall()
    if not rows:
        return

    rows.reverse()
    titles = [f"{r[0][:28]} ({r[1]})" for r in rows]
    prices = [float(r[2]) for r in rows]
    discounts = [int(r[3]) for r in rows]
    colors = [STORE_COLORS.get(r[1], "#607d8b") for r in rows]

    fig, ax = plt.subplots(figsize=(11, 6))
    bars = ax.barh(titles, discounts, color=colors)
    ax.set_xlabel("Discount (%)")
    ax.set_xlim(0, 112)
    ax.set_title("Top 15 Steepest Discounts Across Storefronts", fontsize=13, fontweight="bold")
    ax.grid(axis="x", linestyle="--", alpha=0.4)

    for bar, disc, price in zip(bars, discounts, prices):
        ax.annotate(f"{disc}% (${price:.2f})",
                    (bar.get_width() + 1.2, bar.get_y() + bar.get_height() / 2),
                    va="center", fontsize=8.5)

    plt.tight_layout()
    out_path = os.path.join(OUTPUT_DIR, "top_discounts.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[Chart] Saved {out_path}")


def plot_genre_pricing(cur):
    cur.execute("""
        SELECT
            ge.name AS genre,
            COUNT(DISTINCT gg.game_id) AS game_count,
            ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd
        FROM genres ge
        JOIN game_genres gg ON ge.genre_id = gg.genre_id
        JOIN game_listings gl ON gg.game_id = gl.game_id
        GROUP BY ge.genre_id, ge.name
        ORDER BY game_count DESC, avg_price_usd DESC
        LIMIT 12;
    """)
    rows = cur.fetchall()
    if not rows:
        return

    genres = [r[0] for r in rows]
    counts = [int(r[1]) for r in rows]
    avg_prices = [float(r[2]) for r in rows]

    fig, ax1 = plt.subplots(figsize=(11, 5.5))
    x = range(len(genres))

    ax1.bar(x, counts, color="#3f51b5", alpha=0.85, label="Game Count")
    ax1.set_ylabel("Game Count", color="#3f51b5")
    ax1.set_xticks(list(x))
    ax1.set_xticklabels(genres, rotation=30, ha="right")
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    ax2 = ax1.twinx()
    ax2.plot(list(x), avg_prices, color="#e91e63", marker="o", linewidth=2, label="Avg Price ($)")
    ax2.set_ylabel("Average Sale Price ($)", color="#e91e63")

    plt.title("Top 12 Genres: Catalog Volume vs. Average Price", fontsize=13, fontweight="bold")
    fig.tight_layout()
    out_path = os.path.join(OUTPUT_DIR, "genre_pricing.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[Chart] Saved {out_path}")


def plot_release_year_trend(cur):
    cur.execute("""
        SELECT
            EXTRACT(YEAR FROM g.release_date)::INT AS release_year,
            COUNT(DISTINCT g.game_id) AS games_released,
            ROUND(AVG(gl.price_usd)::numeric, 2) AS avg_price_usd
        FROM games g
        JOIN game_listings gl ON g.game_id = gl.game_id
        WHERE g.release_date IS NOT NULL AND EXTRACT(YEAR FROM g.release_date) >= 2005
        GROUP BY release_year
        ORDER BY release_year ASC;
    """)
    rows = cur.fetchall()
    if not rows:
        return

    years = [str(r[0]) for r in rows]
    counts = [int(r[1]) for r in rows]
    avg_prices = [float(r[2]) for r in rows]

    fig, ax1 = plt.subplots(figsize=(11, 5))
    x = range(len(years))

    ax1.bar(x, counts, color="#009688", alpha=0.8, label="Games Released")
    ax1.set_ylabel("Games Released", color="#009688")
    ax1.set_xticks(list(x))
    ax1.set_xticklabels(years, rotation=45)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    ax2 = ax1.twinx()
    ax2.plot(list(x), avg_prices, color="#ff5722", marker="s", linewidth=2, label="Avg Price ($)")
    ax2.set_ylabel("Average Sale Price ($)", color="#ff5722")

    plt.title("Game Pricing & Release Volume by Release Year", fontsize=13, fontweight="bold")
    fig.tight_layout()
    out_path = os.path.join(OUTPUT_DIR, "release_year_trend.png")
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"[Chart] Saved {out_path}")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            plot_storefront_comparison(cur)
            plot_top_discounts(cur)
            plot_genre_pricing(cur)
            plot_release_year_trend(cur)
        print(f"[Done] All charts saved to {OUTPUT_DIR}/")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
