-- ============================================================================
-- PC & Indie Games Data Engineering Pipeline - Analytical Queries
-- ============================================================================

-- 1. Storefront Overview: Listing Volume, Free-to-Play Share & Pricing
SELECT
    s.name AS storefront,
    COUNT(gl.listing_id) AS total_listings,
    COUNT(*) FILTER (WHERE gl.price_usd = 0) AS free_games,
    COUNT(*) FILTER (WHERE gl.price_usd > 0) AS paid_games,
    ROUND(AVG(NULLIF(gl.price_usd, 0)), 2) AS avg_paid_price_usd,
    ROUND(AVG(gl.discount_percent), 1) AS avg_discount_pct
FROM sources s
LEFT JOIN game_listings gl ON s.source_id = gl.source_id
GROUP BY s.name
ORDER BY total_listings DESC;

-- 2. Cross-Store Deduplication & Price Comparison (Games on 2+ Stores)
SELECT
    g.display_title,
    COUNT(DISTINCT s.name) AS store_count,
    MIN(gl.price_usd) AS lowest_price_usd,
    MAX(gl.price_usd) AS highest_price_usd,
    (MAX(gl.price_usd) - MIN(gl.price_usd)) AS price_spread_usd,
    STRING_AGG(s.name || ': $' || gl.price_usd::TEXT, ' | ' ORDER BY gl.price_usd ASC) AS store_prices
FROM games g
JOIN game_listings gl ON g.game_id = gl.game_id
JOIN sources s ON gl.source_id = s.source_id
GROUP BY g.game_id, g.display_title
HAVING COUNT(DISTINCT s.name) > 1
ORDER BY price_spread_usd DESC, g.display_title ASC;

-- 3. Top 15 Steepest Discounts on Paid Games
SELECT
    g.display_title,
    s.name AS storefront,
    gl.original_price_usd,
    gl.price_usd AS sale_price_usd,
    gl.discount_percent,
    gl.rating
FROM game_listings gl
JOIN games g ON gl.game_id = g.game_id
JOIN sources s ON gl.source_id = s.source_id
WHERE gl.price_usd > 0 AND gl.discount_percent > 0
ORDER BY gl.discount_percent DESC, gl.original_price_usd DESC
LIMIT 15;

-- 4. Genre Distribution & Average Pricing
SELECT
    ge.name AS genre,
    COUNT(DISTINCT gg.game_id) AS game_count,
    ROUND(AVG(gl.price_usd), 2) AS avg_price_usd,
    ROUND(AVG(gl.discount_percent), 1) AS avg_discount_pct
FROM genres ge
JOIN game_genres gg ON ge.genre_id = gg.genre_id
JOIN game_listings gl ON gg.game_id = gl.game_id
GROUP BY ge.genre_id, ge.name
ORDER BY game_count DESC
LIMIT 20;

-- 5. Release Year Trends (Games with Parsed Release Dates)
SELECT
    EXTRACT(YEAR FROM g.release_date)::INT AS release_year,
    COUNT(DISTINCT g.game_id) AS games_released,
    ROUND(AVG(gl.price_usd), 2) AS avg_price_usd
FROM games g
JOIN game_listings gl ON g.game_id = gl.game_id
WHERE g.release_date IS NOT NULL
GROUP BY release_year
ORDER BY release_year DESC
LIMIT 15;

-- 6. HDFS Data Lake Integrity: Media Asset Coverage per Storefront
SELECT
    s.name AS storefront,
    COUNT(DISTINCT gl.listing_id) AS total_listings,
    COUNT(DISTINCT ma.hdfs_path) AS linked_hdfs_images,
    ROUND(
        100.0 * COUNT(DISTINCT ma.hdfs_path) / NULLIF(COUNT(DISTINCT gl.listing_id), 0),
        1
    ) AS media_coverage_pct
FROM sources s
LEFT JOIN game_listings gl ON s.source_id = gl.source_id
LEFT JOIN media_assets ma ON gl.game_id = ma.game_id AND gl.source_id = ma.source_id
GROUP BY s.name
ORDER BY storefront;
