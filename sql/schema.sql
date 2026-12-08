CREATE TABLE IF NOT EXISTS sources (
    source_id SERIAL PRIMARY KEY,
    name VARCHAR(50) UNIQUE NOT NULL,
    base_url TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS games (
    game_id SERIAL PRIMARY KEY,
    canonical_title TEXT UNIQUE NOT NULL,
    display_title TEXT NOT NULL,
    release_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS game_listings (
    listing_id SERIAL PRIMARY KEY,
    game_id INT REFERENCES games(game_id) ON DELETE CASCADE,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    source_game_id VARCHAR(100) NOT NULL,
    price_usd NUMERIC(10, 2) DEFAULT 0.00,
    original_price_usd NUMERIC(10, 2) DEFAULT 0.00,
    discount_percent INT DEFAULT 0,
    rating TEXT,
    game_url TEXT,
    scraped_at TIMESTAMP,
    UNIQUE (source_id, source_game_id)
);

CREATE TABLE IF NOT EXISTS genres (
    genre_id SERIAL PRIMARY KEY,
    name VARCHAR(100) UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS game_genres (
    game_id INT REFERENCES games(game_id) ON DELETE CASCADE,
    genre_id INT REFERENCES genres(genre_id) ON DELETE CASCADE,
    PRIMARY KEY (game_id, genre_id)
);

CREATE TABLE IF NOT EXISTS media_assets (
    media_id SERIAL PRIMARY KEY,
    game_id INT REFERENCES games(game_id) ON DELETE CASCADE,
    source_id INT REFERENCES sources(source_id) ON DELETE CASCADE,
    image_url TEXT,
    hdfs_path TEXT UNIQUE NOT NULL
);

INSERT INTO sources (name, base_url) VALUES
    ('steam', 'https://store.steampowered.com'),
    ('gog', 'https://www.gog.com'),
    ('itchio', 'https://itch.io')
ON CONFLICT (name) DO NOTHING;
