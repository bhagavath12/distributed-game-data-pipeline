import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
import requests
from bs4 import BeautifulSoup

RAW_DIR = "data/raw"
MEDIA_DIR = "data/media"
OUTPUT_JSON = os.path.join(RAW_DIR, "games_raw.json")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}


def download_image(url: str, dest_path: str, timeout: int = 20, retries: int = 2):
    """Download cover image quietly, skipping permanent 404 assets without retry spam."""
    if not url:
        return None
    if url.startswith("//"):
        url = "https:" + url

    for attempt in range(retries + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=timeout, stream=True)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            with open(dest_path, "wb") as f:
                for chunk in resp.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
            return dest_path
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                return None
            if attempt < retries:
                time.sleep(1.0)
        except requests.RequestException:
            if attempt < retries:
                time.sleep(1.0)
    return None


def scrape_steam(limit: int = 350):
    print(f"[Steam] Scraping up to {limit} games...")
    records = []
    skipped_imgs = 0
    start = 0
    page_size = 50
    scraped_at = datetime.now(timezone.utc).isoformat()

    while len(records) < limit:
        url = (
            f"https://store.steampowered.com/search/results/"
            f"?query&start={start}&count={page_size}&category1=998&infinite=1"
        )
        try:
            resp = requests.get(url, headers=HEADERS, timeout=20)
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            print(f"[Steam] Request error at offset {start}: {exc}")
            break

        html = payload.get("results_html", "")
        if not html.strip():
            break

        soup = BeautifulSoup(html, "html.parser")
        rows = soup.select("a.search_result_row")
        if not rows:
            break

        for row in rows:
            if len(records) >= limit:
                break
            app_id = row.get("data-ds-appid")
            if not app_id or "," in app_id:
                continue

            title_el = row.select_one("span.title")
            title = title_el.get_text(strip=True) if title_el else f"Steam App {app_id}"

            rel_el = row.select_one("div.search_released")
            release_date = rel_el.get_text(strip=True) if rel_el else None

            price_block = row.select_one("div.search_price_discount_combined")
            final_cents = price_block.get("data-price-final") if price_block else None
            price_usd = round(int(final_cents) / 100.0, 2) if final_cents and final_cents.isdigit() else 0.0

            disc_el = row.select_one("div.discount_pct")
            discount_percent = 0
            if disc_el:
                digits = re.sub(r"[^0-9]", "", disc_el.get_text())
                discount_percent = int(digits) if digits else 0

            if 0 < discount_percent < 100 and price_usd > 0:
                original_price_usd = round(price_usd / (1 - discount_percent / 100.0), 2)
            else:
                original_price_usd = price_usd

            rev_el = row.select_one("span.search_review_summary")
            rating = None
            if rev_el and rev_el.get("data-tooltip-html"):
                rating = rev_el["data-tooltip-html"].split("<br>")[0].strip()

            img_url = f"https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/{app_id}/header.jpg"
            img_path = os.path.join(MEDIA_DIR, f"steam_{app_id}.jpg")
            saved_img = download_image(img_url, img_path)

            if not saved_img:
                capsule_el = row.select_one("div.search_capsule img")
                fallback_url = capsule_el.get("src") if capsule_el else None
                if fallback_url:
                    saved_img = download_image(fallback_url, img_path)
                    if saved_img:
                        img_url = fallback_url

            if not saved_img:
                skipped_imgs += 1

            game_url = row.get("href", f"https://store.steampowered.com/app/{app_id}/").split("?")[0]

            records.append(
                {
                    "source_site": "steam",
                    "source_game_id": str(app_id),
                    "title": title,
                    "release_date": release_date,
                    "price_usd": price_usd,
                    "original_price_usd": original_price_usd,
                    "discount_percent": discount_percent,
                    "rating": rating,
                    "genres": ["PC Game"],
                    "image_url": img_url,
                    "local_image_path": saved_img,
                    "game_url": game_url,
                    "scraped_at": scraped_at,
                }
            )

        start += page_size
        time.sleep(0.8)

    print(f"[Steam] Collected {len(records)} records ({len(records) - skipped_imgs} images saved, {skipped_imgs} unavailable skipped).")
    return records


def scrape_gog(limit: int = 350):
    print(f"[GOG] Scraping up to {limit} games...")
    records = []
    skipped_imgs = 0
    page = 1
    scraped_at = datetime.now(timezone.utc).isoformat()

    while len(records) < limit:
        url = f"https://catalog.gog.com/v1/catalog?limit=48&page={page}&productType=in:game&order=desc:trending"
        try:
            resp = requests.get(url, headers=HEADERS, timeout=20)
            resp.raise_for_status()
            data = resp.json()
        except Exception as exc:
            print(f"[GOG] Request error on page {page}: {exc}")
            break

        products = data.get("products", [])
        if not products:
            break

        for prod in products:
            if len(records) >= limit:
                break
            gog_id = str(prod.get("id"))
            title = prod.get("title", f"GOG Game {gog_id}")
            release_date = prod.get("releaseDate")

            price_info = prod.get("price") or {}
            final_money = price_info.get("finalMoney") or {}
            base_money = price_info.get("baseMoney") or {}
            price_usd = float(final_money.get("amount") or 0.0)
            original_price_usd = float(base_money.get("amount") or price_usd)

            disc_raw = str(price_info.get("discount") or "0")
            digits = re.sub(r"[^0-9]", "", disc_raw)
            discount_percent = int(digits) if digits else 0

            rating_val = prod.get("reviewsRating")
            rating = f"{rating_val}/50" if rating_val else None

            genres = [g.get("name") for g in (prod.get("genres") or []) if g.get("name")]

            img_url = prod.get("coverHorizontal") or prod.get("coverVertical")
            if img_url and img_url.startswith("//"):
                img_url = "https:" + img_url
            img_path = os.path.join(MEDIA_DIR, f"gog_{gog_id}.jpg")
            saved_img = download_image(img_url, img_path)
            if not saved_img:
                skipped_imgs += 1

            store_link = prod.get("storeLink", "")
            game_url = f"https://www.gog.com{store_link}" if store_link.startswith("/") else store_link

            records.append(
                {
                    "source_site": "gog",
                    "source_game_id": gog_id,
                    "title": title,
                    "release_date": release_date,
                    "price_usd": price_usd,
                    "original_price_usd": original_price_usd,
                    "discount_percent": discount_percent,
                    "rating": rating,
                    "genres": genres,
                    "image_url": img_url,
                    "local_image_path": saved_img,
                    "game_url": game_url,
                    "scraped_at": scraped_at,
                }
            )

        page += 1
        time.sleep(0.8)

    print(f"[GOG] Collected {len(records)} records ({len(records) - skipped_imgs} images saved, {skipped_imgs} unavailable skipped).")
    return records


def scrape_itchio(limit: int = 350):
    print(f"[itch.io] Scraping up to {limit} games...")
    records = []
    skipped_imgs = 0
    page = 1
    scraped_at = datetime.now(timezone.utc).isoformat()

    while len(records) < limit:
        url = f"https://itch.io/games?page={page}&format=json"
        try:
            resp = requests.get(url, headers=HEADERS, timeout=20)
            resp.raise_for_status()
            data = resp.json()
        except Exception as exc:
            print(f"[itch.io] Request error on page {page}: {exc}")
            break

        html = data.get("content", "")
        if not html.strip():
            break

        soup = BeautifulSoup(html, "html.parser")
        cells = soup.select("div.game_cell")
        if not cells:
            break

        for cell in cells:
            if len(records) >= limit:
                break
            game_id = cell.get("data-game_id")
            if not game_id:
                continue

            title_el = cell.select_one("a.title.game_link")
            title = title_el.get_text(strip=True) if title_el else f"itch.io Game {game_id}"
            game_url = title_el.get("href", "") if title_el else ""

            price_el = cell.select_one("div.price_value")
            price_usd = 0.0
            if price_el:
                p_text = price_el.get_text(strip=True)
                match = re.search(r"([0-9]+(?:\.[0-9]+)?)", p_text)
                if match:
                    price_usd = float(match.group(1))

            sale_el = cell.select_one("div.sale_tag")
            discount_percent = 0
            if sale_el:
                digits = re.sub(r"[^0-9]", "", sale_el.get_text())
                discount_percent = int(digits) if digits else 0

            if 0 < discount_percent < 100 and price_usd > 0:
                original_price_usd = round(price_usd / (1 - discount_percent / 100.0), 2)
            else:
                original_price_usd = price_usd

            genre_el = cell.select_one("div.game_genre")
            genres = [genre_el.get_text(strip=True)] if genre_el and genre_el.get_text(strip=True) else []

            img_el = cell.select_one("img")
            img_url = None
            if img_el:
                img_url = img_el.get("data-lazy_src") or img_el.get("src")

            img_path = os.path.join(MEDIA_DIR, f"itchio_{game_id}.jpg")
            saved_img = download_image(img_url, img_path)
            if not saved_img:
                skipped_imgs += 1

            records.append(
                {
                    "source_site": "itchio",
                    "source_game_id": str(game_id),
                    "title": title,
                    "release_date": None,
                    "price_usd": price_usd,
                    "original_price_usd": original_price_usd,
                    "discount_percent": discount_percent,
                    "rating": None,
                    "genres": genres,
                    "image_url": img_url,
                    "local_image_path": saved_img,
                    "game_url": game_url,
                    "scraped_at": scraped_at,
                }
            )

        page += 1
        time.sleep(0.8)

    print(f"[itch.io] Collected {len(records)} records ({len(records) - skipped_imgs} images saved, {skipped_imgs} unavailable skipped).")
    return records


def main():
    parser = argparse.ArgumentParser(description="Unified PC & Indie Game Scraper")
    parser.add_argument("--limit", type=int, default=350, help="Max games per site (default: 350)")
    args = parser.parse_args()

    os.makedirs(RAW_DIR, exist_ok=True)
    os.makedirs(MEDIA_DIR, exist_ok=True)

    all_records = []
    all_records.extend(scrape_steam(limit=args.limit))
    all_records.extend(scrape_gog(limit=args.limit))
    all_records.extend(scrape_itchio(limit=args.limit))

    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(all_records, f, indent=2, ensure_ascii=False)

    downloaded_imgs = sum(1 for r in all_records if r.get("local_image_path"))
    print(f"\n[Done] Saved {len(all_records)} total records to {OUTPUT_JSON}")
    print(f"[Done] Downloaded {downloaded_imgs} cover images to {MEDIA_DIR}/")


if __name__ == "__main__":
    main()
