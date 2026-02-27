"""Load Steam games CSV into Elasticsearch."""

import csv
import sys
import time
from datetime import datetime
from elasticsearch import Elasticsearch, helpers

ES_URL = "http://localhost:9200"
INDEX_NAME = "steam_games"
CSV_PATH = "Steam_2024_bestRevenue_1500.csv"

INDEX_MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "analysis": {
            "analyzer": {
                "game_name_analyzer": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "asciifolding"],
                }
            }
        },
    },
    "mappings": {
        "properties": {
            "name": {
                "type": "text",
                "analyzer": "game_name_analyzer",
                "fields": {"keyword": {"type": "keyword"}},
            },
            "release_date": {"type": "date", "format": "yyyy-MM-dd"},
            "copies_sold": {"type": "integer"},
            "price": {"type": "float"},
            "revenue": {"type": "float"},
            "avg_playtime_hours": {"type": "float"},
            "review_score": {"type": "integer"},
            "publisher_class": {"type": "keyword"},  # AAA, AA, Indie
            "publishers": {
                "type": "text",
                "fields": {"keyword": {"type": "keyword"}},
            },
            "developers": {
                "type": "text",
                "fields": {"keyword": {"type": "keyword"}},
            },
            "steam_id": {"type": "keyword"},
        }
    },
}


def wait_for_es(es: Elasticsearch, max_retries: int = 30) -> None:
    for i in range(max_retries):
        try:
            if es.ping():
                print("Elasticsearch is ready.")
                return
        except Exception:
            pass
        print(f"Waiting for Elasticsearch... ({i + 1}/{max_retries})")
        time.sleep(2)
    print("ERROR: Elasticsearch not available.")
    sys.exit(1)


def parse_date(date_str: str) -> str | None:
    """Convert DD-MM-YYYY to YYYY-MM-DD."""
    try:
        dt = datetime.strptime(date_str.strip(), "%d-%m-%Y")
        return dt.strftime("%Y-%m-%d")
    except ValueError:
        return None


def parse_float(val: str) -> float | None:
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def parse_int(val: str) -> int | None:
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return None


def generate_actions(csv_path: str):
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            doc = {
                "name": row["name"].strip(),
                "release_date": parse_date(row["releaseDate"]),
                "copies_sold": parse_int(row["copiesSold"]),
                "price": parse_float(row["price"]),
                "revenue": parse_float(row["revenue"]),
                "avg_playtime_hours": parse_float(row["avgPlaytime"]),
                "review_score": parse_int(row["reviewScore"]),
                "publisher_class": row["publisherClass"].strip(),
                "publishers": row["publishers"].strip(),
                "developers": row["developers"].strip(),
                "steam_id": row["steamId"].strip(),
            }
            yield {"_index": INDEX_NAME, "_id": doc["steam_id"], "_source": doc}


def main():
    es = Elasticsearch(ES_URL)
    wait_for_es(es)

    # Recreate index
    if es.indices.exists(index=INDEX_NAME):
        print(f"Deleting existing index '{INDEX_NAME}'...")
        es.indices.delete(index=INDEX_NAME)

    print(f"Creating index '{INDEX_NAME}'...")
    es.indices.create(index=INDEX_NAME, body=INDEX_MAPPING)

    # Bulk load
    print("Loading data...")
    success, errors = helpers.bulk(es, generate_actions(CSV_PATH))
    print(f"Indexed {success} documents.")
    if errors:
        print(f"Errors: {errors}")

    # Refresh and verify
    es.indices.refresh(index=INDEX_NAME)
    count = es.count(index=INDEX_NAME)["count"]
    print(f"Total documents in index: {count}")


if __name__ == "__main__":
    main()
