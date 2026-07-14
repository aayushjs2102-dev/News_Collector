import json
import hashlib
from datetime import datetime, timezone

import feedparser
from kafka import KafkaProducer
from dateutil import parser as date_parser

# -------------------------------
# Kafka Producer
# -------------------------------
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

# -------------------------------
# RSS Feed Sources
# -------------------------------

RSS_FEEDS = {

    "BBC": [
        "https://feeds.bbci.co.uk/news/rss.xml",
        "https://feeds.bbci.co.uk/news/world/rss.xml",
        "https://feeds.bbci.co.uk/news/business/rss.xml",
        "https://feeds.bbci.co.uk/news/technology/rss.xml"
    ],

    "Reuters": [
        "https://www.reutersagency.com/feed/?best-topics=world&post_type=best",
        "https://www.reutersagency.com/feed/?best-topics=business-finance&post_type=best",
        "https://www.reutersagency.com/feed/?best-topics=technology&post_type=best"
    ],

    "Al Jazeera": [
        "https://www.aljazeera.com/xml/rss/all.xml"
    ],

    "CNN": [
        "http://rss.cnn.com/rss/edition.rss",
        "http://rss.cnn.com/rss/edition_world.rss"
    ],

    "NPR": [
        "https://feeds.npr.org/1001/rss.xml"
    ],

    "The Guardian": [
        "https://www.theguardian.com/world/rss",
        "https://www.theguardian.com/uk/rss"
    ],

    "ABC News": [
        "https://abcnews.go.com/abcnews/topstories"
    ],

    "CBS News": [
        "https://www.cbsnews.com/latest/rss/main"
    ],

    "Sky News": [
        "https://feeds.skynews.com/feeds/rss/home.xml"
    ],

    "Google News": [
        "https://news.google.com/rss"
    ]

}

# -------------------------------
# Duplicate Removal
# -------------------------------

seen = set()


def create_id(title, link):
    return hashlib.md5(
        (title + link).encode("utf-8")
    ).hexdigest()


# -------------------------------
# Fetch RSS
# -------------------------------

def fetch_feed(source, url):

    feed = feedparser.parse(url)

    articles = []

    for entry in feed.entries:

        title = entry.get("title", "").strip()

        link = entry.get("link", "").strip()

        if not title or not link:
            continue

        uid = create_id(title, link)

        if uid in seen:
            continue

        seen.add(uid)

        published = entry.get("published", "")

        try:
            published = date_parser.parse(published).isoformat()
        except Exception:
            published = datetime.now(timezone.utc).isoformat()

        article = {

            "id": uid,

            "source": source,

            "title": title,

            "summary": entry.get("summary", ""),

            "url": link,

            "published": published,

            "category": feed.feed.get("title", ""),

            "collected_at": datetime.now(
                timezone.utc
            ).isoformat()

        }

        articles.append(article)

    return articles


# -------------------------------
# Main
# -------------------------------

def main():

    total = 0

    for source, urls in RSS_FEEDS.items():

        for url in urls:

            print(f"Fetching {source}")

            try:

                articles = fetch_feed(source, url)

                for article in articles:

                    producer.send("news", article)

                    total += 1

            except Exception as e:

                print(source, e)

    producer.flush()

    print(f"\nPublished {total} articles to Kafka")


if __name__ == "__main__":
    main()