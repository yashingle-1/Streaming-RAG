"""GitHub public events poller -> Redpanda/Kafka producer.

Works WITHOUT a GitHub token (60 req/h anonymous limit — fine for a 10s poll
interval demo since ETag-matched responses don't count against the limit).
A token raises the limit to 5000 req/h.

Run with:  python -m producer.github_producer
"""

import json
import logging
import time

import httpx
from confluent_kafka import Producer

from common.models import Event
from config.settings import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("github-producer")

GITHUB_EVENTS_URL = "https://api.github.com/events"
MAX_SEEN_IDS = 10_000


def extract_text(event: dict) -> str:
    """Pull human-readable text out of a GitHub event payload, by event type."""
    etype = event.get("type", "")
    payload = event.get("payload", {}) or {}
    repo_name = (event.get("repo") or {}).get("name", "")
    parts: list[str] = [repo_name.replace("/", " ")]

    if etype == "PushEvent":
        for commit in payload.get("commits", []) or []:
            msg = commit.get("message", "")
            if msg:
                parts.append(msg)
    elif etype == "IssuesEvent":
        issue = payload.get("issue", {}) or {}
        parts.append(issue.get("title", "") or "")
        parts.append((issue.get("body") or "")[:2000])
    elif etype == "PullRequestEvent":
        pr = payload.get("pull_request", {}) or {}
        parts.append(pr.get("title", "") or "")
        parts.append((pr.get("body") or "")[:2000])
    elif etype == "IssueCommentEvent":
        comment = payload.get("comment", {}) or {}
        parts.append((comment.get("body") or "")[:2000])
    elif etype == "ReleaseEvent":
        release = payload.get("release", {}) or {}
        parts.append(release.get("name", "") or "")
        parts.append((release.get("body") or "")[:2000])
    else:
        # CreateEvent / ForkEvent / WatchEvent etc. carry no useful text beyond repo name
        return ""

    text = " ".join(p for p in parts if p).strip()
    return text


def to_event(raw: dict) -> Event | None:
    text = extract_text(raw)
    if not text:
        return None
    repo_name = (raw.get("repo") or {}).get("name", "")
    return Event(
        id=str(raw.get("id", "")),
        source="github",
        type=raw.get("type", "unknown"),
        text=text,
        url=f"https://github.com/{repo_name}" if repo_name else "",
        created_at=raw.get("created_at", ""),
    )


def build_headers(etag: str | None) -> dict:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "streaming-rag-demo",
    }
    if settings.github_token:
        headers["Authorization"] = f"Bearer {settings.github_token}"
    if etag:
        headers["If-None-Match"] = etag
    return headers


def run() -> None:
    producer = Producer({"bootstrap.servers": settings.redpanda_brokers})
    seen_ids: set[str] = set()
    etag: str | None = None

    log.info(
        "polling %s every %ss (token: %s) -> topic %r",
        GITHUB_EVENTS_URL,
        settings.github_poll_interval,
        "yes" if settings.github_token else "no (anonymous, 60 req/h)",
        settings.kafka_topic,
    )

    with httpx.Client(timeout=15) as client:
        while True:
            try:
                resp = client.get(GITHUB_EVENTS_URL, headers=build_headers(etag))

                if resp.status_code == 304:
                    pass  # nothing new since last poll — ETag matched, doesn't count against rate limit
                elif resp.status_code in (403, 429):
                    reset = int(resp.headers.get("X-RateLimit-Reset", "0"))
                    wait = max(reset - time.time(), 60)
                    log.warning("rate limited, backing off %.0fs", wait)
                    time.sleep(wait)
                    continue
                elif resp.status_code == 200:
                    etag = resp.headers.get("ETag")
                    produced = 0
                    for raw in resp.json():
                        eid = str(raw.get("id", ""))
                        if not eid or eid in seen_ids:
                            continue
                        seen_ids.add(eid)
                        event = to_event(raw)
                        if event is None:
                            continue
                        producer.produce(
                            settings.kafka_topic,
                            key=event.id.encode(),
                            value=json.dumps(event.to_dict()).encode(),
                        )
                        produced += 1
                    producer.flush(5)
                    if produced:
                        log.info("produced %d events", produced)
                    # cap memory of the dedupe set
                    if len(seen_ids) > MAX_SEEN_IDS:
                        seen_ids = set(list(seen_ids)[-MAX_SEEN_IDS // 2 :])
                else:
                    log.warning("unexpected status %d: %s", resp.status_code, resp.text[:200])

            except httpx.HTTPError as exc:
                log.warning("github request failed: %s", exc)
            except Exception:
                log.exception("producer loop error")

            time.sleep(settings.github_poll_interval)


if __name__ == "__main__":
    run()
