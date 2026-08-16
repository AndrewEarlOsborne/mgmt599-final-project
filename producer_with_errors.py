import csv
import json
import os
import sys
import time
from google.cloud import pubsub_v1  # Works in GCP Console

PROJECT = "group-11-final-project-504915"
TOPIC_ID = "nfl-broadcast-stream"
CSV_PATH = "pbp-2025.csv"
PLAY_INTERVAL_SECONDS = 2  # Delay between play emissions.
MALFORMED_ROW_RATE = 20
MALFORMED_ROWS = ["game_id", "home_team", "away_team"]
MAX_PLAYS = 2000  # Cap on total plays published across all games in one run.

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT, TOPIC_ID)


def all_game_ids(csv_path: str) -> list[str]:
    with open(csv_path, newline="") as f:
        seen = dict.fromkeys(row["game_id"] for row in csv.DictReader(f))
    return list(seen)


def replay(csv_path: str, game_id: str, max_plays: int | None = None) -> int:
    with open(csv_path, newline="") as f:
        rows = [row for row in csv.DictReader(f) if row["game_id"] == game_id]

    rows.sort(key=lambda row: int(float(row["play_id"])))
    if not rows:
        raise ValueError(f"No rows found for game_id={game_id!r} in {csv_path}")

    if max_plays is not None:
        rows = rows[:max_plays]

    print(f"Replaying {len(rows)} plays for game_id={game_id} (every {MALFORMED_ROW_RATE}th play malformed)")
    for i, row in enumerate(rows):
        if i % MALFORMED_ROW_RATE == 0:
            # Make malformed
            row = {k: v for k, v in row.items() if k not in MALFORMED_ROWS}

        future = publisher.publish(
            topic_path,
            data=json.dumps(row).encode("utf-8"),
            game_id=game_id,
            event_type=row.get("play_type") or "unknown",
        )
        future.result()  # Locks to single-play results for simplicity
        print(f"  [{i + 1}/{len(rows)}] play_id={row.get('play_id')} play_type={row.get('play_type')}")
        if i < len(rows) - 1:
            time.sleep(PLAY_INTERVAL_SECONDS)

    return len(rows)


if __name__ == "__main__":
    csv_path = os.environ.get("PRODUCER_CSV_PATH", CSV_PATH)
    game_id = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("GAME_ID")
    game_ids = [game_id] if game_id else all_game_ids(csv_path)

    remaining = MAX_PLAYS
    total_published = 0
    games_played = 0
    for gid in game_ids:
        if remaining <= 0:
            print(f"Reached MAX_PLAYS={MAX_PLAYS}, stopping before game_id={gid}")
            break
        published = replay(csv_path, game_id=gid, max_plays=remaining)
        total_published += published
        remaining -= published
        games_played += 1

    print(f"Done. Published {total_published} plays across {games_played} game(s) (cap={MAX_PLAYS}).")
