"""
Streaming Dataflow job: reads raw play-by-play JSON from Pub/Sub topic
`nfl-broadcast-stream`, validates each record against the real nflverse/
pbp-2025.csv field names, and fans valid records out to two sinks:

  - curated GCS: windowed JSON shards, split valid/invalid, at
    gs://{BUCKET}/curated/{valid,invalid}/plays-*.json -- the durable record
    of everything the stream produced.
  - Cloud SQL (nfl-plays-db): the star schema (dim_game, dim_team,
    dim_player, fact_play, fact_play_result -- no dim_drive/dim_play_type;
    play_type is a plain fact_play column and drive_id is a derived join key
    with no drive dimension table) upserted directly from the same
    already-validated PCollection, in the same job -- not a second read of
    the curated bucket. This replaces an earlier flat single-table `plays`
    (JSONB payload) design with a properly modeled, FK-enforced schema.

Because Postgres foreign keys here are real (enforced, unlike BigQuery's
NOT ENFORCED), write order matters: dimensions before fact_play, fact_play
before fact_play_result. WaitOn provides that ordering per-window,
which is correct here because every branch derives from the same windowed
`tagged.valid` PCollection.
"""

import json
import os

import apache_beam as beam
from apache_beam.io import fileio
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.util import WaitOn

PROJECT = "group-11-final-project-504915"
BUCKET = "group-11-project-nfl-analytics"
REGION = "us-east1"
TOPIC = "nfl-broadcast-stream"
NUM_WORKERS = 2
WINDOW_SECONDS = 5

DB_INSTANCE = "nfl-plays-db"
DB_NAME = "nfl"
DB_USER = "postgres"
DB_PASSWORD = os.environ.get("DB_PASSWORD", "password")  # not-secure-on-purpose: throwaway class-project instance

INPUT_TOPIC = f"projects/{PROJECT}/topics/{TOPIC}"
TEMP_LOCATION = f"gs://{BUCKET}/tmp"
STAGING_LOCATION = f"gs://{BUCKET}/staging"
CURATED_PATH = f"gs://{BUCKET}/curated"

# Every raw field the star-schema shaping functions below read -- grouped by
# which build_*()/extract_*() function consumes them, so this list is easy
# to keep in sync if the schema changes again.
REQUIRED_FIELDS = sorted(set(
    [
        "game_id", "old_game_id", "season", "week", "season_type", "game_date",
        "start_time", "home_team", "away_team", "home_coach", "away_coach",
        "stadium", "stadium_id", "location", "roof", "surface", "div_game",
        "temp", "wind", "weather", "home_score", "away_score", "result",
        "total", "spread_line", "total_line",
    ]
    + [ "posteam", "defteam" ]
    + [
        "passer_player_id", "passer_player_name",
        "rusher_player_id", "rusher_player_name",
        "receiver_player_id", "receiver_player_name",
        "interception_player_id", "interception_player_name",
        "td_player_id", "td_player_name",
        "sack_player_id", "sack_player_name",
        "punter_player_id", "punter_player_name",
        "kicker_player_id", "kicker_player_name",
        "punt_returner_player_id", "punt_returner_player_name",
        "kickoff_returner_player_id", "kickoff_returner_player_name",
    ]
    + [
        "play_id", "drive", "posteam_type", "play_type", "qtr", "down",
        "ydstogo", "yardline_100", "side_of_field", "goal_to_go",
        "quarter_seconds_remaining", "half_seconds_remaining",
        "game_seconds_remaining", "game_half", "time", "desc", "shotgun",
        "no_huddle", "qb_dropback", "qb_kneel", "qb_spike", "qb_scramble",
        "pass_length", "pass_location", "run_location", "run_gap", "series",
        "series_result", "order_sequence",
    ]
    + [
        "yards_gained", "ydsnet", "air_yards", "yards_after_catch",
        "passing_yards", "receiving_yards", "rushing_yards", "complete_pass",
        "incomplete_pass", "interception", "sack", "qb_hit", "touchdown",
        "pass_touchdown", "rush_touchdown", "return_touchdown", "td_team",
        "fumble", "fumble_lost", "fumble_forced", "safety", "penalty",
        "penalty_team", "penalty_yards", "penalty_type", "first_down",
        "third_down_converted", "third_down_failed", "fourth_down_converted",
        "fourth_down_failed", "field_goal_result", "kick_distance",
        "extra_point_result", "two_point_conv_result", "return_yards",
        "return_team", "success", "posteam_score", "defteam_score",
        "score_differential", "posteam_score_post", "defteam_score_post",
        "ep", "epa", "wp", "wpa", "cp", "cpoe", "xyac_epa", "xpass",
        "pass_oe", "qb_epa",
    ]
))

# Player roles unioned into dim_player -- keep in sync with the player-role
# field pairs inside REQUIRED_FIELDS above.
PLAYER_ROLES = [
    ("passer_player_id", "passer_player_name"),
    ("rusher_player_id", "rusher_player_name"),
    ("receiver_player_id", "receiver_player_name"),
    ("interception_player_id", "interception_player_name"),
    ("td_player_id", "td_player_name"),
    ("sack_player_id", "sack_player_name"),
    ("punter_player_id", "punter_player_name"),
    ("kicker_player_id", "kicker_player_name"),
    ("punt_returner_player_id", "punt_returner_player_name"),
    ("kickoff_returner_player_id", "kickoff_returner_player_name"),
]


class ValidateRecord(beam.DoFn):
    def process(self, element):
        record = json.loads(element)

        # Structural check: the key must be present in the record at all.
        # Deliberately NOT a truthiness check -- in this wide, sparse table
        # plenty of legitimate plays have empty/zero values (yards_gained=0,
        # home_score=0 before the first score, passer_player_id="" on a run),
        # so `not record.get(f)` would reject the vast majority of real rows.
        missing = [f for f in REQUIRED_FIELDS if f not in record]

        if missing:
            record["_missing_fields"] = missing
            yield beam.pvalue.TaggedOutput("invalid", json.dumps(record))
        else:
            yield json.dumps(record)


class CuratedRecordSink(fileio.TextSink):
    """Writes just the JSON payload, dropping the (destination, record) tag
    that routes valid/invalid records to their respective GCS prefixes."""

    def write(self, record):
        self._fh.write(record[1].encode("utf8"))
        self._fh.write(b"\n")


# =============================================================================
# Star schema: type coercion, record shaping, Cloud SQL DDL + upserts
# =============================================================================
def to_str(v):
    if v is None:
        return None
    s = str(v).strip()
    return s if s else None


def to_float(v):
    try:
        if v is None or v == "":
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def to_int(v):
    f = to_float(v)
    return int(f) if f is not None else None


def to_bool(v):
    f = to_float(v)
    return None if f is None else f == 1.0


def build_game(r):
    game_id = to_str(r.get("game_id"))
    if not game_id:
        return None
    return {
        "game_id": game_id,
        "old_game_id": to_str(r.get("old_game_id")),
        "season": to_int(r.get("season")),
        "week": to_int(r.get("week")),
        "season_type": to_str(r.get("season_type")),
        "game_date": to_str(r.get("game_date")),
        "start_time": to_str(r.get("start_time")),
        "home_team": to_str(r.get("home_team")),
        "away_team": to_str(r.get("away_team")),
        "home_coach": to_str(r.get("home_coach")),
        "away_coach": to_str(r.get("away_coach")),
        "stadium": to_str(r.get("stadium")),
        "stadium_id": to_str(r.get("stadium_id")),
        "location": to_str(r.get("location")),
        "roof": to_str(r.get("roof")),
        "surface": to_str(r.get("surface")),
        "div_game": to_bool(r.get("div_game")),
        "temp": to_int(r.get("temp")),
        "wind": to_int(r.get("wind")),
        "weather": to_str(r.get("weather")),
        "home_score": to_int(r.get("home_score")),
        "away_score": to_int(r.get("away_score")),
        "result": to_int(r.get("result")),
        "total": to_int(r.get("total")),
        "spread_line": to_float(r.get("spread_line")),
        "total_line": to_float(r.get("total_line")),
    }


def extract_teams(r):
    for col in ("home_team", "away_team", "posteam", "defteam"):
        abbr = to_str(r.get(col))
        if abbr:
            yield {"team_abbr": abbr}


def extract_players(r):
    for id_col, name_col in PLAYER_ROLES:
        pid = to_str(r.get(id_col))
        if pid:
            yield {"player_id": pid, "player_name": to_str(r.get(name_col))}


def build_fact_play(r):
    game_id = to_str(r.get("game_id"))
    play_id = to_int(r.get("play_id"))
    if not game_id or play_id is None:
        return None
    drive = to_int(r.get("drive"))
    return {
        "play_key": f"{game_id}-{play_id}",
        "play_id": play_id,
        "game_id": game_id,
        "drive_id": f"{game_id}-{drive}" if drive is not None else None,
        "posteam": to_str(r.get("posteam")),
        "defteam": to_str(r.get("defteam")),
        "posteam_type": to_str(r.get("posteam_type")),
        "play_type": to_str(r.get("play_type")),
        "passer_player_id": to_str(r.get("passer_player_id")),
        "rusher_player_id": to_str(r.get("rusher_player_id")),
        "receiver_player_id": to_str(r.get("receiver_player_id")),
        "qtr": to_int(r.get("qtr")),
        "down": to_int(r.get("down")),
        "ydstogo": to_int(r.get("ydstogo")),
        "yardline_100": to_int(r.get("yardline_100")),
        "side_of_field": to_str(r.get("side_of_field")),
        "goal_to_go": to_bool(r.get("goal_to_go")),
        "quarter_seconds_remaining": to_int(r.get("quarter_seconds_remaining")),
        "half_seconds_remaining": to_int(r.get("half_seconds_remaining")),
        "game_seconds_remaining": to_int(r.get("game_seconds_remaining")),
        "game_half": to_str(r.get("game_half")),
        "game_clock": to_str(r.get("time")),
        "play_description": to_str(r.get("desc")),
        "shotgun": to_bool(r.get("shotgun")),
        "no_huddle": to_bool(r.get("no_huddle")),
        "qb_dropback": to_bool(r.get("qb_dropback")),
        "qb_kneel": to_bool(r.get("qb_kneel")),
        "qb_spike": to_bool(r.get("qb_spike")),
        "qb_scramble": to_bool(r.get("qb_scramble")),
        "pass_length": to_str(r.get("pass_length")),
        "pass_location": to_str(r.get("pass_location")),
        "run_location": to_str(r.get("run_location")),
        "run_gap": to_str(r.get("run_gap")),
        "series": to_int(r.get("series")),
        "series_result": to_str(r.get("series_result")),
        "order_sequence": to_int(r.get("order_sequence")),
    }


def build_fact_play_result(r):
    game_id = to_str(r.get("game_id"))
    play_id = to_int(r.get("play_id"))
    if not game_id or play_id is None:
        return None
    return {
        "play_key": f"{game_id}-{play_id}",
        "yards_gained": to_int(r.get("yards_gained")),
        "ydsnet": to_int(r.get("ydsnet")),
        "air_yards": to_int(r.get("air_yards")),
        "yards_after_catch": to_int(r.get("yards_after_catch")),
        "passing_yards": to_int(r.get("passing_yards")),
        "receiving_yards": to_int(r.get("receiving_yards")),
        "rushing_yards": to_int(r.get("rushing_yards")),
        "complete_pass": to_bool(r.get("complete_pass")),
        "incomplete_pass": to_bool(r.get("incomplete_pass")),
        "interception": to_bool(r.get("interception")),
        "sack": to_bool(r.get("sack")),
        "qb_hit": to_bool(r.get("qb_hit")),
        "touchdown": to_bool(r.get("touchdown")),
        "pass_touchdown": to_bool(r.get("pass_touchdown")),
        "rush_touchdown": to_bool(r.get("rush_touchdown")),
        "return_touchdown": to_bool(r.get("return_touchdown")),
        "td_team": to_str(r.get("td_team")),
        "td_player_id": to_str(r.get("td_player_id")),
        "fumble": to_bool(r.get("fumble")),
        "fumble_lost": to_bool(r.get("fumble_lost")),
        "fumble_forced": to_bool(r.get("fumble_forced")),
        "safety": to_bool(r.get("safety")),
        "penalty": to_bool(r.get("penalty")),
        "penalty_team": to_str(r.get("penalty_team")),
        "penalty_yards": to_int(r.get("penalty_yards")),
        "penalty_type": to_str(r.get("penalty_type")),
        "first_down": to_bool(r.get("first_down")),
        "third_down_converted": to_bool(r.get("third_down_converted")),
        "third_down_failed": to_bool(r.get("third_down_failed")),
        "fourth_down_converted": to_bool(r.get("fourth_down_converted")),
        "fourth_down_failed": to_bool(r.get("fourth_down_failed")),
        "field_goal_result": to_str(r.get("field_goal_result")),
        "kick_distance": to_int(r.get("kick_distance")),
        "extra_point_result": to_str(r.get("extra_point_result")),
        "two_point_conv_result": to_str(r.get("two_point_conv_result")),
        "return_yards": to_int(r.get("return_yards")),
        "return_team": to_str(r.get("return_team")),
        "success": to_bool(r.get("success")),
        "posteam_score": to_int(r.get("posteam_score")),
        "defteam_score": to_int(r.get("defteam_score")),
        "score_differential": to_int(r.get("score_differential")),
        "posteam_score_post": to_int(r.get("posteam_score_post")),
        "defteam_score_post": to_int(r.get("defteam_score_post")),
        "ep": to_float(r.get("ep")),
        "epa": to_float(r.get("epa")),
        "wp": to_float(r.get("wp")),
        "wpa": to_float(r.get("wpa")),
        "cp": to_float(r.get("cp")),
        "cpoe": to_float(r.get("cpoe")),
        "xyac_epa": to_float(r.get("xyac_epa")),
        "xpass": to_float(r.get("xpass")),
        "pass_oe": to_float(r.get("pass_oe")),
        "qb_epa": to_float(r.get("qb_epa")),
    }


def dedupe_in_window(pcoll, label):
    """Collapse exact-duplicate rows within a window before upserting --
    dim_game/dim_team/dim_player attributes repeat on every play, and
    Pub/Sub is at-least-once so a rare redelivered message would too. Only
    dedupes within a window; cross-window dim_* duplicates still happen, but
    the ON CONFLICT upserts below make the end state correct regardless."""
    return (
        pcoll
        | f"{label}ToJson" >> beam.Map(lambda r: json.dumps(r, sort_keys=True))
        | f"{label}Distinct" >> beam.Distinct()
        | f"{label}FromJson" >> beam.Map(json.loads)
    )


DIM_TEAM_COLUMNS = ["team_abbr"]
DIM_PLAYER_COLUMNS = ["player_id", "player_name"]
DIM_GAME_COLUMNS = [
    "game_id", "old_game_id", "season", "week", "season_type", "game_date",
    "start_time", "home_team", "away_team", "home_coach", "away_coach",
    "stadium", "stadium_id", "location", "roof", "surface", "div_game",
    "temp", "wind", "weather", "home_score", "away_score", "result",
    "total", "spread_line", "total_line",
]
FACT_PLAY_COLUMNS = [
    "play_key", "play_id", "game_id", "drive_id", "posteam", "defteam",
    "posteam_type", "play_type", "passer_player_id", "rusher_player_id",
    "receiver_player_id", "qtr", "down", "ydstogo", "yardline_100",
    "side_of_field", "goal_to_go", "quarter_seconds_remaining",
    "half_seconds_remaining", "game_seconds_remaining", "game_half",
    "game_clock", "play_description", "shotgun", "no_huddle", "qb_dropback",
    "qb_kneel", "qb_spike", "qb_scramble", "pass_length", "pass_location",
    "run_location", "run_gap", "series", "series_result", "order_sequence",
]
FACT_PLAY_RESULT_COLUMNS = [
    "play_key", "yards_gained", "ydsnet", "air_yards", "yards_after_catch",
    "passing_yards", "receiving_yards", "rushing_yards", "complete_pass",
    "incomplete_pass", "interception", "sack", "qb_hit", "touchdown",
    "pass_touchdown", "rush_touchdown", "return_touchdown", "td_team",
    "td_player_id", "fumble", "fumble_lost", "fumble_forced", "safety",
    "penalty", "penalty_team", "penalty_yards", "penalty_type", "first_down",
    "third_down_converted", "third_down_failed", "fourth_down_converted",
    "fourth_down_failed", "field_goal_result", "kick_distance",
    "extra_point_result", "two_point_conv_result", "return_yards",
    "return_team", "success", "posteam_score", "defteam_score",
    "score_differential", "posteam_score_post", "defteam_score_post", "ep",
    "epa", "wp", "wpa", "cp", "cpoe", "xyac_epa", "xpass", "pass_oe", "qb_epa",
]

# Postgres DDL for the star schema. Real (enforced) foreign keys -- unlike
# BigQuery's NOT ENFORCED -- which is why write order matters in run() below.
SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS dim_team (
        team_abbr TEXT PRIMARY KEY
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_player (
        player_id TEXT PRIMARY KEY,
        player_name TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dim_game (
        game_id TEXT PRIMARY KEY,
        old_game_id TEXT,
        season INTEGER,
        week INTEGER,
        season_type TEXT,
        game_date DATE,
        start_time TEXT,
        home_team TEXT REFERENCES dim_team (team_abbr),
        away_team TEXT REFERENCES dim_team (team_abbr),
        home_coach TEXT,
        away_coach TEXT,
        stadium TEXT,
        stadium_id TEXT,
        location TEXT,
        roof TEXT,
        surface TEXT,
        div_game BOOLEAN,
        temp INTEGER,
        wind INTEGER,
        weather TEXT,
        home_score INTEGER,
        away_score INTEGER,
        result INTEGER,
        total INTEGER,
        spread_line DOUBLE PRECISION,
        total_line DOUBLE PRECISION
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_play (
        play_key TEXT PRIMARY KEY,
        play_id INTEGER,
        game_id TEXT REFERENCES dim_game (game_id),
        drive_id TEXT,
        posteam TEXT REFERENCES dim_team (team_abbr),
        defteam TEXT REFERENCES dim_team (team_abbr),
        posteam_type TEXT,
        play_type TEXT,
        passer_player_id TEXT REFERENCES dim_player (player_id),
        rusher_player_id TEXT REFERENCES dim_player (player_id),
        receiver_player_id TEXT REFERENCES dim_player (player_id),
        qtr INTEGER,
        down INTEGER,
        ydstogo INTEGER,
        yardline_100 INTEGER,
        side_of_field TEXT,
        goal_to_go BOOLEAN,
        quarter_seconds_remaining INTEGER,
        half_seconds_remaining INTEGER,
        game_seconds_remaining INTEGER,
        game_half TEXT,
        game_clock TEXT,
        play_description TEXT,
        shotgun BOOLEAN,
        no_huddle BOOLEAN,
        qb_dropback BOOLEAN,
        qb_kneel BOOLEAN,
        qb_spike BOOLEAN,
        qb_scramble BOOLEAN,
        pass_length TEXT,
        pass_location TEXT,
        run_location TEXT,
        run_gap TEXT,
        series INTEGER,
        series_result TEXT,
        order_sequence INTEGER
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fact_play_game_id ON fact_play (game_id)",
    "CREATE INDEX IF NOT EXISTS idx_fact_play_drive_id ON fact_play (drive_id)",
    """
    CREATE TABLE IF NOT EXISTS fact_play_result (
        play_key TEXT PRIMARY KEY REFERENCES fact_play (play_key),
        yards_gained INTEGER,
        ydsnet INTEGER,
        air_yards INTEGER,
        yards_after_catch INTEGER,
        passing_yards INTEGER,
        receiving_yards INTEGER,
        rushing_yards INTEGER,
        complete_pass BOOLEAN,
        incomplete_pass BOOLEAN,
        interception BOOLEAN,
        sack BOOLEAN,
        qb_hit BOOLEAN,
        touchdown BOOLEAN,
        pass_touchdown BOOLEAN,
        rush_touchdown BOOLEAN,
        return_touchdown BOOLEAN,
        td_team TEXT,
        td_player_id TEXT REFERENCES dim_player (player_id),
        fumble BOOLEAN,
        fumble_lost BOOLEAN,
        fumble_forced BOOLEAN,
        safety BOOLEAN,
        penalty BOOLEAN,
        penalty_team TEXT,
        penalty_yards INTEGER,
        penalty_type TEXT,
        first_down BOOLEAN,
        third_down_converted BOOLEAN,
        third_down_failed BOOLEAN,
        fourth_down_converted BOOLEAN,
        fourth_down_failed BOOLEAN,
        field_goal_result TEXT,
        kick_distance INTEGER,
        extra_point_result TEXT,
        two_point_conv_result TEXT,
        return_yards INTEGER,
        return_team TEXT,
        success BOOLEAN,
        posteam_score INTEGER,
        defteam_score INTEGER,
        score_differential INTEGER,
        posteam_score_post INTEGER,
        defteam_score_post INTEGER,
        ep DOUBLE PRECISION,
        epa DOUBLE PRECISION,
        wp DOUBLE PRECISION,
        wpa DOUBLE PRECISION,
        cp DOUBLE PRECISION,
        cpoe DOUBLE PRECISION,
        xyac_epa DOUBLE PRECISION,
        xpass DOUBLE PRECISION,
        pass_oe DOUBLE PRECISION,
        qb_epa DOUBLE PRECISION
    )
    """,
]


def _connect():
    from google.cloud.sql.connector import Connector

    connector = Connector()
    conn = connector.connect(
        f"{PROJECT}:{REGION}:{DB_INSTANCE}",
        "pg8000",
        user=DB_USER,
        password=DB_PASSWORD,
        db=DB_NAME,
    )
    return connector, conn


def create_schema():
    connector, conn = _connect()
    try:
        cursor = conn.cursor()
        for statement in SCHEMA_STATEMENTS:
            cursor.execute(statement)
        conn.commit()
        cursor.close()
    finally:
        conn.close()
        connector.close()


def _build_upsert_sql(table, columns, conflict_cols, coalesce_cols=()):
    col_list = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    update_cols = [c for c in columns if c not in conflict_cols]
    if not update_cols:
        conflict_clause = f"ON CONFLICT ({', '.join(conflict_cols)}) DO NOTHING"
    else:
        set_parts = []
        for c in update_cols:
            if c in coalesce_cols:
                set_parts.append(f"{c} = COALESCE(EXCLUDED.{c}, {table}.{c})")
            else:
                set_parts.append(f"{c} = EXCLUDED.{c}")
        conflict_clause = f"ON CONFLICT ({', '.join(conflict_cols)}) DO UPDATE SET {', '.join(set_parts)}"
    return f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) {conflict_clause}"


class UpsertToCloudSQL(beam.DoFn):
    """Batches dict records per-bundle and upserts them into a Cloud SQL
    Postgres table. One parameterized instance per star-schema table."""

    def __init__(self, table, columns, conflict_cols, coalesce_cols=(), batch_size=500):
        self.table = table
        self.columns = columns
        self.sql = _build_upsert_sql(table, columns, conflict_cols, coalesce_cols)
        self.batch_size = batch_size
        self._connector = None
        self._conn = None
        self._buffer = []

    def start_bundle(self):
        self._connector, self._conn = _connect()
        self._buffer = []

    def process(self, element):
        self._buffer.append(tuple(element.get(c) for c in self.columns))
        if len(self._buffer) >= self.batch_size:
            self._flush()

    def finish_bundle(self):
        self._flush()
        self._conn.close()
        self._connector.close()

    def _flush(self):
        if not self._buffer:
            return
        cursor = self._conn.cursor()
        try:
            cursor.executemany(self.sql, self._buffer)
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        finally:
            cursor.close()
            self._buffer = []


def run():
    # Options docs: https://docs.cloud.google.com/dataflow/docs/reference/pipeline-options
    options = PipelineOptions(
        project=PROJECT,
        region=REGION,
        temp_location=TEMP_LOCATION,
        staging_location=STAGING_LOCATION,
        runner="DataflowRunner",
        streaming=True,
        autoscaling_algorithm="NONE",
        num_workers=NUM_WORKERS,
        max_num_workers=NUM_WORKERS,
        requirements_file="requirements.txt",
    )

    create_schema()

    p = beam.Pipeline(options=options)

    tagged = (
        p
        | "ReadPubSub" >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)
        | "Decode" >> beam.Map(lambda b: b.decode("utf-8"))
        | "Window" >> beam.WindowInto(beam.window.FixedWindows(WINDOW_SECONDS))
        | "Validate" >> beam.ParDo(ValidateRecord()).with_outputs("invalid", main="valid")
    )

    curated = (
        (
            tagged.valid | "TagValid" >> beam.Map(lambda r: ("valid/plays", r)),
            tagged.invalid | "TagInvalid" >> beam.Map(lambda r: ("invalid/plays", r)),
        )
        | "MergeForWrite" >> beam.Flatten()
    )
    curated | "WriteCuratedGCS" >> fileio.WriteToFiles(
        path=CURATED_PATH,
        destination=lambda record: record[0],
        sink=lambda destination: CuratedRecordSink(),
        file_naming=fileio.destination_prefix_naming(".json"),
    )

    # Star schema -> Cloud SQL, branched off the same validated PCollection
    # that feeds the curated GCS write above (no second read of the bucket).
    valid_records = tagged.valid | "ParseValidJson" >> beam.Map(json.loads)

    games = valid_records | "BuildGames" >> beam.Map(build_game) | "DropEmptyGames" >> beam.Filter(bool)
    teams = valid_records | "ExtractTeams" >> beam.FlatMap(extract_teams)
    players = valid_records | "ExtractPlayers" >> beam.FlatMap(extract_players)
    plays = valid_records | "BuildFactPlay" >> beam.Map(build_fact_play) | "DropEmptyPlays" >> beam.Filter(bool)
    play_results = (
        valid_records
        | "BuildFactPlayResult" >> beam.Map(build_fact_play_result)
        | "DropEmptyResults" >> beam.Filter(bool)
    )

    teams_written = dedupe_in_window(teams, "Teams") | "WriteDimTeam" >> beam.ParDo(
        UpsertToCloudSQL("dim_team", DIM_TEAM_COLUMNS, ["team_abbr"])
    )
    players_written = dedupe_in_window(players, "Players") | "WriteDimPlayer" >> beam.ParDo(
        UpsertToCloudSQL("dim_player", DIM_PLAYER_COLUMNS, ["player_id"], coalesce_cols=["player_name"])
    )
    # dim_game.home_team/away_team are enforced FKs into dim_team, so this
    # write has to wait on teams_written -- it isn't just "another dimension"
    # in parallel with dim_team, it depends on it.
    games_written = (
        dedupe_in_window(games, "Games")
        | "WaitForTeams" >> WaitOn(teams_written)
        | "WriteDimGame" >> beam.ParDo(UpsertToCloudSQL("dim_game", DIM_GAME_COLUMNS, ["game_id"]))
    )

    plays_written = (
        dedupe_in_window(plays, "Plays")
        | "WaitForDims" >> WaitOn(games_written, teams_written, players_written)
        | "WriteFactPlay" >> beam.ParDo(UpsertToCloudSQL("fact_play", FACT_PLAY_COLUMNS, ["play_key"]))
    )

    (
        dedupe_in_window(play_results, "PlayResults")
        | "WaitForFactPlay" >> WaitOn(plays_written)
        | "WriteFactPlayResult"
        >> beam.ParDo(UpsertToCloudSQL("fact_play_result", FACT_PLAY_RESULT_COLUMNS, ["play_key"]))
    )

    p.run()  # submits the streaming job and returns; does not block waiting for it to finish


if __name__ == "__main__":
    run()
