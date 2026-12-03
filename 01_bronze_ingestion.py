# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (`football-data.org` API v4 -> UC Volume + Bronze Delta)
# MAGIC
# MAGIC Fetches live **matches**, **standings**, and **teams** across Europe's Top 5 Football Leagues
# MAGIC (`PL`, `PD`, `BL1`, `SA`, `FL1`) with rate-limit compliance (free tier: 10 requests/minute),
# MAGIC persists raw JSON snapshots into the Unity Catalog Volume, and appends typed raw records
# MAGIC into Liquid-Clustered Bronze Delta tables.
# MAGIC
# MAGIC **Security:** API key is supplied strictly via Databricks widget (`football_data_api_key`)
# MAGIC or Workflow Job Parameter — never hardcoded in code or committed to Git.

# COMMAND ----------

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# COMMAND ----------

# Notebook widgets / Workflow job parameters (default API key is empty by design)
dbutils.widgets.text("football_data_api_key", "", "Football-Data.org API Key")
dbutils.widgets.text("catalog", "soccer_media", "Unity Catalog Name")
dbutils.widgets.text("leagues", "PL,PD,BL1,SA,FL1", "League Codes (comma-separated)")

API_KEY = dbutils.widgets.get("football_data_api_key").strip()
CATALOG = dbutils.widgets.get("catalog").strip() or "soccer_media"
LEAGUES = [code.strip().upper() for code in dbutils.widgets.get("leagues").split(",") if code.strip()]

if not API_KEY:
    raise ValueError(
        "Missing required parameter 'football_data_api_key'. "
        "Supply it via Databricks notebook widget or Workflow Job Parameter."
    )

BASE_URL = "https://api.football-data.org/v4"
VOLUME_ROOT = f"/Volumes/{CATALOG}/bronze/raw_football_data"
RUN_TS = datetime.now(timezone.utc)
RUN_DATE = RUN_TS.strftime("%Y-%m-%d")
RUN_ID = RUN_TS.strftime("%Y%m%dT%H%M%SZ")

# Free tier allows 10 requests / 60s -> 6.5s spacing avoids HTTP 429 cleanly
MIN_REQUEST_INTERVAL_SEC = 6.5
MAX_RETRIES = 4

print(f"Starting Bronze ingestion | run_id={RUN_ID} | catalog={CATALOG} | leagues={LEAGUES}")

# COMMAND ----------

_last_request_monotonic = 0.0


def fetch_json_rate_limited(endpoint: str) -> Dict[str, Any]:
    """Call football-data.org API v4 with polite rate limiting and 429/5xx retry backoff."""
    global _last_request_monotonic
    url = f"{BASE_URL}/{endpoint.lstrip('/')}"
    headers = {
        "X-Auth-Token": API_KEY,
        "Accept": "application/json",
        "User-Agent": "soccer-media-databricks-lakehouse/1.0",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        elapsed = time.monotonic() - _last_request_monotonic
        if _last_request_monotonic > 0 and elapsed < MIN_REQUEST_INTERVAL_SEC:
            time.sleep(MIN_REQUEST_INTERVAL_SEC - elapsed)

        req = urllib.request.Request(url, headers=headers)
        _last_request_monotonic = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                remaining = resp.headers.get("X-Requests-Available-Minute")
                reset_sec = resp.headers.get("X-RequestCounter-Reset")
                payload = json.loads(resp.read().decode("utf-8"))

                # Extra guard if remaining quota drops to 1
                if remaining is not None and int(remaining) <= 1 and reset_sec is not None:
                    wait_s = min(int(reset_sec) + 2, 65)
                    print(f"  Rate-limit guard: remaining={remaining}, sleeping {wait_s}s...")
                    time.sleep(wait_s)
                return payload

        except urllib.error.HTTPError as exc:
            status = exc.code
            retry_after = exc.headers.get("Retry-After") or exc.headers.get("X-RequestCounter-Reset")
            if status in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
                wait_s = int(retry_after) + 2 if retry_after and retry_after.isdigit() else 15 * attempt
                print(f"  HTTP {status} on {endpoint} (attempt {attempt}/{MAX_RETRIES}); retrying in {wait_s}s...")
                time.sleep(wait_s)
                continue
            raise RuntimeError(f"API request failed for {endpoint} with HTTP {status}: {exc.reason}") from exc
        except urllib.error.URLError as exc:
            if attempt < MAX_RETRIES:
                wait_s = 5 * attempt
                print(f"  Network error on {endpoint} (attempt {attempt}/{MAX_RETRIES}); retrying in {wait_s}s...")
                time.sleep(wait_s)
                continue
            raise RuntimeError(f"Network error calling {endpoint}: {exc.reason}") from exc

    raise RuntimeError(f"Exhausted retries calling {endpoint}")


def write_volume_json(entity: str, league_code: str, payload: Dict[str, Any]) -> str:
    """Persist raw JSON payload into the Unity Catalog Volume."""
    target_dir = Path(VOLUME_ROOT) / entity / f"run_date={RUN_DATE}"
    target_dir.mkdir(parents=True, exist_ok=True)
    file_path = target_dir / f"{league_code}_{RUN_ID}.json"
    file_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return str(file_path)

# COMMAND ----------

matches_rows: List[Tuple[Any, ...]] = []
standings_rows: List[Tuple[Any, ...]] = []
teams_rows: List[Tuple[Any, ...]] = []

ingested_at_iso = RUN_TS.isoformat()

for league in LEAGUES:
    print(f"Ingesting league={league} ...")

    # 1. Matches
    m_payload = fetch_json_rate_limited(f"competitions/{league}/matches")
    m_path = write_volume_json("matches", league, m_payload)
    comp = m_payload.get("competition", {})
    league_name = comp.get("name", league)
    for item in m_payload.get("matches", []):
        season = item.get("season") or {}
        matches_rows.append((
            str(item.get("id")),
            league,
            league_name,
            int(season["id"]) if season.get("id") is not None else None,
            RUN_ID,
            RUN_DATE,
            ingested_at_iso,
            m_path,
            json.dumps(item, ensure_ascii=False),
        ))
    print(f"  matches: {len(m_payload.get('matches', []))} records -> {os.path.basename(m_path)}")

    # 2. Standings (TOTAL table)
    s_payload = fetch_json_rate_limited(f"competitions/{league}/standings")
    s_path = write_volume_json("standings", league, s_payload)
    s_comp = s_payload.get("competition", {})
    s_season = s_payload.get("season", {})
    s_area = s_payload.get("area", {})
    total_table = []
    for block in s_payload.get("standings", []):
        if block.get("type") == "TOTAL":
            total_table = block.get("table", [])
            break
    for row in total_table:
        enriched = {
            "area": s_area,
            "competition": s_comp,
            "season": s_season,
            "standing": row,
        }
        team_id = (row.get("team") or {}).get("id")
        standings_rows.append((
            f"{league}_{s_season.get('id')}_{team_id}",
            league,
            s_comp.get("name", league_name),
            int(s_season["id"]) if s_season.get("id") is not None else None,
            RUN_ID,
            RUN_DATE,
            ingested_at_iso,
            s_path,
            json.dumps(enriched, ensure_ascii=False),
        ))
    print(f"  standings: {len(total_table)} records -> {os.path.basename(s_path)}")

    # 3. Teams
    t_payload = fetch_json_rate_limited(f"competitions/{league}/teams")
    t_path = write_volume_json("teams", league, t_payload)
    t_comp = t_payload.get("competition", {})
    t_season = t_payload.get("season", {})
    for team in t_payload.get("teams", []):
        teams_rows.append((
            str(team.get("id")),
            league,
            t_comp.get("name", league_name),
            int(t_season["id"]) if t_season.get("id") is not None else None,
            RUN_ID,
            RUN_DATE,
            ingested_at_iso,
            t_path,
            json.dumps(team, ensure_ascii=False),
        ))
    print(f"  teams: {len(t_payload.get('teams', []))} records -> {os.path.basename(t_path)}")

print(
    f"Ingestion fetch complete | matches={len(matches_rows)} | "
    f"standings={len(standings_rows)} | teams={len(teams_rows)}"
)

# COMMAND ----------

# Define explicit Bronze schema and create Liquid-Clustered Delta tables
bronze_schema = StructType([
    StructField("record_key", StringType(), False),
    StructField("league_code", StringType(), False),
    StructField("league_name", StringType(), True),
    StructField("season_id", IntegerType(), True),
    StructField("run_id", StringType(), False),
    StructField("ingested_date", StringType(), False),
    StructField("ingested_at_iso", StringType(), False),
    StructField("source_volume_path", StringType(), False),
    StructField("raw_json", StringType(), False),
])


def write_bronze_table(table_name: str, rows: List[Tuple[Any, ...]]) -> int:
    full_table = f"{CATALOG}.bronze.{table_name}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {full_table} (
            record_key STRING NOT NULL,
            league_code STRING NOT NULL,
            league_name STRING,
            season_id INT,
            run_id STRING NOT NULL,
            ingested_date DATE NOT NULL,
            ingested_at TIMESTAMP NOT NULL,
            source_volume_path STRING NOT NULL,
            raw_json STRING NOT NULL
        )
        USING DELTA
        CLUSTER BY (league_code, ingested_date)
    """)

    df = (
        spark.createDataFrame(rows, schema=bronze_schema)
        .withColumn("ingested_date", F.to_date("ingested_date"))
        .withColumn("ingested_at", F.to_timestamp("ingested_at_iso"))
        .drop("ingested_at_iso")
    )

    df.write.format("delta").mode("append").saveAsTable(full_table)
    spark.sql(f"OPTIMIZE {full_table}")
    return df.count()


m_written = write_bronze_table("matches_raw", matches_rows)
s_written = write_bronze_table("standings_raw", standings_rows)
t_written = write_bronze_table("teams_raw", teams_rows)

print(
    f"Bronze Delta writes complete | matches_raw=+{m_written} | "
    f"standings_raw=+{s_written} | teams_raw=+{t_written}"
)
