# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Data Quality Checks (5 Fail-Loud PySpark Assertions)
# MAGIC
# MAGIC Executes 5 automated, fail-loud PySpark Data Quality assertions across
# MAGIC Silver and Gold Delta tables, persists an audit log to `soccer_media.gold.dq_audit_log`,
# MAGIC and raises `RuntimeError` immediately if any assertion fails so the Databricks
# MAGIC Serverless Workflow fails loudly rather than publishing bad metrics.

# COMMAND ----------

from datetime import datetime, timezone
from typing import List, Tuple

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

# COMMAND ----------

dbutils.widgets.text("catalog", "soccer_media", "Unity Catalog Name")
CATALOG = dbutils.widgets.get("catalog").strip() or "soccer_media"
EXPECTED_LEAGUES = {"PL", "PD", "BL1", "SA", "FL1"}

run_ts_iso = datetime.now(timezone.utc).isoformat()
print(f"Running 5 fail-loud DQ assertions | catalog={CATALOG} | run_ts={run_ts_iso}")

s_matches = spark.table(f"{CATALOG}.silver.matches")
s_teams = spark.table(f"{CATALOG}.silver.teams")
s_standings = spark.table(f"{CATALOG}.silver.standings")
g_rolling = spark.table(f"{CATALOG}.gold.team_rolling_form")
g_leagues = spark.table(f"{CATALOG}.gold.league_kpis")
g_power = spark.table(f"{CATALOG}.gold.club_power_rankings")

results: List[Tuple[str, str, bool, str]] = []


def record_check(check_id: str, check_name: str, passed: bool, details: str) -> None:
    status = "PASS" if passed else "FAIL"
    print(f"[{status}] {check_id} — {check_name}: {details}")
    results.append((check_id, check_name, bool(passed), details))

# COMMAND ----------

# ---------------------------------------------------------------------------
# DQ-1: Top-5 European League Coverage Completeness
# ---------------------------------------------------------------------------
layer_leagues = {
    "silver.matches": {r["league_code"] for r in s_matches.select("league_code").distinct().collect()},
    "silver.teams": {r["league_code"] for r in s_teams.select("league_code").distinct().collect()},
    "silver.standings": {r["league_code"] for r in s_standings.select("league_code").distinct().collect()},
    "gold.league_kpis": {r["league_code"] for r in g_leagues.select("league_code").distinct().collect()},
    "gold.club_power_rankings": {r["league_code"] for r in g_power.select("league_code").distinct().collect()},
}
missing_by_table = {tbl: sorted(EXPECTED_LEAGUES - found) for tbl, found in layer_leagues.items() if EXPECTED_LEAGUES - found}
record_check(
    "DQ-1",
    "Top-5 League Coverage Completeness",
    len(missing_by_table) == 0,
    f"All 5 leagues {sorted(EXPECTED_LEAGUES)} present across Silver & Gold"
    if not missing_by_table
    else f"Missing leagues: {missing_by_table}",
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# DQ-2: Zero Duplicate Primary Keys Across Silver Tables
# ---------------------------------------------------------------------------
dup_matches = s_matches.groupBy("match_id").count().filter(F.col("count") > 1).count()
dup_teams = s_teams.groupBy("team_id").count().filter(F.col("count") > 1).count()
dup_standings = (
    s_standings.groupBy("league_code", "season_id", "team_id").count().filter(F.col("count") > 1).count()
)
total_dups = dup_matches + dup_teams + dup_standings
record_check(
    "DQ-2",
    "Zero Duplicate Primary Keys (Silver)",
    total_dups == 0,
    f"dup_matches={dup_matches}, dup_teams={dup_teams}, dup_standings={dup_standings}",
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# DQ-3: Non-Null Critical Identifiers & Finished Match Score Integrity
# ---------------------------------------------------------------------------
bad_match_rows = s_matches.filter(
    F.col("match_id").isNull()
    | F.col("league_code").isNull()
    | F.col("home_team_id").isNull()
    | F.col("away_team_id").isNull()
    | (F.col("home_team_id") == F.col("away_team_id"))
    | F.col("match_utc_ts").isNull()
    | (
        F.col("is_finished")
        & (
            F.col("full_time_home").isNull()
            | F.col("full_time_away").isNull()
            | (F.col("full_time_home") < 0)
            | (F.col("full_time_away") < 0)
            | (F.col("total_goals") != (F.col("full_time_home") + F.col("full_time_away")))
        )
    )
).count()
record_check(
    "DQ-3",
    "Non-Null Keys & Finished Score Integrity",
    bad_match_rows == 0,
    f"bad_match_rows={bad_match_rows} across {s_matches.count()} Silver matches",
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# DQ-4: Cross-Layer Reconciliation (Silver -> Gold)
# ---------------------------------------------------------------------------
silver_agg = s_matches.filter(F.col("is_finished")).agg(
    F.count("match_id").alias("finished_matches"),
    F.coalesce(F.sum("total_goals"), F.lit(0)).alias("total_goals"),
).collect()[0]

gold_agg = g_leagues.agg(
    F.coalesce(F.sum("finished_matches"), F.lit(0)).alias("finished_matches"),
    F.coalesce(F.sum("total_goals"), F.lit(0)).alias("total_goals"),
).collect()[0]

rolling_rows = g_rolling.count()
expected_rolling_rows = int(silver_agg["finished_matches"]) * 2

recon_ok = (
    int(silver_agg["finished_matches"]) == int(gold_agg["finished_matches"])
    and int(silver_agg["total_goals"]) == int(gold_agg["total_goals"])
    and rolling_rows == expected_rolling_rows
    and int(silver_agg["finished_matches"]) > 0
)
record_check(
    "DQ-4",
    "Cross-Layer Reconciliation (Silver -> Gold)",
    recon_ok,
    (
        f"finished_matches(silver={silver_agg['finished_matches']}, gold={gold_agg['finished_matches']}), "
        f"total_goals(silver={silver_agg['total_goals']}, gold={gold_agg['total_goals']}), "
        f"rolling_rows={rolling_rows} (expected={expected_rolling_rows})"
    ),
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# DQ-5: Gold Rolling Window & Power Index Bounds + Rank Contiguity
# ---------------------------------------------------------------------------
invalid_rolling = g_rolling.filter(
    F.col("rolling_5_points").isNull()
    | (F.col("rolling_5_points") < 0)
    | (F.col("rolling_5_points") > 15)
    | (F.col("rolling_5_ppg") < 0.0)
    | (F.col("rolling_5_ppg") > 3.0)
).count()

invalid_power = g_power.filter(
    F.col("power_index").isNull()
    | (F.col("power_index") < 0.0)
    | (F.col("power_index") > 100.0)
    | F.col("european_power_rank").isNull()
).count()

standings_cnt = s_standings.count()
power_cnt = g_power.count()
rank_bounds = g_power.agg(
    F.min("european_power_rank").alias("min_rank"),
    F.max("european_power_rank").alias("max_rank"),
    F.countDistinct("european_power_rank").alias("distinct_ranks"),
).collect()[0]

bounds_ok = (
    invalid_rolling == 0
    and invalid_power == 0
    and power_cnt == standings_cnt
    and power_cnt > 0
    and int(rank_bounds["min_rank"]) == 1
    and int(rank_bounds["max_rank"]) == power_cnt
    and int(rank_bounds["distinct_ranks"]) == power_cnt
)
record_check(
    "DQ-5",
    "Gold Rolling & Power Index Bounds",
    bounds_ok,
    (
        f"invalid_rolling={invalid_rolling}, invalid_power={invalid_power}, "
        f"clubs(power={power_cnt}, standings={standings_cnt}), "
        f"ranks=1..{rank_bounds['max_rank']} (distinct={rank_bounds['distinct_ranks']})"
    ),
)

# COMMAND ----------

# Persist DQ audit log to Gold Delta table
audit_schema = StructType([
    StructField("check_id", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("passed", BooleanType(), False),
    StructField("details", StringType(), False),
])

audit_table = f"{CATALOG}.gold.dq_audit_log"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {audit_table} (
        check_id STRING NOT NULL,
        check_name STRING NOT NULL,
        passed BOOLEAN NOT NULL,
        details STRING NOT NULL,
        checked_at TIMESTAMP NOT NULL
    )
    USING DELTA
""")

audit_df = (
    spark.createDataFrame(results, schema=audit_schema)
    .withColumn("checked_at", F.to_timestamp(F.lit(run_ts_iso)))
)
audit_df.write.format("delta").mode("append").saveAsTable(audit_table)

# Fail loud if any DQ check failed
failures = [r for r in results if not r[2]]
if failures:
    summary = "; ".join(f"{cid} ({name}): {details}" for cid, name, _, details in failures)
    raise RuntimeError(f"DATA QUALITY FAILURE — {len(failures)}/{len(results)} checks failed: {summary}")

print(f"ALL {len(results)}/{len(results)} DATA QUALITY ASSERTIONS PASSED!")
