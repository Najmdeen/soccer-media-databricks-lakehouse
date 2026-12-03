# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Cleaning (PySpark JSON Flattening, Deduplication & Delta `MERGE INTO`)
# MAGIC
# MAGIC Parses raw JSON payloads from `soccer_media.bronze.*`, enforces strict typing,
# MAGIC deduplicates to the latest snapshot per natural key, and upserts idempotently
# MAGIC via **Delta Lake `MERGE INTO`** into Liquid-Clustered Silver tables:
# MAGIC - `soccer_media.silver.matches`
# MAGIC - `soccer_media.silver.teams`
# MAGIC - `soccer_media.silver.standings`

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "soccer_media", "Unity Catalog Name")
CATALOG = dbutils.widgets.get("catalog").strip() or "soccer_media"

print(f"Starting Silver cleaning | catalog={CATALOG}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 1. SILVER MATCHES — Flatten JSON, deduplicate on match_id, Delta MERGE INTO
# ---------------------------------------------------------------------------
match_json_schema = StructType([
    StructField("id", IntegerType()),
    StructField("utcDate", StringType()),
    StructField("status", StringType()),
    StructField("matchday", IntegerType()),
    StructField("stage", StringType()),
    StructField("group", StringType()),
    StructField("lastUpdated", StringType()),
    StructField("area", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("code", StringType()),
    ])),
    StructField("competition", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("code", StringType()),
    ])),
    StructField("season", StructType([
        StructField("id", IntegerType()),
        StructField("startDate", StringType()),
        StructField("endDate", StringType()),
        StructField("currentMatchday", IntegerType()),
    ])),
    StructField("homeTeam", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("shortName", StringType()),
        StructField("tla", StringType()),
        StructField("crest", StringType()),
    ])),
    StructField("awayTeam", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("shortName", StringType()),
        StructField("tla", StringType()),
        StructField("crest", StringType()),
    ])),
    StructField("score", StructType([
        StructField("winner", StringType()),
        StructField("duration", StringType()),
        StructField("fullTime", StructType([
            StructField("home", IntegerType()),
            StructField("away", IntegerType()),
        ])),
        StructField("halfTime", StructType([
            StructField("home", IntegerType()),
            StructField("away", IntegerType()),
        ])),
    ])),
    StructField("referees", ArrayType(StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("type", StringType()),
        StructField("nationality", StringType()),
    ]))),
])

bronze_matches_df = spark.table(f"{CATALOG}.bronze.matches_raw")

matches_parsed_df = (
    bronze_matches_df
    .withColumn("p", F.from_json("raw_json", match_json_schema))
    .select(
        F.col("p.id").cast("bigint").alias("match_id"),
        F.col("league_code"),
        F.coalesce(F.col("p.competition.name"), F.col("league_name")).alias("league_name"),
        F.col("p.area.name").alias("country_name"),
        F.coalesce(F.col("p.season.id"), F.col("season_id")).alias("season_id"),
        F.concat(
            F.substring("p.season.startDate", 1, 4),
            F.lit("-"),
            F.substring("p.season.endDate", 3, 2),
        ).alias("season_label"),
        F.col("p.matchday").alias("matchday"),
        F.col("p.stage").alias("stage"),
        F.col("p.status").alias("match_status"),
        F.to_timestamp("p.utcDate").alias("match_utc_ts"),
        F.to_date(F.to_timestamp("p.utcDate")).alias("match_date"),
        F.col("p.homeTeam.id").alias("home_team_id"),
        F.col("p.homeTeam.name").alias("home_team_name"),
        F.coalesce(F.col("p.homeTeam.shortName"), F.col("p.homeTeam.name")).alias("home_team_short"),
        F.col("p.homeTeam.tla").alias("home_team_tla"),
        F.col("p.awayTeam.id").alias("away_team_id"),
        F.col("p.awayTeam.name").alias("away_team_name"),
        F.coalesce(F.col("p.awayTeam.shortName"), F.col("p.awayTeam.name")).alias("away_team_short"),
        F.col("p.awayTeam.tla").alias("away_team_tla"),
        F.col("p.score.winner").alias("score_winner"),
        F.col("p.score.duration").alias("score_duration"),
        F.col("p.score.fullTime.home").alias("full_time_home"),
        F.col("p.score.fullTime.away").alias("full_time_away"),
        F.col("p.score.halfTime.home").alias("half_time_home"),
        F.col("p.score.halfTime.away").alias("half_time_away"),
        F.try_element_at(F.col("p.referees.name"), F.lit(1)).alias("referee_name"),
        F.to_timestamp("p.lastUpdated").alias("last_updated_ts"),
        F.col("ingested_at"),
    )
    .filter(F.col("match_id").isNotNull())
)

w_match_dedup = Window.partitionBy("match_id").orderBy(
    F.col("ingested_at").desc(),
    F.col("last_updated_ts").desc_nulls_last(),
)

silver_matches_staged = (
    matches_parsed_df
    .withColumn("_rn", F.row_number().over(w_match_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "ingested_at")
    .withColumn("is_finished", F.col("match_status") == F.lit("FINISHED"))
    .withColumn(
        "total_goals",
        F.when(
            F.col("is_finished") & F.col("full_time_home").isNotNull() & F.col("full_time_away").isNotNull(),
            F.col("full_time_home") + F.col("full_time_away"),
        ),
    )
    .withColumn(
        "goal_diff_home",
        F.when(
            F.col("is_finished") & F.col("full_time_home").isNotNull() & F.col("full_time_away").isNotNull(),
            F.col("full_time_home") - F.col("full_time_away"),
        ),
    )
    .withColumn("is_high_scoring", F.when(F.col("is_finished"), F.col("total_goals") >= 3))
    .withColumn(
        "is_both_teams_scored",
        F.when(F.col("is_finished"), (F.col("full_time_home") > 0) & (F.col("full_time_away") > 0)),
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)

silver_matches_table = f"{CATALOG}.silver.matches"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_matches_table} (
        match_id BIGINT NOT NULL,
        league_code STRING NOT NULL,
        league_name STRING,
        country_name STRING,
        season_id INT,
        season_label STRING,
        matchday INT,
        stage STRING,
        match_status STRING,
        match_utc_ts TIMESTAMP,
        match_date DATE,
        home_team_id INT,
        home_team_name STRING,
        home_team_short STRING,
        home_team_tla STRING,
        away_team_id INT,
        away_team_name STRING,
        away_team_short STRING,
        away_team_tla STRING,
        score_winner STRING,
        score_duration STRING,
        full_time_home INT,
        full_time_away INT,
        half_time_home INT,
        half_time_away INT,
        referee_name STRING,
        last_updated_ts TIMESTAMP,
        is_finished BOOLEAN,
        total_goals INT,
        goal_diff_home INT,
        is_high_scoring BOOLEAN,
        is_both_teams_scored BOOLEAN,
        silver_updated_at TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (league_code, match_date)
""")

silver_matches_staged.createOrReplaceTempView("v_silver_matches_staged")
spark.sql(f"""
    MERGE INTO {silver_matches_table} AS target
    USING v_silver_matches_staged AS source
    ON target.match_id = source.match_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"OPTIMIZE {silver_matches_table}")
print(f"Merged {silver_matches_table} | total rows={spark.table(silver_matches_table).count()}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 2. SILVER TEAMS — Flatten JSON, deduplicate on team_id, Delta MERGE INTO
# ---------------------------------------------------------------------------
team_json_schema = StructType([
    StructField("id", IntegerType()),
    StructField("name", StringType()),
    StructField("shortName", StringType()),
    StructField("tla", StringType()),
    StructField("crest", StringType()),
    StructField("founded", IntegerType()),
    StructField("venue", StringType()),
    StructField("clubColors", StringType()),
    StructField("website", StringType()),
    StructField("lastUpdated", StringType()),
    StructField("area", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("code", StringType()),
    ])),
    StructField("coach", StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("nationality", StringType()),
    ])),
    StructField("squad", ArrayType(StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("position", StringType()),
    ]))),
])

bronze_teams_df = spark.table(f"{CATALOG}.bronze.teams_raw")

w_team_dedup = Window.partitionBy("team_id").orderBy(
    F.col("ingested_at").desc(),
    F.col("last_updated_ts").desc_nulls_last(),
)

silver_teams_staged = (
    bronze_teams_df
    .withColumn("p", F.from_json("raw_json", team_json_schema))
    .select(
        F.col("p.id").alias("team_id"),
        F.col("league_code"),
        F.col("league_name"),
        F.col("p.area.name").alias("country_name"),
        F.col("p.name").alias("team_name"),
        F.coalesce(F.col("p.shortName"), F.col("p.name")).alias("short_name"),
        F.col("p.tla").alias("tla"),
        F.col("p.crest").alias("crest_url"),
        F.col("p.founded").alias("founded_year"),
        F.col("p.venue").alias("venue"),
        F.col("p.clubColors").alias("club_colors"),
        F.col("p.website").alias("website"),
        F.col("p.coach.name").alias("coach_name"),
        F.col("p.coach.nationality").alias("coach_nationality"),
        F.when(F.col("p.squad").isNotNull(), F.size("p.squad")).otherwise(F.lit(0)).alias("squad_size"),
        F.to_timestamp("p.lastUpdated").alias("last_updated_ts"),
        F.col("ingested_at"),
    )
    .filter(F.col("team_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w_team_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "ingested_at")
    .withColumn("silver_updated_at", F.current_timestamp())
)

silver_teams_table = f"{CATALOG}.silver.teams"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_teams_table} (
        team_id INT NOT NULL,
        league_code STRING NOT NULL,
        league_name STRING,
        country_name STRING,
        team_name STRING,
        short_name STRING,
        tla STRING,
        crest_url STRING,
        founded_year INT,
        venue STRING,
        club_colors STRING,
        website STRING,
        coach_name STRING,
        coach_nationality STRING,
        squad_size INT,
        last_updated_ts TIMESTAMP,
        silver_updated_at TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (league_code, team_id)
""")

silver_teams_staged.createOrReplaceTempView("v_silver_teams_staged")
spark.sql(f"""
    MERGE INTO {silver_teams_table} AS target
    USING v_silver_teams_staged AS source
    ON target.team_id = source.team_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"OPTIMIZE {silver_teams_table}")
print(f"Merged {silver_teams_table} | total rows={spark.table(silver_teams_table).count()}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 3. SILVER STANDINGS — Flatten JSON, deduplicate on (league_code, season_id, team_id), MERGE
# ---------------------------------------------------------------------------
standing_json_schema = StructType([
    StructField("area", StructType([
        StructField("name", StringType()),
        StructField("code", StringType()),
    ])),
    StructField("competition", StructType([
        StructField("name", StringType()),
        StructField("code", StringType()),
    ])),
    StructField("season", StructType([
        StructField("id", IntegerType()),
        StructField("startDate", StringType()),
        StructField("endDate", StringType()),
        StructField("currentMatchday", IntegerType()),
    ])),
    StructField("standing", StructType([
        StructField("position", IntegerType()),
        StructField("playedGames", IntegerType()),
        StructField("won", IntegerType()),
        StructField("draw", IntegerType()),
        StructField("lost", IntegerType()),
        StructField("points", IntegerType()),
        StructField("goalsFor", IntegerType()),
        StructField("goalsAgainst", IntegerType()),
        StructField("goalDifference", IntegerType()),
        StructField("team", StructType([
            StructField("id", IntegerType()),
            StructField("name", StringType()),
            StructField("shortName", StringType()),
            StructField("tla", StringType()),
            StructField("crest", StringType()),
        ])),
    ])),
])

bronze_standings_df = spark.table(f"{CATALOG}.bronze.standings_raw")

w_standings_dedup = Window.partitionBy("league_code", "season_id", "team_id").orderBy(
    F.col("ingested_at").desc()
)

silver_standings_staged = (
    bronze_standings_df
    .withColumn("p", F.from_json("raw_json", standing_json_schema))
    .select(
        F.col("league_code"),
        F.coalesce(F.col("p.competition.name"), F.col("league_name")).alias("league_name"),
        F.col("p.area.name").alias("country_name"),
        F.coalesce(F.col("p.season.id"), F.col("season_id")).alias("season_id"),
        F.concat(
            F.substring("p.season.startDate", 1, 4),
            F.lit("-"),
            F.substring("p.season.endDate", 3, 2),
        ).alias("season_label"),
        F.col("p.season.currentMatchday").alias("current_matchday"),
        F.col("p.standing.position").alias("position"),
        F.col("p.standing.team.id").alias("team_id"),
        F.col("p.standing.team.name").alias("team_name"),
        F.coalesce(F.col("p.standing.team.shortName"), F.col("p.standing.team.name")).alias("team_short"),
        F.col("p.standing.team.tla").alias("team_tla"),
        F.col("p.standing.playedGames").alias("played_games"),
        F.col("p.standing.won").alias("won"),
        F.col("p.standing.draw").alias("draw"),
        F.col("p.standing.lost").alias("lost"),
        F.col("p.standing.points").alias("points"),
        F.col("p.standing.goalsFor").alias("goals_for"),
        F.col("p.standing.goalsAgainst").alias("goals_against"),
        F.col("p.standing.goalDifference").alias("goal_difference"),
        F.col("ingested_at"),
    )
    .filter(F.col("team_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w_standings_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "ingested_at")
    .withColumn(
        "points_per_game",
        F.round(F.when(F.col("played_games") > 0, F.col("points") / F.col("played_games")).otherwise(0.0), 3),
    )
    .withColumn(
        "win_rate",
        F.round(F.when(F.col("played_games") > 0, F.col("won") / F.col("played_games")).otherwise(0.0), 4),
    )
    .withColumn(
        "goals_for_per_game",
        F.round(F.when(F.col("played_games") > 0, F.col("goals_for") / F.col("played_games")).otherwise(0.0), 3),
    )
    .withColumn(
        "goals_against_per_game",
        F.round(F.when(F.col("played_games") > 0, F.col("goals_against") / F.col("played_games")).otherwise(0.0), 3),
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)

silver_standings_table = f"{CATALOG}.silver.standings"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_standings_table} (
        league_code STRING NOT NULL,
        league_name STRING,
        country_name STRING,
        season_id INT NOT NULL,
        season_label STRING,
        current_matchday INT,
        position INT,
        team_id INT NOT NULL,
        team_name STRING,
        team_short STRING,
        team_tla STRING,
        played_games INT,
        won INT,
        draw INT,
        lost INT,
        points INT,
        goals_for INT,
        goals_against INT,
        goal_difference INT,
        points_per_game DOUBLE,
        win_rate DOUBLE,
        goals_for_per_game DOUBLE,
        goals_against_per_game DOUBLE,
        silver_updated_at TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (league_code, position)
""")

silver_standings_staged.createOrReplaceTempView("v_silver_standings_staged")
spark.sql(f"""
    MERGE INTO {silver_standings_table} AS target
    USING v_silver_standings_staged AS source
    ON target.league_code = source.league_code
       AND target.season_id = source.season_id
       AND target.team_id = source.team_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"OPTIMIZE {silver_standings_table}")
print(f"Merged {silver_standings_table} | total rows={spark.table(silver_standings_table).count()}")
