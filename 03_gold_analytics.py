# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Analytics (Rolling 5-Match Form, League KPIs & European Power Rankings)
# MAGIC
# MAGIC Builds curated, analytics-ready Gold Delta tables with Liquid Clustering:
# MAGIC 1. `soccer_media.gold.team_rolling_form` — Team-match grain with PySpark rolling 5-match windows
# MAGIC 2. `soccer_media.gold.league_kpis` — Editorial & broadcast KPIs across Europe's Top 5 Leagues
# MAGIC 3. `soccer_media.gold.club_power_rankings` — Cross-league Media Power Index (0–100) & momentum tiers

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("catalog", "soccer_media", "Unity Catalog Name")
CATALOG = dbutils.widgets.get("catalog").strip() or "soccer_media"

print(f"Starting Gold analytics build | catalog={CATALOG}")

matches_df = spark.table(f"{CATALOG}.silver.matches")
teams_df = spark.table(f"{CATALOG}.silver.teams")
standings_df = spark.table(f"{CATALOG}.silver.standings")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 1. GOLD TEAM ROLLING FORM — Rolling 5-match PySpark Window functions
# ---------------------------------------------------------------------------
finished_matches = matches_df.filter(
    F.col("is_finished") & F.col("full_time_home").isNotNull() & F.col("full_time_away").isNotNull()
)

home_perspective = finished_matches.select(
    F.col("match_id"),
    F.col("league_code"),
    F.col("league_name"),
    F.col("country_name"),
    F.col("season_id"),
    F.col("season_label"),
    F.col("matchday"),
    F.col("match_utc_ts"),
    F.col("match_date"),
    F.col("home_team_id").alias("team_id"),
    F.col("home_team_name").alias("team_name"),
    F.col("home_team_short").alias("team_short"),
    F.col("home_team_tla").alias("team_tla"),
    F.col("away_team_id").alias("opponent_team_id"),
    F.col("away_team_short").alias("opponent_team_short"),
    F.lit(True).alias("is_home"),
    F.col("full_time_home").alias("goals_for"),
    F.col("full_time_away").alias("goals_against"),
)

away_perspective = finished_matches.select(
    F.col("match_id"),
    F.col("league_code"),
    F.col("league_name"),
    F.col("country_name"),
    F.col("season_id"),
    F.col("season_label"),
    F.col("matchday"),
    F.col("match_utc_ts"),
    F.col("match_date"),
    F.col("away_team_id").alias("team_id"),
    F.col("away_team_name").alias("team_name"),
    F.col("away_team_short").alias("team_short"),
    F.col("away_team_tla").alias("team_tla"),
    F.col("home_team_id").alias("opponent_team_id"),
    F.col("home_team_short").alias("opponent_team_short"),
    F.lit(False).alias("is_home"),
    F.col("full_time_away").alias("goals_for"),
    F.col("full_time_home").alias("goals_against"),
)

team_matches = (
    home_perspective.unionByName(away_perspective)
    .withColumn("goal_diff", F.col("goals_for") - F.col("goals_against"))
    .withColumn(
        "match_points",
        F.when(F.col("goals_for") > F.col("goals_against"), F.lit(3))
        .when(F.col("goals_for") == F.col("goals_against"), F.lit(1))
        .otherwise(F.lit(0)),
    )
    .withColumn(
        "match_result",
        F.when(F.col("goals_for") > F.col("goals_against"), F.lit("W"))
        .when(F.col("goals_for") == F.col("goals_against"), F.lit("D"))
        .otherwise(F.lit("L")),
    )
    .withColumn("is_win", F.when(F.col("match_result") == "W", F.lit(1)).otherwise(F.lit(0)))
    .withColumn("is_clean_sheet", F.when(F.col("goals_against") == 0, F.lit(1)).otherwise(F.lit(0)))
)

w_ordered = Window.partitionBy("league_code", "season_id", "team_id").orderBy("match_utc_ts", "match_id")
w_rolling_5 = w_ordered.rowsBetween(-4, 0)
w_cumulative = w_ordered.rowsBetween(Window.unboundedPreceding, 0)
w_latest = Window.partitionBy("league_code", "season_id", "team_id").orderBy(
    F.col("match_utc_ts").desc(), F.col("match_id").desc()
)

team_rolling_form_df = (
    team_matches
    .withColumn("team_match_seq", F.row_number().over(w_ordered))
    .withColumn("rolling_5_matches", F.count("match_id").over(w_rolling_5))
    .withColumn("rolling_5_points", F.sum("match_points").over(w_rolling_5))
    .withColumn("rolling_5_ppg", F.round(F.avg("match_points").over(w_rolling_5), 3))
    .withColumn("rolling_5_goals_for", F.sum("goals_for").over(w_rolling_5))
    .withColumn("rolling_5_goals_against", F.sum("goals_against").over(w_rolling_5))
    .withColumn("rolling_5_goal_diff", F.sum("goal_diff").over(w_rolling_5))
    .withColumn("rolling_5_wins", F.sum("is_win").over(w_rolling_5))
    .withColumn("rolling_5_clean_sheets", F.sum("is_clean_sheet").over(w_rolling_5))
    .withColumn("rolling_5_form_str", F.array_join(F.collect_list("match_result").over(w_rolling_5), "-"))
    .withColumn("cumulative_points", F.sum("match_points").over(w_cumulative))
    .withColumn("cumulative_goal_diff", F.sum("goal_diff").over(w_cumulative))
    .withColumn("is_latest_match", F.row_number().over(w_latest) == 1)
    .withColumn("gold_updated_at", F.current_timestamp())
)

gold_rolling_table = f"{CATALOG}.gold.team_rolling_form"
(
    team_rolling_form_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .clusterBy("league_code", "match_date")
    .saveAsTable(gold_rolling_table)
)
spark.sql(f"OPTIMIZE {gold_rolling_table}")
print(f"Wrote {gold_rolling_table} | rows={spark.table(gold_rolling_table).count()}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 2. GOLD LEAGUE KPIs — Broadcast & Editorial Summary across Top 5 Leagues
# ---------------------------------------------------------------------------
league_leaders = (
    standings_df
    .filter(F.col("position") == 1)
    .select(
        "league_code",
        F.col("team_short").alias("top_club_name"),
        F.col("points").alias("top_club_points"),
        F.col("goal_difference").alias("top_club_gd"),
    )
)

league_club_counts = standings_df.groupBy("league_code").agg(F.countDistinct("team_id").alias("total_clubs"))

league_kpis_df = (
    matches_df
    .groupBy("league_code", "league_name", "country_name", "season_label")
    .agg(
        F.count("match_id").alias("scheduled_matches"),
        F.sum(F.when(F.col("is_finished"), 1).otherwise(0)).alias("finished_matches"),
        F.sum(F.when(F.col("is_finished"), F.col("total_goals")).otherwise(0)).alias("total_goals"),
        F.sum(F.when(F.col("is_finished") & (F.col("score_winner") == "HOME_TEAM"), 1).otherwise(0)).alias("home_wins"),
        F.sum(F.when(F.col("is_finished") & (F.col("score_winner") == "DRAW"), 1).otherwise(0)).alias("draws"),
        F.sum(F.when(F.col("is_finished") & (F.col("score_winner") == "AWAY_TEAM"), 1).otherwise(0)).alias("away_wins"),
        F.sum(F.when(F.col("is_finished") & F.col("is_high_scoring"), 1).otherwise(0)).alias("high_scoring_matches"),
        F.sum(F.when(F.col("is_finished") & F.col("is_both_teams_scored"), 1).otherwise(0)).alias("btts_matches"),
        F.sum(
            F.when(
                F.col("is_finished") & ((F.col("full_time_home") == 0) | (F.col("full_time_away") == 0)),
                1,
            ).otherwise(0)
        ).alias("clean_sheet_matches"),
    )
    .join(league_club_counts, on="league_code", how="left")
    .join(league_leaders, on="league_code", how="left")
    .withColumn(
        "completion_pct",
        F.round(
            F.when(F.col("scheduled_matches") > 0, F.col("finished_matches") / F.col("scheduled_matches")).otherwise(0.0),
            4,
        ),
    )
    .withColumn(
        "avg_goals_per_match",
        F.round(F.when(F.col("finished_matches") > 0, F.col("total_goals") / F.col("finished_matches")).otherwise(0.0), 3),
    )
    .withColumn(
        "home_win_rate",
        F.round(F.when(F.col("finished_matches") > 0, F.col("home_wins") / F.col("finished_matches")).otherwise(0.0), 4),
    )
    .withColumn(
        "draw_rate",
        F.round(F.when(F.col("finished_matches") > 0, F.col("draws") / F.col("finished_matches")).otherwise(0.0), 4),
    )
    .withColumn(
        "away_win_rate",
        F.round(F.when(F.col("finished_matches") > 0, F.col("away_wins") / F.col("finished_matches")).otherwise(0.0), 4),
    )
    .withColumn(
        "high_scoring_match_rate",
        F.round(
            F.when(F.col("finished_matches") > 0, F.col("high_scoring_matches") / F.col("finished_matches")).otherwise(0.0),
            4,
        ),
    )
    .withColumn(
        "btts_rate",
        F.round(F.when(F.col("finished_matches") > 0, F.col("btts_matches") / F.col("finished_matches")).otherwise(0.0), 4),
    )
    .withColumn(
        "clean_sheet_rate",
        F.round(
            F.when(F.col("finished_matches") > 0, F.col("clean_sheet_matches") / F.col("finished_matches")).otherwise(0.0),
            4,
        ),
    )
    .withColumn("gold_updated_at", F.current_timestamp())
)

gold_league_kpis_table = f"{CATALOG}.gold.league_kpis"
(
    league_kpis_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .clusterBy("league_code")
    .saveAsTable(gold_league_kpis_table)
)
spark.sql(f"OPTIMIZE {gold_league_kpis_table}")
print(f"Wrote {gold_league_kpis_table} | rows={spark.table(gold_league_kpis_table).count()}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# 3. GOLD CLUB POWER RANKINGS — Cross-League Media Power Index (0–100)
# ---------------------------------------------------------------------------
latest_form = (
    spark.table(gold_rolling_table)
    .filter(F.col("is_latest_match"))
    .select(
        "league_code",
        "team_id",
        F.col("match_date").alias("last_match_date"),
        "rolling_5_matches",
        "rolling_5_points",
        "rolling_5_ppg",
        "rolling_5_goals_for",
        "rolling_5_goals_against",
        "rolling_5_goal_diff",
        "rolling_5_wins",
        "rolling_5_clean_sheets",
        "rolling_5_form_str",
    )
)

team_meta = teams_df.select("team_id", "coach_name", "venue", "founded_year", "squad_size")

gd_per_game_expr = F.when(
    F.col("played_games") > 0, F.col("goal_difference") / F.col("played_games")
).otherwise(0.0)

# Normalize GD/game from [-2.5, +2.5] -> [0, 1] and combine with season PPG (50%) + rolling-5 PPG (30%)
normalized_gd_expr = F.greatest(F.lit(0.0), F.least(F.lit(1.0), (gd_per_game_expr + F.lit(2.5)) / F.lit(5.0)))
raw_power_index = (
    (F.col("points_per_game") / F.lit(3.0)) * F.lit(50.0)
    + (F.coalesce(F.col("rolling_5_ppg"), F.col("points_per_game")) / F.lit(3.0)) * F.lit(30.0)
    + normalized_gd_expr * F.lit(20.0)
)

w_power_rank = Window.orderBy(
    F.col("power_index").desc(),
    F.col("points_per_game").desc(),
    F.col("goal_difference").desc(),
    F.col("goals_for").desc(),
    F.col("team_id").asc(),
)

club_power_rankings_df = (
    standings_df
    .join(team_meta, on="team_id", how="left")
    .join(latest_form, on=["league_code", "team_id"], how="left")
    .withColumn("gd_per_game", F.round(gd_per_game_expr, 3))
    .withColumn("power_index", F.round(F.greatest(F.lit(0.0), F.least(F.lit(100.0), raw_power_index)), 2))
    .withColumn(
        "momentum_delta",
        F.round(F.coalesce(F.col("rolling_5_ppg"), F.col("points_per_game")) - F.col("points_per_game"), 3),
    )
    .withColumn(
        "form_tier",
        F.when((F.col("power_index") >= 72.0) & (F.col("position") <= 4), F.lit("Title Contender"))
        .when(F.col("momentum_delta") >= 0.35, F.lit("Surging"))
        .when((F.col("power_index") < 42.0) | (F.col("momentum_delta") <= -0.45), F.lit("Under Pressure"))
        .otherwise(F.lit("Steady")),
    )
    .withColumn("european_power_rank", F.row_number().over(w_power_rank))
    .select(
        "european_power_rank",
        F.col("position").alias("league_position"),
        "league_code",
        "league_name",
        "country_name",
        "season_label",
        "team_id",
        "team_name",
        "team_short",
        "team_tla",
        "coach_name",
        "venue",
        "founded_year",
        "squad_size",
        "played_games",
        "won",
        "draw",
        "lost",
        "points",
        "goals_for",
        "goals_against",
        "goal_difference",
        F.col("points_per_game").alias("season_ppg"),
        "win_rate",
        F.col("goals_for_per_game").alias("goals_per_game"),
        F.col("goals_against_per_game").alias("goals_conceded_per_game"),
        "gd_per_game",
        "last_match_date",
        "rolling_5_matches",
        "rolling_5_points",
        "rolling_5_ppg",
        "rolling_5_goals_for",
        "rolling_5_goals_against",
        "rolling_5_goal_diff",
        "rolling_5_wins",
        "rolling_5_clean_sheets",
        "rolling_5_form_str",
        "momentum_delta",
        "power_index",
        "form_tier",
        F.current_timestamp().alias("gold_updated_at"),
    )
)

gold_power_table = f"{CATALOG}.gold.club_power_rankings"
(
    club_power_rankings_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .clusterBy("european_power_rank", "league_code")
    .saveAsTable(gold_power_table)
)
spark.sql(f"OPTIMIZE {gold_power_table}")
print(f"Wrote {gold_power_table} | rows={spark.table(gold_power_table).count()}")
