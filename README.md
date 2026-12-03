# Soccer Media Insights — Databricks PySpark & Delta Lakehouse

An end-to-end **\$0 Databricks Free Edition** Medallion Lakehouse (`Bronze → Silver → Gold → DQ → Serverless Workflow → AI/BI Dashboard`) ingesting live match, club, and standings data across **Europe's Top 5 Football Leagues** (`PL`, `PD`, `BL1`, `SA`, `FL1`) from the [`football-data.org` API v4](https://www.football-data.org/documentation/api) using **PySpark**, **Unity Catalog Volumes**, **Delta Lake (`MERGE INTO` + Liquid Clustering)**, **Serverless Workflows**, and **Databricks AI/BI Dashboards**.

---

## Architecture & Medallion DAG

```mermaid
flowchart LR
    API["football-data.org API v4\n(PL · PD · BL1 · SA · FL1\nRate-limited: 10 req/min)"]
    VOL["Unity Catalog Volume\n/Volumes/soccer_media/bronze/\nraw_football_data/"]
    B["01_bronze_ingestion.py\nBronze Delta (Liquid Clustered)\nmatches_raw · teams_raw · standings_raw"]
    S["02_silver_cleaning.py\nSilver Delta (MERGE INTO + OPTIMIZE)\nmatches · teams · standings"]
    G["03_gold_analytics.py\nGold Delta (Liquid Clustered)\nteam_rolling_form · league_kpis\nclub_power_rankings"]
    DQ["04_dq_checks.py\n5 Fail-Loud PySpark Assertions\ngold.dq_audit_log"]
    BI["Databricks AI/BI Dashboard\nTop 5 Leagues KPIs, Rolling Form\n& European Power Rankings"]

    API --> VOL --> B --> S --> G --> DQ --> BI
```

### Engineering Highlights
- **Zero-Cost Serverless Compute:** All 4 workflow tasks run on Databricks Free Edition Serverless Compute (`PERFORMANCE_OPTIMIZED`), with Unity Catalog governance (`soccer_media` catalog across `bronze`, `silver`, `gold`).
- **Rate-Limit-Safe Ingestion:** Respects the `football-data.org` free tier (10 requests/minute) using `X-Requests-Available-Minute` header guards, 6.5s request pacing, and exponential backoff on HTTP 429/5xx. Raw JSON snapshots are archived in a Unity Catalog Volume before landing in Bronze Delta tables.
- **Idempotent Silver Upserts & Liquid Clustering:** PySpark `from_json` flattening with ANSI-safe `try_element_at`, Window-based deduplication, and `MERGE INTO` against Liquid-Clustered (`CLUSTER BY`) Delta tables followed by `OPTIMIZE`.
- **Window-Function Gold Analytics:** Team-match unpivoting with PySpark rolling 5-match windows (`rowsBetween(-4, 0)`), league scoring intensity KPIs, and a cross-league **Media Power Index (0–100)** (`50% Season PPG + 30% Rolling 5-Match PPG + 20% Normalized GD/Game`).
- **Fail-Loud Data Quality Gate:** 5 PySpark assertions validate league completeness, primary-key uniqueness, score integrity, Silver-to-Gold reconciliation, and rolling/index bounds before recording an audit trail to `soccer_media.gold.dq_audit_log`.
- **Zero Hardcoded Secrets:** `FOOTBALL_DATA_API_KEY` is never committed to Git or embedded in notebooks — it is passed strictly via Databricks notebook widget (`football_data_api_key`) during development and as a Workflow Job Parameter at runtime.

---

## Verified Pipeline Metrics (2026–27 Season Snapshot)

Verified directly against Unity Catalog `soccer_media` after Serverless Workflow run **`652852861234606`** (`3m 53s` end-to-end across all 4 tasks):

### Medallion Table Counts
| Layer | Table | Clustering Columns | Verified Rows | Notes |
| :--- | :--- | :--- | ---: | :--- |
| **Bronze** | `soccer_media.bronze.matches_raw` | `(league_code, ingested_date)` | 3,504 | Append-only raw JSON snapshots (2 runs) |
| **Bronze** | `soccer_media.bronze.teams_raw` | `(league_code, ingested_date)` | 192 | Raw club + squad + coach payloads |
| **Bronze** | `soccer_media.bronze.standings_raw` | `(league_code, ingested_date)` | 192 | Raw `TOTAL` league table payloads |
| **Silver** | `soccer_media.silver.matches` | `(league_code, match_date)` | 1,752 | Deduplicated via `MERGE INTO` (`608` finished) |
| **Silver** | `soccer_media.silver.teams` | `(league_code, team_id)` | 96 | Europe's Top 5 league clubs |
| **Silver** | `soccer_media.silver.standings` | `(league_code, position)` | 96 | Current 2026–27 standings per club |
| **Gold** | `soccer_media.gold.team_rolling_form` | `(league_code, match_date)` | 1,216 | `2 × 608` team-match rolling 5-match rows |
| **Gold** | `soccer_media.gold.league_kpis` | `(league_code)` | 5 | Top-5 European league editorial KPIs |
| **Gold** | `soccer_media.gold.club_power_rankings` | `(european_power_rank, league_code)` | 96 | Cross-league Media Power Index & tiers |

### Top 5 European League KPIs (`soccer_media.gold.league_kpis`)
| League | Code | Clubs | Finished Matches | Total Goals | Avg Goals / Match | High-Scoring (3+) | BTTS % | Home Win % | Current Leader (Pts) |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **Bundesliga** | `BL1` | 18 | 99 | 343 | **3.47** | 69.7% | 58.6% | 48.5% | Dortmund (24) |
| **Serie A** | `SA` | 20 | 130 | 401 | **3.09** | 60.0% | 53.9% | 47.7% | Lazio (35) |
| **Ligue 1** | `FL1` | 18 | 108 | 325 | **3.01** | 56.5% | 60.2% | 45.4% | PSG (29) |
| **Primera Division** | `PD` | 20 | 141 | 415 | **2.94** | 56.7% | 57.5% | 41.1% | Barça (42) |
| **Premier League** | `PL` | 20 | 130 | 358 | **2.75** | 48.5% | 50.8% | 43.1% | Arsenal (30) |

### Top 10 European Club Power Rankings (`soccer_media.gold.club_power_rankings`)
| Rank | Club | League | Pos | GP | Pts | GD | Season PPG | Last 5 Form | Last 5 PPG | Power Index | Tier |
| ---: | :--- | :---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | :--- |
| 1 | **Barça** | `PD` | 1 | 15 | 42 | +41 | 2.80 | `W-W-W-W-W` | 3.00 | **96.67** | Title Contender |
| 2 | **Roma** | `SA` | 2 | 13 | 33 | +29 | 2.54 | `W-W-W-W-W` | 3.00 | **91.22** | Title Contender |
| 3 | **Lazio** | `SA` | 1 | 13 | 35 | +20 | 2.69 | `W-W-D-W-W` | 2.60 | **87.02** | Title Contender |
| 4 | **PSG** | `FL1` | 1 | 12 | 29 | +15 | 2.42 | `W-W-W-W-W` | 3.00 | **85.28** | Title Contender |
| 5 | **Real Madrid** | `PD` | 2 | 15 | 36 | +25 | 2.40 | `W-W-W-L-W` | 2.40 | **80.67** | Title Contender |
| 6 | **Milan** | `SA` | 4 | 13 | 30 | +15 | 2.31 | `L-W-W-W-W` | 2.40 | **77.08** | Title Contender |
| 7 | **Inter** | `SA` | 3 | 13 | 32 | +19 | 2.46 | `W-L-W-D-W` | 2.00 | **76.88** | Title Contender |
| 8 | **RB Leipzig** | `BL1` | 4 | 11 | 22 | +18 | 2.00 | `W-W-W-W-D` | 2.60 | **75.88** | Title Contender |
| 9 | **Como 1907** | `SA` | 5 | 13 | 29 | +13 | 2.23 | `W-W-L-W-W` | 2.40 | **75.18** | Steady |
| 10 | **Bayern** | `BL1` | 2 | 11 | 23 | +20 | 2.09 | `W-D-W-D-D` | 1.80 | **70.12** | Steady |

### Data Quality Audit (`04_dq_checks.py` — 5/5 PASSED)
| Check ID | Assertion | Status | Verified Result |
| :---: | :--- | :---: | :--- |
| `DQ-1` | Top-5 League Coverage Completeness | **PASS** | All 5 leagues (`BL1`, `FL1`, `PD`, `PL`, `SA`) present across Silver & Gold |
| `DQ-2` | Zero Duplicate Primary Keys (Silver) | **PASS** | `dup_matches=0`, `dup_teams=0`, `dup_standings=0` |
| `DQ-3` | Non-Null Keys & Finished Score Integrity | **PASS** | `0` invalid rows across `1,752` Silver matches |
| `DQ-4` | Cross-Layer Reconciliation (Silver → Gold) | **PASS** | `finished_matches=608`, `total_goals=1,842`, `rolling_rows=1,216` (`2 × 608`) |
| `DQ-5` | Gold Rolling & Power Index Bounds | **PASS** | `0` out-of-bounds rows; `96/96` clubs ranked contiguously `1..96` |

---

## Visual Proof

### 4-Task Databricks Serverless Workflow (`soccer_media_medallion_pipeline`)
![Databricks 4-Task Serverless Workflow DAG](images/workflow_dag.png)

### Databricks AI/BI Dashboard (`Soccer Media Insights — Europe Top 5 Leagues`)
![Databricks AI/BI Dashboard](images/soccer_dashboard.png)

---

## Repository Structure

```text
soccer-media-databricks-lakehouse/
├── images/
│   ├── workflow_dag.png          # Cropped 4-task Databricks Serverless Workflow run
│   └── soccer_dashboard.png      # Cropped Databricks AI/BI Dashboard
├── 00_setup_unity_catalog.sql    # Catalog, schemas, and Volume DDL
├── 01_bronze_ingestion.py        # Rate-limited REST ingestion -> Volume + Bronze Delta
├── 02_silver_cleaning.py         # PySpark JSON flattening, dedupe & Delta MERGE INTO
├── 03_gold_analytics.py          # Rolling 5-match windows, league KPIs & power rankings
├── 04_dq_checks.py               # 5 fail-loud PySpark Data Quality assertions
└── README.md                     # Portfolio README with verified metrics & Mermaid DAG
```

---

## Reproducing in Databricks Free Edition

1. **Clone into Databricks Git Folders:** Link this repo under `/Workspace/Users/<your-email>/soccer-media-databricks-lakehouse`.
2. **Provision Unity Catalog:** Run `00_setup_unity_catalog.sql` on your Serverless SQL Warehouse to create `soccer_media`, schemas `bronze`/`silver`/`gold`, and Volume `soccer_media.bronze.raw_football_data`.
3. **Create a 4-Task Serverless Workflow:** Chain `01_bronze_ingestion` → `02_silver_cleaning` → `03_gold_analytics` → `04_dq_checks` (all `ALL_SUCCESS`, Serverless compute) with Job Parameters:
   - `catalog`: `soccer_media`
   - `leagues`: `PL,PD,BL1,SA,FL1`
   - `football_data_api_key`: *(your personal free token from [football-data.org](https://www.football-data.org/documentation/api), supplied only at runtime)*
4. **Build / Refresh the AI/BI Dashboard:** Query `soccer_media.gold.league_kpis`, `soccer_media.gold.club_power_rankings`, and `soccer_media.gold.team_rolling_form` on the Serverless Starter Warehouse.
