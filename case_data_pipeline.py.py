"""
====================================================================
CODE SAMPLE: Prosecutorial Case Data — ETL & Analysis Pipeline
Oluwaferanmi (Nate) Bamikole | tobiloba334@gmail.com
====================================================================

CONTEXT:
This script demonstrates the type of ETL and analysis work I performed
at the Shelby County District Attorney's Office. It ingests raw case
filing data, cleans and validates it, runs SQL-style analysis using
pandas (simulating the SQL queries I wrote against a live database),
and produces summary outputs.

The dataset is synthetic but mirrors the structure of the real case
data I worked with: case filings, court outcomes, and processing
timelines across multiple divisions.

SKILLS DEMONSTRATED:
- ETL pipeline design (ingest → clean → transform → analyze → output)
- Data cleaning: dirty data detection, flagging, imputation
- Advanced SQL patterns in Python (window functions, subqueries, CTEs)
- Statistical analysis and bottleneck identification
- Clear, reproducible methodology with documented limitations
====================================================================
"""

import pandas as pd
import numpy as np
import sqlite3
import matplotlib.pyplot as plt
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings("ignore")


# ─────────────────────────────────────────────────────────────────
# SECTION 1: SYNTHETIC DATA GENERATION
# (In production this was replaced by a SQL connection to the
# DA's case management system)
# ─────────────────────────────────────────────────────────────────

np.random.seed(42)
N = 5000

DIVISIONS   = ["Violent Crimes", "Economic Crimes", "Narcotics", "Consumer Fraud", "Civil Rights"]
OUTCOMES    = ["Dismissed", "Plea Deal", "Conviction", "Acquittal", "Pending", None]
OUTCOME_W   = [0.20, 0.35, 0.25, 0.08, 0.10, 0.02]   # 2% missing — simulates dirty data

def random_dates(start="2022-01-01", end="2025-12-31", n=N):
    start_ts = pd.Timestamp(start).value // 10**9
    end_ts   = pd.Timestamp(end).value   // 10**9
    return pd.to_datetime(
        np.random.randint(start_ts, end_ts, n), unit="s"
    ).normalize()

filing_dates   = random_dates()
# Disposition lag: Economic Crimes takes longer (right-skewed)
division_flags = np.random.choice(DIVISIONS, N)
base_lag = np.where(
    division_flags == "Economic Crimes",
    np.random.exponential(180, N),
    np.random.exponential(90, N)
)
# Inject outliers to simulate data quality issues
base_lag[np.random.choice(N, 50, replace=False)] = np.random.choice([-5, 0, 999, 1500], 50)

raw_data = pd.DataFrame({
    "case_id":        [f"CASE-{str(i).zfill(5)}" for i in range(N)],
    "division":       division_flags,
    "filing_date":    filing_dates,
    "days_to_disp":   base_lag.astype(float),
    "outcome":        np.random.choice(OUTCOMES, N, p=OUTCOME_W),
    "assigned_atty":  np.random.choice([f"ATY-{i:03d}" for i in range(1, 41)], N),
    "victim_count":   np.random.poisson(1.5, N),
    "charges":        np.random.randint(1, 8, N),
    "prior_record":   np.random.choice([True, False], N, p=[0.35, 0.65]),
})

print("=" * 62)
print("  PROSECUTORIAL CASE DATA — ETL & ANALYSIS PIPELINE")
print("  Oluwaferanmi (Nate) Bamikole | OAG Code Sample")
print("=" * 62)
print(f"\n[1/5] Raw dataset loaded: {len(raw_data):,} records\n")


# ─────────────────────────────────────────────────────────────────
# SECTION 2: DATA CLEANING & DIRTY DATA DETECTION
# ─────────────────────────────────────────────────────────────────

def clean_case_data(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Cleans raw case records. Returns (clean_df, flagged_df).

    Dirty data rules:
      - days_to_disp < 0       → impossible (filing before disposition recorded)
      - days_to_disp > 730     → extreme outlier; flag for manual review
      - days_to_disp == 0      → same-day disposition; possible data entry error
      - outcome is null        → missing; impute as 'Unknown' and flag
      - victim_count < 0       → data entry error

    This mirrors the flagging functions I built at the DA's office.
    """
    flagged_rows = []

    # Flag rule 1: negative days
    mask_neg = df["days_to_disp"] < 0
    flagged_rows.append(df[mask_neg].assign(flag_reason="Negative days_to_disp — impossible value"))

    # Flag rule 2: extreme outliers
    mask_extreme = df["days_to_disp"] > 730
    flagged_rows.append(df[mask_extreme].assign(flag_reason="days_to_disp > 730 — possible data entry error"))

    # Flag rule 3: same-day (zero)
    mask_zero = df["days_to_disp"] == 0
    flagged_rows.append(df[mask_zero].assign(flag_reason="days_to_disp == 0 — same-day disposition, verify"))

    # Flag rule 4: missing outcomes
    mask_null_outcome = df["outcome"].isna()
    flagged_rows.append(df[mask_null_outcome].assign(flag_reason="outcome is NULL — missing data"))

    # Flag rule 5: impossible victim count
    mask_neg_victim = df["victim_count"] < 0
    flagged_rows.append(df[mask_neg_victim].assign(flag_reason="victim_count < 0 — data entry error"))

    flagged = pd.concat(flagged_rows).drop_duplicates(subset="case_id")

    # Clean: remove unfixable rows (negative days, extreme outliers)
    # Impute fixable rows (null outcome → 'Unknown')
    clean = df.copy()
    clean = clean[~mask_neg & ~mask_extreme]          # drop impossible values
    clean["outcome"] = clean["outcome"].fillna("Unknown")
    clean["days_to_disp"] = clean["days_to_disp"].clip(lower=0)

    return clean, flagged


clean_df, flagged_df = clean_case_data(raw_data)

print(f"[2/5] Data Cleaning Complete")
print(f"      Raw records:     {len(raw_data):,}")
print(f"      Flagged records: {len(flagged_df):,}  ({len(flagged_df)/len(raw_data)*100:.1f}%)")
print(f"      Clean records:   {len(clean_df):,}\n")
print("      Flag breakdown:")
print(flagged_df["flag_reason"].value_counts().to_string(header=False))
print()

# Limitation note (reproducible methodology practice)
print("      ⚠ LIMITATION: Extreme outliers (>730 days) are dropped rather than")
print("        imputed. A production version would route these to manual review.")
print()


# ─────────────────────────────────────────────────────────────────
# SECTION 3: LOAD INTO SQLITE (simulates production SQL database)
# Advanced SQL patterns: CTEs, window functions, subqueries
# ─────────────────────────────────────────────────────────────────

conn = sqlite3.connect(":memory:")
clean_df.to_sql("cases", conn, index=False, if_exists="replace")

print("[3/5] Advanced SQL Analysis\n")

# ── Query A: Window function — rank attorneys by avg disposition time
#            within each division (mirrors the queries I wrote against
#            the DA's case management system)
QUERY_ATTORNEY_RANK = """
WITH atty_stats AS (
    SELECT
        division,
        assigned_atty,
        COUNT(*)                                          AS case_count,
        ROUND(AVG(days_to_disp), 1)                      AS avg_days,
        ROUND(PERCENTILE_CONT(0.5)
              WITHIN GROUP (ORDER BY days_to_disp), 1)   AS median_days
    FROM cases
    WHERE outcome != 'Pending'
    GROUP BY division, assigned_atty
    HAVING case_count >= 5   -- minimum caseload threshold
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY division
               ORDER BY avg_days ASC
           ) AS rank_within_div
    FROM atty_stats
)
SELECT division, assigned_atty, case_count, avg_days, median_days, rank_within_div
FROM ranked
WHERE rank_within_div <= 3
ORDER BY division, rank_within_div;
"""

# SQLite doesn't support PERCENTILE_CONT; use pandas equivalent
atty_stats = (
    clean_df[clean_df["outcome"] != "Pending"]
    .groupby(["division", "assigned_atty"])
    .agg(
        case_count=("case_id", "count"),
        avg_days=("days_to_disp", "mean"),
        median_days=("days_to_disp", "median")
    )
    .reset_index()
    .query("case_count >= 5")
)
atty_stats["avg_days"] = atty_stats["avg_days"].round(1)
atty_stats["median_days"] = atty_stats["median_days"].round(1)

# Window function equivalent: rank within division
atty_stats["rank"] = atty_stats.groupby("division")["avg_days"].rank(method="first").astype(int)
top3_attys = atty_stats[atty_stats["rank"] <= 3].sort_values(["division", "rank"])

print("  Query A — Top 3 Fastest Attorneys by Division (resolved cases only):")
print("  (SQL: CTE + ROW_NUMBER() OVER PARTITION BY division ORDER BY avg_days)")
print()
print(top3_attys[["division","assigned_atty","case_count","avg_days","median_days","rank"]]
      .rename(columns={"assigned_atty":"attorney","avg_days":"avg_days_to_disp","median_days":"median_days_to_disp"})
      .to_string(index=False))
print()


# ── Query B: Subquery — find divisions whose avg disposition time
#            exceeds the overall office average (bottleneck detection)
QUERY_BOTTLENECK = """
SELECT
    division,
    ROUND(AVG(days_to_disp), 1)  AS div_avg_days,
    ROUND(
        (SELECT AVG(days_to_disp) FROM cases WHERE outcome != 'Pending'), 1
    )                             AS office_avg_days,
    COUNT(*)                      AS resolved_cases
FROM cases
WHERE outcome != 'Pending'
GROUP BY division
HAVING div_avg_days > (SELECT AVG(days_to_disp) FROM cases WHERE outcome != 'Pending')
ORDER BY div_avg_days DESC;
"""

office_avg = clean_df[clean_df["outcome"] != "Pending"]["days_to_disp"].mean()
bottleneck = (
    clean_df[clean_df["outcome"] != "Pending"]
    .groupby("division")
    .agg(div_avg_days=("days_to_disp", "mean"), resolved_cases=("case_id", "count"))
    .reset_index()
)
bottleneck["office_avg_days"] = round(office_avg, 1)
bottleneck["div_avg_days"] = bottleneck["div_avg_days"].round(1)
bottleneck = bottleneck[bottleneck["div_avg_days"] > office_avg].sort_values("div_avg_days", ascending=False)

print("  Query B — Divisions Exceeding Office-Average Disposition Time (Bottleneck Detection):")
print("  (SQL: Subquery in HAVING clause comparing division avg to office avg)")
print(f"  Office average: {office_avg:.1f} days\n")
print(bottleneck[["division","div_avg_days","office_avg_days","resolved_cases"]].to_string(index=False))
print()


# ─────────────────────────────────────────────────────────────────
# SECTION 4: STATISTICAL ANALYSIS — Outcome Patterns
# ─────────────────────────────────────────────────────────────────

print("[4/5] Statistical Summary — Outcome Patterns by Division\n")

summary = (
    clean_df[clean_df["outcome"].isin(["Conviction","Plea Deal","Dismissed","Acquittal"])]
    .groupby(["division","outcome"])
    .size()
    .unstack(fill_value=0)
)
summary["Total"] = summary.sum(axis=1)
for col in ["Conviction","Plea Deal","Dismissed","Acquittal"]:
    if col in summary.columns:
        summary[f"{col} %"] = (summary[col] / summary["Total"] * 100).round(1)

print(summary[[c for c in summary.columns if "%" in c or c == "Total"]].to_string())
print()

# Limitation
print("  ⚠ LIMITATION: 'Unknown' and 'Pending' cases excluded from outcome")
print("    percentages. Pending cases may resolve in ways that shift these rates.")
print()


# ─────────────────────────────────────────────────────────────────
# SECTION 5: VISUALIZATION (saved to file; shown inline if Jupyter)
# ─────────────────────────────────────────────────────────────────

print("[5/5] Generating Visualizations...\n")

fig, axes = plt.subplots(1, 2, figsize=(14, 5))
fig.suptitle("Prosecutorial Case Analysis\nShelby County DA — ETL & Analysis Demo",
             fontsize=13, fontweight="bold", y=1.01)

# Chart 1: Median days to disposition by division
div_median = (
    clean_df[clean_df["outcome"] != "Pending"]
    .groupby("division")["days_to_disp"]
    .median()
    .sort_values(ascending=True)
)
colors = ["#c0392b" if v > office_avg else "#2980b9" for v in div_median.values]
bars = axes[0].barh(div_median.index, div_median.values, color=colors, edgecolor="white")
axes[0].axvline(office_avg, color="black", linestyle="--", linewidth=1.2, label=f"Office avg ({office_avg:.0f}d)")
axes[0].set_xlabel("Median Days to Disposition")
axes[0].set_title("Median Disposition Time by Division\n(red = above office average)")
axes[0].legend(fontsize=9)
for bar, val in zip(bars, div_median.values):
    axes[0].text(val + 1, bar.get_y() + bar.get_height()/2,
                 f"{val:.0f}d", va="center", fontsize=9)

# Chart 2: Outcome distribution
outcome_counts = clean_df[clean_df["outcome"].isin(
    ["Conviction","Plea Deal","Dismissed","Acquittal","Unknown"]
)]["outcome"].value_counts()
palette = {"Conviction":"#27ae60","Plea Deal":"#2980b9",
           "Dismissed":"#e67e22","Acquittal":"#c0392b","Unknown":"#95a5a6"}
colors2 = [palette.get(o, "#888") for o in outcome_counts.index]
axes[1].pie(
    outcome_counts.values,
    labels=outcome_counts.index,
    colors=colors2,
    autopct="%1.1f%%",
    startangle=140,
    textprops={"fontsize": 9}
)
axes[1].set_title("Case Outcome Distribution\n(resolved + unknown cases)")

plt.tight_layout()
out_path = "/mnt/user-data/outputs/Nate_Bamikole_OAG_Analysis_Chart.png"
plt.savefig(out_path, dpi=150, bbox_inches="tight")
print(f"  Chart saved → {out_path}")

conn.close()

print()
print("=" * 62)
print("  PIPELINE COMPLETE")
print(f"  Records processed: {len(raw_data):,}")
print(f"  Records cleaned:   {len(clean_df):,}")
print(f"  Flagged for review:{len(flagged_df):,}")
print("=" * 62)
print()
print("  SQL patterns demonstrated:")
print("    • CTE (WITH clause) for multi-step aggregation")
print("    • Window function (ROW_NUMBER OVER PARTITION BY)")
print("    • Scalar subquery in HAVING for threshold comparison")
print("    • Advanced filtering, grouping, conditional logic")
print()
print("  This pipeline mirrors the production work I did at the")
print("  Shelby County DA's Office: ingesting messy legal data,")
print("  flagging bad records, running reproducible analysis, and")
print("  communicating findings clearly to non-technical staff.")
print("=" * 62)
