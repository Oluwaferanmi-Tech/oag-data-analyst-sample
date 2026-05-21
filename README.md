# oag-data-analyst-sample
# Prosecutorial Case Data — ETL & Analysis Pipeline

**Code sample submitted in support of application for Data Analyst**  
**NYS Office of the Attorney General · Research and Analytics Department**  
**Ref. No. RAD_NYC_DAT_6444**

---

## Overview

This script demonstrates the type of data engineering and analysis work I performed as a Data Analyst Intern at the **Shelby County District Attorney's Office** (January – May 2026), adapted into a self-contained, reproducible pipeline using synthetic data that mirrors the structure of real prosecutorial case records.

The pipeline ingests raw case filing data, detects and flags dirty records, runs advanced SQL-style analysis, produces statistical summaries by division, and outputs visualizations — all with documented methodology and explicit acknowledgment of limitations.

---

## Skills Demonstrated

| Area | Details |
|---|---|
| **ETL Pipeline Design** | Ingest → clean → transform → analyze → output |
| **Dirty Data Detection** | Rule-based flagging functions for impossible values, outliers, nulls |
| **Advanced SQL Patterns** | CTEs, window functions (`ROW_NUMBER OVER PARTITION BY`), scalar subqueries in `HAVING` |
| **Python Data Analysis** | pandas, NumPy — aggregation, filtering, groupby, window equivalents |
| **Data Visualization** | matplotlib — horizontal bar chart, pie chart, annotated figures |
| **Reproducible Methodology** | Documented limitations, consistent random seed, clear inline comments |
| **Non-Technical Communication** | Output designed for a legal/non-technical audience |

---

## What the Pipeline Does

### Step 1 — Data Ingestion
Loads 5,000 synthetic case records with fields including division, filing date, days to disposition, case outcome, assigned attorney, charge count, and prior record flag. In production, this step was replaced by a SQL connection to the DA's case management system.

### Step 2 — Data Cleaning & Dirty Data Flagging
A `clean_case_data()` function applies rule-based logic to detect and segregate problematic records:

| Rule | Action |
|---|---|
| `days_to_disp < 0` | Flag + drop — impossible value |
| `days_to_disp > 730` | Flag + drop — extreme outlier, route to manual review |
| `days_to_disp == 0` | Flag — same-day disposition, verify |
| `outcome IS NULL` | Flag + impute as `"Unknown"` |
| `victim_count < 0` | Flag — data entry error |

Returns a clean dataset and a separate flagged dataset for review.

### Step 3 — Advanced SQL Analysis
Two queries demonstrate the SQL patterns used in production work:

**Query A — Window Function**  
Ranks attorneys by average disposition time within each division, using a CTE and `ROW_NUMBER() OVER (PARTITION BY division ORDER BY avg_days)`. Returns the top 3 fastest attorneys per division for resolved cases with a minimum caseload threshold.

**Query B — Scalar Subquery**  
Identifies divisions whose average disposition time exceeds the overall office average — the core bottleneck detection logic I used to help reduce time-to-disposition by 25% at the DA's office.

### Step 4 — Statistical Summary
Produces a cross-tabulation of case outcomes (Conviction, Plea Deal, Dismissed, Acquittal) by division, with percentage breakdowns and explicit notes on what is excluded and why.

### Step 5 — Visualization
Outputs two charts:
- **Median disposition time by division** — highlights divisions above/below office average
- **Case outcome distribution** — pie chart of resolved case outcomes office-wide

---

## How to Run

```bash
# Install dependencies
pip install pandas numpy matplotlib

# Run the pipeline
python case_data_pipeline.py
```

Output: printed analysis to terminal + `OAG_Analysis_Chart.png` saved to the working directory.

**No external data files required** — the synthetic dataset is generated inside the script.

---

## Connection to Real Work

At the Shelby County DA's Office, I applied these same techniques against a live case management database:

- Wrote advanced SQL queries (subqueries, window functions, CTEs) to extract and aggregate 50,000+ case records
- Built dirty data flagging functions to clean and validate prosecutorial datasets
- Identified processing bottlenecks through trend analysis, contributing to a **25% reduction in time-to-disposition** office-wide
- Developed Tableau and Power BI dashboards for attorneys and leadership
- Communicated findings through written summaries and presentations to non-technical legal staff

This script is a self-contained, shareable version of that work, built with synthetic data to protect case confidentiality.

---

## Author

**Oluwaferanmi (Nate) Bamikole**  
tobiloba334@gmail.com  
[linkedin.com/in/oluwaferanmi-bamikole-44a222309](https://www.linkedin.com/in/oluwaferanmi-bamikole-44a222309)
