# Campaign Analytics Pipeline

A production-style data engineering pipeline for campaign management analytics. Simulates an end-to-end ETL workflow — from raw event ingestion through data quality monitoring, transformation, enrichment, KPI calculation, and load — mirroring the architecture of AWS-based campaigning platforms.

## Overview

Modern campaigning platforms process millions of customer interaction events across channels (Email, SMS, Push, In-App). This pipeline demonstrates the full data engineering lifecycle: extract raw events from operational systems, monitor data quality with automated alerting, clean and enrich the data, calculate campaign KPIs, and export results to analytical systems.

## Pipeline Stages

### Stage 1 — Extract
Ingests 180,000+ raw campaign send events across 50,000 customers, 12 campaigns, 5 channels, and 4 product lines. Simulates pulling from an operational CRM/campaign system.

### Stage 2 — Data Quality Monitoring & Alerting
Runs automated checks across five dimensions:
- **Completeness** — missing channel values
- **Validity** — negative revenue entries
- **Uniqueness** — duplicate event IDs
- **Referential integrity** — unknown customer IDs
- **Logic validation** — clicks recorded without corresponding opens

Severity levels: INFO / WARN / ALERT. ALERT-level issues trigger automated incident logging and downstream system notification — simulating AWS Lambda alert payloads.

### Stage 3 — Transform
- Removes duplicates, invalid records, and unknown references
- Fills missing values with documented defaults
- Removes logic violations
- Enriches events with customer segment, ARPU, and tenure from the customer master
- Engineers time features (month, weekday, is_weekend)

### Stage 4 — Campaign Performance Analytics
Calculates KPIs at pipeline, channel, segment, and monthly level:
- Open Rate, Click Rate, Conversion Rate
- Total Revenue, Revenue per Contact
- Channel performance comparison
- Segment-level conversion analysis
- Monthly revenue trend

### Stage 5 — Load
Exports three output artefacts:
- `campaign_events_clean.csv` — clean enriched event log
- `channel_performance.csv` — channel KPI summary
- `dq_report.json` — pipeline DQ score, alerts, and check results (simulates Lambda payload)

### Stage 6 — Dashboard
6-panel executive dashboard: KPI cards, monthly revenue trend, channel conversion comparison.

## Sample Output

```
PIPELINE COMPLETE
Processed: 180,150 raw events → 179,725 clean records
DQ Score:  98.8/100  |  Alerts: 2  |  Revenue: €1,970
```

## How to run

```bash
pip install -r requirements.txt
python campaign_pipeline.py
```

Outputs:
- `campaign_dashboard.png` — 6-panel KPI dashboard
- `campaign_events_clean.csv` — clean event log
- `channel_performance.csv` — channel KPI summary
- `dq_report.json` — DQ report and alert payload

## Architecture notes

This pipeline mirrors AWS-based data engineering patterns:
- **Extract stage** → equivalent to AWS Glue crawler / S3 raw zone ingestion
- **DQ monitoring** → equivalent to AWS Glue Data Quality / Lambda alert functions
- **Transform stage** → equivalent to AWS Glue ETL job / PySpark transformation
- **Load stage** → equivalent to writing to S3 analytical zone / Redshift
- **DQ JSON report** → equivalent to Lambda alert payload to SNS/SQS

## Skills demonstrated

`Python` · `Pandas` · `Data Pipeline Design` · `ETL` · `Data Quality Monitoring` · `Alerting` · `Campaign Analytics` · `KPI Calculation` · `JSON` · `Matplotlib`

## Dataset

Fully synthetic — 180,000+ campaign events generated with `numpy` seed 42. No real customer data used. Structure mirrors real telecoms campaigning platforms.

## Author

**Mitesh Patole** — MSc Data Science, AI and Digital Business (GISMA University, Germany)  
[LinkedIn](https://linkedin.com/in/mitesh-patole-9a82b5219) · [GitHub](https://github.com/MiteshPatole)
