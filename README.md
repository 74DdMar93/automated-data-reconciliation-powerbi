# Automated Financial & Operational Data Reconciliation Pipeline

An end-to-end ETL validation, root-cause classification, and operational incident monitoring solution built with **Python (Pandas, NumPy)** and **Microsoft Power BI**.

## Business Problem
In financial services and insurtech environments, transaction data flows continuously between core Policy Administration Systems (PAS), CRM platforms, payment gateways, and downstream reporting warehouses. Network timeouts, webhook retries, and rounding bugs can cause dropped records, duplicate entries, or status mismatches—creating financial discrepancy exposure and manual reconciliation overhead.

## Solution Architecture
1. **Data Simulation & ETL Validation (`reconcile_pipeline.py`):**
   * Generates **5,000** source PAS policy transactions across four payment and onboarding channels (`DebiCheck Mandate`, `Instant EFT`, `Card Recurring`, and `CRM Lead-to-Policy`).
   * Simulates a downstream reporting warehouse feed injected with realistic integration anomalies (~5.6% total exception rate).
   * Executes automated reconciliation logic to classify anomalies into five actionable error codes (`ERR-01` through `ERR-05`), calculate ZAR discrepancy exposure, and export a **star-schema data model** (`fact_reconciliation`, `dim_error_types`, `dim_channels`, `dim_date`).
2. **Executive & Production Support Dashboard (`Data_Reconciliation_Dashboard.pbix`):**
   * **Page 1 — Executive Data Integrity Overview:** Tracks headline KPIs (`94.36%` Data Accuracy Rate, `282` Exceptions Flagged, `R76,877.50` Discrepancy Exposure), exception distribution by root cause, daily accuracy trends, and financial exposure by channel and severity.
   * **Page 2 — Production Support & Incident Drilldown:** Enables operations and engineering teams to filter incidents by severity, status, and channel, view workload ownership across teams, and drill down into transaction-level audit logs.

## Key Metrics & Insights
* **Total Transactions Audited:** 5,000
* **Clean / Reconciled Rate:** 94.36% (4,718 records)
* **Anomalies Flagged:** 282 incidents across 5 root-cause categories
* **Total Financial Exposure Identified:** R 76,877.50

## Dashboard & Data Model Previews

### Executive Overview
![Executive Overview](screenshots/page1_executive_overview.png)

### Production Support & Root-Cause Incident Log
![Incident Support Log](screenshots/page2_incident_support.png)

### Star-Schema Data Model
![Data Model Star Schema](screenshots/data_model_star_schema.png)

## Tech Stack
* **Data Engineering & Validation:** Python (`pandas`, `numpy`)
* **Data Modeling & Visualization:** Microsoft Power BI Desktop, DAX, Power Query
