import os
import random
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

# Set seed so your numbers remain consistent and reproducible
np.random.seed(42)
random.seed(42)

# Ensure output directory exists
OUTPUT_DIR = "data"
os.makedirs(OUTPUT_DIR, exist_ok=True)

print("1. Generating 5,000 simulated PAS source transactions...")

num_records = 5000
start_date = datetime(2026, 9, 1)
end_date = datetime(2026, 11, 30)
days_range = (end_date - start_date).days

channels = [
    ("CH-01", "DebiCheck Mandate", "Automated Debit", "Core Banking API"),
    ("CH-02", "Instant EFT", "Online Payment", "Payment Gateway Webhook"),
    ("CH-03", "Card Recurring", "Card Processor", "Card Vault Batch"),
    ("CH-04", "CRM Lead-to-Policy", "Partner Onboarding", "Lead Partner API"),
]

products = ["Life Cover", "Funeral Plan", "Income Protection", "Disability Cover"]
provinces = ["Western Cape", "Gauteng", "KwaZulu-Natal", "Eastern Cape", "Free State"]

source_rows = []
for i in range(1, num_records + 1):
    txn_id = f"TXN-{202600000 + i}"
    policy_id = f"POL-{random.randint(100000, 145000)}"
    ch = random.choices(channels, weights=[0.45, 0.25, 0.20, 0.10])[0]
    product = random.choice(products)
    province = random.choices(provinces, weights=[0.30, 0.35, 0.18, 0.10, 0.07])[0]
    
    # Realistic ZAR monthly premium amounts
    amount = round(random.choice([149.00, 225.00, 350.00, 499.00, 650.00, 890.00, 1250.00]), 2)
    
    random_days = random.randint(0, days_range)
    random_secs = random.randint(0, 86399)
    created_ts = start_date + timedelta(days=random_days, seconds=random_secs)
    
    status = random.choices(["SETTLED", "PENDING", "FAILED"], weights=[0.88, 0.07, 0.05])[0]
    
    source_rows.append({
        "transaction_id": txn_id,
        "policy_id": policy_id,
        "channel_id": ch[0],
        "product_type": product,
        "province": province,
        "source_amount_zar": amount,
        "source_status": status,
        "source_timestamp": created_ts
    })

df_source = pd.DataFrame(source_rows)
df_source.to_csv(os.path.join(OUTPUT_DIR, "source_pas_transactions.csv"), index=False)

print("2. Simulating downstream reporting warehouse & injecting ETL/API anomalies...")

df_target = df_source.copy()
df_target.rename(columns={
    "source_amount_zar": "target_amount_zar",
    "source_status": "target_status",
    "source_timestamp": "target_ingested_ts"
}, inplace=True)

# Normal ingestion delay: 1 to 15 minutes
normal_delays = np.random.randint(60, 900, size=len(df_target))
df_target["target_ingested_ts"] = df_target["target_ingested_ts"] + pd.to_timedelta(normal_delays, unit="s")

# Inject Anomaly 1: Missing records in Target (Dropped API payloads - ~1.5%)
missing_indices = df_target.sample(frac=0.015, random_state=42).index
df_target = df_target.drop(missing_indices)

# Inject Anomaly 2: Amount Mismatches (Rounding / Fee deduction bugs - ~1.0%)
mismatch_indices = df_target.sample(frac=0.010, random_state=43).index
df_target.loc[mismatch_indices, "target_amount_zar"] = (
    df_target.loc[mismatch_indices, "target_amount_zar"] - np.random.choice([15.00, 25.50, 50.00], size=len(mismatch_indices))
).round(2)

# Inject Anomaly 3: Status Sync Failures (Stuck in PENDING instead of SETTLED - ~1.2%)
settled_pool = df_target[df_target["target_status"] == "SETTLED"]
status_indices = settled_pool.sample(frac=0.013, random_state=44).index
df_target.loc[status_indices, "target_status"] = "PENDING"

# Inject Anomaly 4: SLA Ingestion Breaches (> 4 hours delay - ~1.5%)
sla_indices = df_target.sample(frac=0.015, random_state=45).index
df_target.loc[sla_indices, "target_ingested_ts"] = (
    df_target.loc[sla_indices, "target_ingested_ts"] + pd.to_timedelta(np.random.randint(14500, 43200, size=len(sla_indices)), unit="s")
)

# Inject Anomaly 5: Duplicate Records in Target (Webhook retry duplicates - ~0.6%)
dup_rows = df_target.sample(frac=0.006, random_state=46).copy()
dup_rows["target_ingested_ts"] = dup_rows["target_ingested_ts"] + pd.to_timedelta(120, unit="s")
df_target = pd.concat([df_target, dup_rows], ignore_index=True)

df_target.to_csv(os.path.join(OUTPUT_DIR, "target_reporting_warehouse.csv"), index=False)

print("3. Running automated reconciliation & root-cause classification...")

# Count occurrences in target to detect duplicates before joining
target_counts = df_target["transaction_id"].value_counts().to_dict()

# Deduplicate target keeping first ingestion for 1-to-1 comparison, while preserving duplicate flag
df_target_dedup = df_target.sort_values("target_ingested_ts").drop_duplicates(subset=["transaction_id"], keep="first")

# Left merge source against target
df_recon = pd.merge(
    df_source,
    df_target_dedup[["transaction_id", "target_amount_zar", "target_status", "target_ingested_ts"]],
    on="transaction_id",
    how="left"
)

df_recon["target_record_count"] = df_recon["transaction_id"].map(target_counts).fillna(0).astype(int)
df_recon["ingestion_lag_mins"] = (
    (df_recon["target_ingested_ts"] - df_recon["source_timestamp"]).dt.total_seconds() / 60.0
).round(1)
df_recon["amount_variance_zar"] = (
    df_recon["source_amount_zar"] - df_recon["target_amount_zar"].fillna(0)
).round(2)

# Classify Error Codes
def classify_exception(row):
    if row["target_record_count"] == 0:
        return "ERR-01"  # Missing in Target
    elif row["target_record_count"] > 1:
        return "ERR-02"  # Duplicate Webhook Record
    elif abs(row["source_amount_zar"] - row["target_amount_zar"]) > 0.01:
        return "ERR-03"  # Amount Discrepancy
    elif row["source_status"] != row["target_status"]:
        return "ERR-04"  # Status Sync Mismatch
    elif row["ingestion_lag_mins"] > 240:
        return "ERR-05"  # SLA Latency Breach (>4 hrs)
    else:
        return "ERR-00"  # Reconciled / Matched

df_recon["error_code"] = df_recon.apply(classify_exception, axis=1)
df_recon["is_reconciled"] = np.where(df_recon["error_code"] == "ERR-00", "Matched", "Exception")

# Absolute financial exposure at risk
df_recon["discrepancy_exposure_zar"] = np.where(
    df_recon["error_code"].isin(["ERR-01", "ERR-03", "ERR-04"]),
    np.abs(df_recon["amount_variance_zar"]).where(df_recon["error_code"] == "ERR-03", df_recon["source_amount_zar"]),
    0.0
).round(2)

# Simulate incident ticket status for exceptions
def assign_ticket_status(err):
    if err == "ERR-00":
        return "No Action Required"
    return random.choices(["Resolved", "In Progress", "Open - Escalated"], weights=[0.55, 0.25, 0.20])[0]

df_recon["incident_status"] = df_recon["error_code"].apply(assign_ticket_status)
df_recon["transaction_date"] = df_recon["source_timestamp"].dt.date

# Export Fact Table
fact_cols = [
    "transaction_id", "policy_id", "transaction_date", "channel_id",
    "product_type", "province", "source_amount_zar", "target_amount_zar",
    "amount_variance_zar", "discrepancy_exposure_zar", "source_status",
    "target_status", "ingestion_lag_mins", "target_record_count",
    "error_code", "is_reconciled", "incident_status"
]
df_recon[fact_cols].to_csv(os.path.join(OUTPUT_DIR, "fact_reconciliation.csv"), index=False)

# Export Dimension 1: Error Types
dim_errors = pd.DataFrame([
    ("ERR-00", "Matched / Clean", "None", "No Exception", "Automated ETL", "Record reconciled accurately within SLA"),
    ("ERR-01", "Missing in Target", "Critical", "Data Engineering", "API / Webhook Drop", "Source transaction missing from reporting warehouse"),
    ("ERR-02", "Duplicate Entry", "Medium", "Integration Team", "Retry Loop", "Multiple records ingested for single transaction ID"),
    ("ERR-03", "Amount Mismatch", "High", "Finance & Billing", "Transformation Logic", "ZAR amount variance between PAS and warehouse"),
    ("ERR-04", "Status Sync Failure", "High", "CRM / PAS Ops", "State Sync Bug", "Payment settled in PAS but stuck pending in warehouse"),
    ("ERR-05", "SLA Latency Breach", "Low", "Data Operations", "Queue Backlog", "Ingestion delay exceeded 240-minute operational SLA"),
], columns=["error_code", "error_name", "severity", "owner_team", "root_cause_category", "description"])
dim_errors.to_csv(os.path.join(OUTPUT_DIR, "dim_error_types.csv"), index=False)

# Export Dimension 2: Channels
dim_channels = pd.DataFrame(channels, columns=["channel_id", "channel_name", "payment_category", "integration_source"])
dim_channels.to_csv(os.path.join(OUTPUT_DIR, "dim_channels.csv"), index=False)

# Export Dimension 3: Date
date_range = pd.date_range(start=start_date, end=end_date)
dim_date = pd.DataFrame({
    "transaction_date": date_range.date,
    "year": date_range.year,
    "month_num": date_range.month,
    "month_name": date_range.strftime("%b %Y"),
    "week_num": date_range.isocalendar().week,
    "day_of_week": date_range.strftime("%A"),
    "is_weekend": np.where(date_range.dayofweek >= 5, "Weekend", "Weekday")
})
dim_date.to_csv(os.path.join(OUTPUT_DIR, "dim_date.csv"), index=False)

# Print Summary Report to Console
total = len(df_recon)
matched = (df_recon["error_code"] == "ERR-00").sum()
exceptions = total - matched
accuracy = (matched / total) * 100
exposure = df_recon["discrepancy_exposure_zar"].sum()

print("\n--- RECONCILIATION SUMMARY ---")
print(f"Total Transactions Processed : {total:,}")
print(f"Clean / Matched Records      : {matched:,} ({accuracy:.2f}%)")
print(f"Exceptions Flagged           : {exceptions:,}")
print(f"Total Discrepancy Exposure   : R {exposure:,.2f}")
print("\nFiles successfully written to /data folder!")
