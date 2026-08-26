"""
Generate the synthetic Global (GCAMP-equivalent) recall database.

Produces two NDJSON files, ready to land in GCS Bronze the same way the real
NHTSA ingestion DAG does:

  1. recall_campaign.json
     Grain: (hub, country, campaign_number)
     Real NHTSA campaigns become the Hub=NA / Country=USA / recall_type=S anchor
     row. Each campaign then has a random chance of "expanding" into additional
     countries (Canada/Mexico under Hub=NA, 5 EU countries under Hub=EU), each
     with its own independently generated dates and a recall_type of C or E
     (never S — NHTSA already owns all the real Safety-recall data).

  2. recall_completion_tracking.json
     Grain: (hub, country, campaign_number, vin)
     One row per affected vehicle under a given country's launch of a recall.
     vehicle_status is Open/Closed only; Closed always carries a real repair_date,
     Open never does. This table carries almost all of the row-count volume.

Run once, locally, against your real GCP project. Requires:
    pip install google-cloud-bigquery pandas numpy pyarrow db-dtypes --break-system-packages

And your existing Application Default Credentials (same ones dbt/Terraform use):
    gcloud auth application-default login
"""

import json
import random
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from google.cloud import bigquery

# ---------- Config ----------

SEED = 42  # fixed seed = reproducible output if you rerun this later
random.seed(SEED)
np.random.seed(SEED)

PROJECT_ID = "nhtsa-recall-pipeline"
TODAY = date.today()

NA_EXTRA_COUNTRIES = ["Canada", "Mexico"]
EU_COUNTRIES = ["Germany", "United Kingdom", "France", "Italy", "Spain"]

DEALER_POOL = [f"D{n:05d}" for n in range(1, 1001)]  # placeholder codes until the real Dealer system exists

TARGET_COMPLETION_ROWS = 250_000  # tune this to land wherever you want in the 100k-500k range

OUTPUT_DIR = Path("synthetic_data/global_db")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

VIN_CHARS = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"  # real VINs exclude I, O, Q


# ---------- Step 1: pull real campaigns from BigQuery ----------

def fetch_real_campaigns() -> pd.DataFrame:
    """Distinct real campaign_numbers + earliest report_received_date, from the Silver layer."""
    client = bigquery.Client(project=PROJECT_ID)
    query = f"""
        select
            campaign_number,
            min(report_received_date) as report_received_date
        from `{PROJECT_ID}.nhtsa_silver.stg_recalls`
        group by campaign_number
    """
    return client.query(query).to_dataframe()


# ---------- Step 2: date sequence logic ----------

def random_date_between(start: date, end: date) -> date:
    if end <= start:
        return start
    return start + timedelta(days=random.randint(0, (end - start).days))


def generate_dates(anchor_launch: date):
    """
    FRC date -> first notification date -> (launch date / full bulletin date, either order)
    -> owner notification date.

    full_bulletin_date is null for recently-launched recalls (remedy not ready yet).
    owner_notification_date is null if it would fall in the future (not sent yet).
    """
    frc_date = anchor_launch - timedelta(days=random.randint(20, 45))
    first_notification_date = frc_date + timedelta(days=random.randint(3, 15))
    first_notification_date = min(first_notification_date, anchor_launch - timedelta(days=1))

    launch_date = anchor_launch

    bulletin_offset = random.randint(-10, 45)  # negative = remedy ready before launch
    full_bulletin_date = launch_date + timedelta(days=bulletin_offset)
    full_bulletin_date = max(full_bulletin_date, first_notification_date + timedelta(days=1))

    if full_bulletin_date > TODAY or (TODAY - launch_date).days < 75:
        full_bulletin_date = None  # remedy not available yet

    owner_base = max(launch_date, full_bulletin_date) if full_bulletin_date else launch_date
    owner_notification_date = owner_base + timedelta(days=random.randint(5, 30))
    if owner_notification_date > TODAY:
        owner_notification_date = None  # not sent yet

    return frc_date, first_notification_date, launch_date, full_bulletin_date, owner_notification_date


# ---------- Step 3: recall_campaign ----------

def build_recall_campaign(real_campaigns: pd.DataFrame) -> pd.DataFrame:
    rows = []
    all_extra_countries = [("NA", c) for c in NA_EXTRA_COUNTRIES] + [("EU", c) for c in EU_COUNTRIES]

    for _, real_row in real_campaigns.iterrows():
        campaign_number = real_row["campaign_number"]
        report_date = real_row["report_received_date"]
        if pd.isna(report_date):
            report_date = TODAY - timedelta(days=random.randint(30, 700))
        else:
            report_date = pd.Timestamp(report_date).date()

        # --- Anchor row: real NHTSA data, Hub=NA, Country=USA, recall_type=S ---
        mra_code = random.randint(1, 6)
        frc, notif, launch, bulletin, owner = generate_dates(report_date)
        rows.append({
            "hub": "NA",
            "country": "USA",
            "campaign_number": campaign_number,
            "recall_type": "S",
            "mra_code": mra_code,
            "mobile_repair_capable": 0 if mra_code == 5 else 1,
            "frc_date": frc,
            "first_notification_date": notif,
            "launch_date": launch,
            "full_bulletin_date": bulletin,
            "owner_notification_date": owner,
        })

        # --- Random expansion into additional countries ---
        roll = random.random()
        if roll < 0.40:
            n_extra = 0
        elif roll < 0.70:
            n_extra = random.randint(1, 2)
        elif roll < 0.90:
            n_extra = random.randint(3, 5)
        else:
            n_extra = random.randint(6, 7)

        for hub, country in random.sample(all_extra_countries, min(n_extra, len(all_extra_countries))):
            extra_launch = launch + timedelta(days=random.randint(30, 180))
            if extra_launch > TODAY:
                extra_launch = TODAY - timedelta(days=random.randint(1, 30))

            mra_code_e = random.randint(1, 6)
            frc_e, notif_e, launch_e, bulletin_e, owner_e = generate_dates(extra_launch)
            recall_type_e = random.choice(["C", "E"])

            # Owner notification is less consistently sent for non-Safety recalls
            null_chance = 0.30 if recall_type_e == "C" else 0.50
            if owner_e is not None and random.random() < null_chance:
                owner_e = None

            rows.append({
                "hub": hub,
                "country": country,
                "campaign_number": campaign_number,
                "recall_type": recall_type_e,
                "mra_code": mra_code_e,
                "mobile_repair_capable": 0 if mra_code_e == 5 else 1,
                "frc_date": frc_e,
                "first_notification_date": notif_e,
                "launch_date": launch_e,
                "full_bulletin_date": bulletin_e,
                "owner_notification_date": owner_e,
            })

    return pd.DataFrame(rows)


# ---------- Step 4: recall_completion_tracking ----------

def generate_vin() -> str:
    return "".join(random.choices(VIN_CHARS, k=17))


def build_recall_completion(campaign_df: pd.DataFrame, target_rows: int) -> pd.DataFrame:
    n = len(campaign_df)

    # Lognormal draw gives realistic skew (many small recalls, a few huge ones),
    # then scaled so the total lands on target_rows.
    raw_counts = np.clip(np.random.lognormal(mean=6.0, sigma=1.5, size=n), 10, 100_000)
    scale = target_rows / raw_counts.sum()
    vin_counts = np.maximum(1, (raw_counts * scale).astype(int))

    seen_vins = set()
    rows = []

    for (_, camp_row), vin_count in zip(campaign_df.iterrows(), vin_counts):
        launch_date = camp_row["launch_date"]
        days_since_launch = (TODAY - launch_date).days if launch_date else 0
        p_closed = min(0.95, max(0.05, days_since_launch / 400))

        for _ in range(int(vin_count)):
            vin = generate_vin()
            while vin in seen_vins:
                vin = generate_vin()
            seen_vins.add(vin)

            is_closed = random.random() < p_closed
            responsible_dealer = random.choice(DEALER_POOL)

            if is_closed:
                repair_date = random_date_between(launch_date, TODAY) if launch_date else TODAY
                repairing_dealer = responsible_dealer if random.random() < 0.85 else random.choice(DEALER_POOL)
                status = "Closed"
            else:
                repair_date = None
                repairing_dealer = None
                status = "Open"

            rows.append({
                "hub": camp_row["hub"],
                "country": camp_row["country"],
                "campaign_number": camp_row["campaign_number"],
                "vin": vin,
                "vehicle_status": status,
                "responsible_dealer_code": responsible_dealer,
                "repair_date": repair_date,
                "repairing_dealer_code": repairing_dealer,
            })

    return pd.DataFrame(rows)


# ---------- Step 5: write NDJSON (matches the real ingestion DAG's Bronze format) ----------

def write_ndjson(df: pd.DataFrame, path: Path):
    with open(path, "w") as f:
        for record in df.to_dict(orient="records"):
            clean = {
                k: (v.isoformat() if isinstance(v, date) else (None if pd.isna(v) else v))
                for k, v in record.items()
            }
            f.write(json.dumps(clean) + "\n")


def main():
    print("Fetching real campaigns from BigQuery...")
    real_campaigns = fetch_real_campaigns()
    print(f"  {len(real_campaigns)} distinct real campaigns found.")

    print("Building recall_campaign...")
    campaign_df = build_recall_campaign(real_campaigns)
    print(f"  {len(campaign_df)} campaign rows generated (across all hub/country expansions).")
    print(f"  Recall type breakdown:\n{campaign_df['recall_type'].value_counts().to_string()}")
    print(f"  Hub breakdown:\n{campaign_df['hub'].value_counts().to_string()}")

    print("\nBuilding recall_completion_tracking...")
    completion_df = build_recall_completion(campaign_df, TARGET_COMPLETION_ROWS)
    print(f"  {len(completion_df)} completion rows generated.")
    print(f"  Status breakdown:\n{completion_df['vehicle_status'].value_counts().to_string()}")

    write_ndjson(campaign_df, OUTPUT_DIR / "recall_campaign.json")
    write_ndjson(completion_df, OUTPUT_DIR / "recall_completion_tracking.json")

    print(f"\nDone. Files written to {OUTPUT_DIR}/")


if __name__ == "__main__":
    main()