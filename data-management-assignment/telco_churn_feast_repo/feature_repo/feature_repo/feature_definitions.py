"""
Telco churn Feast feature definitions (Parquet offline source)

What this file assumes:
- You will place (or symlink) your parquet into: feature_repo/data/telco_churn.parquet
  e.g.
    mkdir -p feature_repo/data
    ln -s /home/ubuntu/data-management-airflow-ml/data-management-assignment/data-management-airflow-ml/Telco-Customer-Churn-Transformed.parquet \
          feature_repo/data/telco_churn.parquet

- The parquet contains:
    customerID (string)
    event_timestamp (timestamp)  <-- REQUIRED for Feast offline joins
  If event_timestamp does not exist, add it during ETL once.

- Most columns in your raw telco dataset are strings ("Yes"/"No", category names).
  For model-ready features, it's best to have numeric encodings (0/1 + one-hot).
  This file is written to work with *either*:
    A) pre-encoded numeric columns (preferred), OR
    B) raw string columns (kept as String in schema)

You can start with B to get Feast working quickly, then evolve to A.
"""

from datetime import timedelta
import pandas as pd

from feast import Entity, FeatureService, FeatureView, Field, FileSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float32, Float64, Int64, String


# -----------------------------------------------------------------------------
# 1) Entity
# -----------------------------------------------------------------------------
customer = Entity(
    name="customer",
    join_keys=["customerID"],
    description="Unique customer identifier",
)


# -----------------------------------------------------------------------------
# 2) Offline source (Parquet)
# /home/ubuntu/data-management-airflow-ml/data-management-assignment/data-management-airflow-ml/Telco-Customer-Churn-Transformed.parquet
# -----------------------------------------------------------------------------
telco_source = FileSource(
    name="telco_churn_transformed_parquet",
    path="/home/ubuntu/data-management-airflow-ml/data-management-assignment/data-management-airflow-ml/Telco-Customer-Churn-Transformed.parquet",
    timestamp_field="event_timestamp",   # MUST exist in parquet
    # created_timestamp_column="created_timestamp",  # optional if you have it
)


# -----------------------------------------------------------------------------
# 3) FeatureView (Raw + Engineered Telco Features)
# -----------------------------------------------------------------------------
telco_customer_fv = FeatureView(
    name="telco_customer_features",
    entities=[customer],
    ttl=timedelta(days=365),
    online=True,
    source=telco_source,
    tags={"domain": "telco", "usecase": "churn"},
    schema=[
        # -------------------------
        # Raw columns (often strings)
        # -------------------------
        Field(name="gender", dtype=String),
        Field(name="InternetService", dtype=String),
        Field(name="Contract", dtype=String),
        Field(name="PaymentMethod", dtype=String),
        Field(name="TenureGroup", dtype=String),

        # -------------------------
        # Yes/No columns (can be String or Int64 if you encoded already)
        # Keeping as String makes Feast apply easier even before encoding.
        # If you've encoded them (0/1), change dtype to Int64.
        # -------------------------
        Field(name="Partner", dtype=String),
        Field(name="Dependents", dtype=String),
        Field(name="PhoneService", dtype=String),
        Field(name="MultipleLines", dtype=String),
        Field(name="OnlineSecurity", dtype=String),
        Field(name="OnlineBackup", dtype=String),
        Field(name="DeviceProtection", dtype=String),
        Field(name="TechSupport", dtype=String),
        Field(name="StreamingTV", dtype=String),
        Field(name="StreamingMovies", dtype=String),
        Field(name="PaperlessBilling", dtype=String),

        # -------------------------
        # Numeric columns
        # -------------------------
        Field(name="SeniorCitizen", dtype=Int64),
        Field(name="tenure", dtype=Int64),
        Field(name="MonthlyCharges", dtype=Float32),
        Field(name="TotalCharges", dtype=Float32),

        # -------------------------
        # Engineered columns you listed
        # -------------------------
        Field(name="TotalAddonServices", dtype=Int64),
        Field(name="AvgMonthlyUsage", dtype=Float32),

        # NOTE:
        # Do NOT include the label "Churn" as a feature for online serving (leakage).
        # Keep it in the parquet for training labels, but don't register it as a feature.
    ],
)


# -----------------------------------------------------------------------------
# 4) On-demand features (Derived)
# -----------------------------------------------------------------------------
@on_demand_feature_view(
    sources=[telco_customer_fv],
    schema=[
        Field(name="avg_charge_per_tenure_month", dtype=Float64),
        Field(name="is_new_customer", dtype=Int64),
    ],
)
def telco_derived_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Derived features that can be computed at retrieval time.
    These only use numeric columns so they work even if categorical columns are raw strings.
    """
    out = pd.DataFrame()

    # Avoid divide-by-zero: tenure can be 0 for brand new customers
    tenure = pd.to_numeric(df["tenure"], errors="coerce").fillna(0).astype("float64").clip(lower=1.0)
    total = pd.to_numeric(df["TotalCharges"], errors="coerce").fillna(0).astype("float64")

    out["avg_charge_per_tenure_month"] = total / tenure
    out["is_new_customer"] = (pd.to_numeric(df["tenure"], errors="coerce").fillna(0) <= 3).astype("int64")

    return out


# -----------------------------------------------------------------------------
# 5) FeatureService (Model feature set)
# -----------------------------------------------------------------------------
telco_churn_v1 = FeatureService(
    name="telco_churn_v1",
    features=[
        telco_customer_fv,
        telco_derived_features,
    ],
)