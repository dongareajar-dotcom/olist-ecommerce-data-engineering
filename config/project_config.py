
import os

AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
S3_BUCKET = os.getenv("S3_BUCKET", "customerdatabuckets")

# Local execution is the default.
EXECUTION_MODE = os.getenv("EXECUTION_MODE", "local").lower()

# Dedicated prefix for this Olist project.
S3_PROJECT_PREFIX = os.getenv(
    "S3_PROJECT_PREFIX",
    "OlistLakehouse2027"
).strip("/")

if EXECUTION_MODE == "aws":
    PROJECT_S3_BASE = f"s3a://{S3_BUCKET}/{S3_PROJECT_PREFIX}"

    RAW_BASE = f"{PROJECT_S3_BASE}/RAW/Bronze/OLIST"
    SILVER_BASE = f"{PROJECT_S3_BASE}/Silver/OLIST"
    GOLD_BASE = f"{PROJECT_S3_BASE}/Gold/OLIST"

else:
    PROJECT_BASE = os.getenv(
        "PROJECT_BASE",
        "/opt/spark/work-dir/olist-project"
    )

    RAW_BASE = f"{PROJECT_BASE}/raw"
    SILVER_BASE = f"{PROJECT_BASE}/silver"
    GOLD_BASE = f"{PROJECT_BASE}/gold"

