import os

AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
S3_BUCKET = os.getenv("S3_BUCKET", "customerdatabuckets")

# Set EXECUTION_MODE=aws for CodeBuild.
EXECUTION_MODE = os.getenv("EXECUTION_MODE", "local").lower()

if EXECUTION_MODE == "aws":
    RAW_BASE = f"s3a://{S3_BUCKET}/RAW/Bronze/OLIST"
    SILVER_BASE = f"s3a://{S3_BUCKET}/Silver/OLIST"
    GOLD_BASE = f"s3a://{S3_BUCKET}/Gold/OLIST"
else:
    PROJECT_BASE = os.getenv(
        "PROJECT_BASE",
        "/opt/spark/work-dir/olist-project"
    )
    RAW_BASE = f"{PROJECT_BASE}/raw"
    SILVER_BASE = f"{PROJECT_BASE}/silver"
    GOLD_BASE = f"{PROJECT_BASE}/gold"
