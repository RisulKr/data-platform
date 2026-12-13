# 3. Silo client
import boto3 
from ingestion.common.config import S3_CONFIG
from botocore.config import Config

def create_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_CONFIG["endpoint_url"],
        aws_access_key_id=S3_CONFIG["access_key"],
        aws_secret_access_key=S3_CONFIG["secret_key"],
        region_name=S3_CONFIG["region"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )