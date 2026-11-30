#!/usr/bin/env python3
import json
from pathlib import Path

import aws_cdk as cdk

from stack import OrbitingDataProcessingStack

CONFIG_DIR = Path(__file__).parent / "config"

app = cdk.App()

env_name = app.node.try_get_context("env") or "dev"
config_path = CONFIG_DIR / f"{env_name}.json"
if not config_path.is_file():
    raise FileNotFoundError(
        f"No config file for env '{env_name}' at {config_path}. "
        f"Pass --context env=<name> matching a file in {CONFIG_DIR}, "
        f"e.g. `cdk deploy --context env=dev`."
    )
config = json.loads(config_path.read_text())

# Account that owns the DynamoDB table, if it's being read cross-account
# (e.g. `cdk deploy --context dynamodb=123456789012`). Omit for an account
# that already has the table locally.
cross_account_dynamodb_account = app.node.try_get_context("dynamodb")

OrbitingDataProcessingStack(
    app,
    "OrbitingDataProcessingStack",
    description="Glue jobs, crawlers and workflows for the orbiting-data pipeline",
    dynamodb_table_name=config["DynamoDbTableName"],
    s3_bucket_name=config["S3BucketName"],
    glue_database_name=config["GlueDatabaseName"],
    create_s3_bucket=config.get("CreateS3Bucket", False),
    create_glue_database=config.get("CreateGlueDatabase", False),
    cross_account_dynamodb_account=cross_account_dynamodb_account,
)
app.synth()
