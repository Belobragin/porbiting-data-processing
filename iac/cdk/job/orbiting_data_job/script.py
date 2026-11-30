import re
import sys
from decimal import Decimal

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import ApplyMapping, Filter
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, date_format, to_date

DYNAMODB_TABLE_NAME = "orbiting-data"
# Matches `${ProjectName}-ml-proc-ddb-read-role` in OrbitaPermanentResourceTemplate.yml,
# where ProjectName="orbita". Update this if that template's ProjectName ever changes.
CROSS_ACCOUNT_DDB_ROLE_NAME = "orbita-ml-proc-ddb-read-role"
DYNAMODB_ITEM_FIELDS = [
    "mean_anomaly",
    "date",
    "inclination",
    "right_ascension",
    "argument_of_perigee",
    "intl_designator",
    "eccentricity",
    "bstar_drag_term",
    "mean_motion",
    "sat_id",
    "satellite_name",
]


def _get_optional_arg(name):
    """Read an optional --name value argument without getResolvedOptions'
    hard failure when the job isn't given that argument at all."""
    flag = f"--{name}"
    if flag in sys.argv:
        return sys.argv[sys.argv.index(flag) + 1]
    return None


def _to_plain_value(value):
    return float(value) if isinstance(value, Decimal) else value


def _get_dynamodb_table(dynamodb_account):
    """Table resource for the local account, or for dynamodb_account via the
    read-only cross-account role when the --dynamodb_account argument is set."""
    if not dynamodb_account:
        return boto3.resource("dynamodb").Table(DYNAMODB_TABLE_NAME)

    role_arn = f"arn:aws:iam::{dynamodb_account}:role/{CROSS_ACCOUNT_DDB_ROLE_NAME}"
    credentials = boto3.client("sts").assume_role(
        RoleArn=role_arn,
        RoleSessionName="orbiting-data-job",
    )["Credentials"]
    dynamodb = boto3.resource(
        "dynamodb",
        aws_access_key_id=credentials["AccessKeyId"],
        aws_secret_access_key=credentials["SecretAccessKey"],
        aws_session_token=credentials["SessionToken"],
    )
    return dynamodb.Table(DYNAMODB_TABLE_NAME)


def _scan_table(table):
    """Scan the whole table, keeping only the columns the rest of this script
    needs, with DynamoDB's Decimal numbers converted to plain floats."""
    rows = []
    scan_kwargs = {}
    while True:
        response = table.scan(**scan_kwargs)
        for item in response.get("Items", []):
            rows.append(
                {field: _to_plain_value(item.get(field)) for field in DYNAMODB_ITEM_FIELDS}
            )
        if "LastEvaluatedKey" not in response:
            break
        scan_kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
    return rows


args = getResolvedOptions(sys.argv, ["JOB_NAME"])
dynamodb_account = _get_optional_arg("dynamodb_account")

sc = SparkContext()
glue_context = GlueContext(sc)
job = Job(glue_context)
job.init(args["JOB_NAME"], args)


# Read the source DynamoDB table: via the local Glue Catalog table when reading
# the same account, or via a direct (optionally cross-account) boto3 Scan when
# --dynamodb_account is set, since Glue's catalog-based DynamoDB connector has
# no way to use assumed-role credentials for a table in another account.
if dynamodb_account:
    rows = _scan_table(_get_dynamodb_table(dynamodb_account))
    source_frame = DynamicFrame.fromDF(
        glue_context.spark_session.createDataFrame(rows),
        glue_context,
        "source_frame",
    )
else:
    source_frame = glue_context.create_dynamic_frame.from_catalog(
        database="orbiting-data",
        table_name="orbiting_data",
        transformation_ctx="source_frame",
    )



# Select and rename source columns.
mapped_frame = ApplyMapping.apply(
    frame=source_frame,
    mappings=[
        ("mean_anomaly", "double", "mean_anomaly", "double"),
        ("date", "string", "orbiting_date", "string"),
        ("inclination", "double", "inclination", "double"),
        ("right_ascension", "double", "right_ascension", "double"),
        (
            "argument_of_perigee",
            "double",
            "argument_of_perigee",
            "double",
        ),
        ("intl_designator", "string", "intl_designator", "string"),
        ("eccentricity", "double", "eccentricity", "double"),
        ("bstar_drag_term", "double", "bstar_drag_term", "double"),
        ("mean_motion", "double", "mean_motion", "double"),
        ("sat_id", "string", "sat_id", "string"),
        ("satellite_name", "string", "satellite_name", "string"),
    ],
    transformation_ctx="mapped_frame",
)


# Parse DD-MM-YYYY and create a monthly partition column.
transformed_df = (
    mapped_frame.toDF()
    .withColumn(
        "orbiting_date",
        to_date(col("orbiting_date"), "dd-MM-yyyy"),
    )
    .withColumn(
        "month_year",
        date_format(col("orbiting_date"), "yyyy-MM"),
    )
)

transformed_frame = DynamicFrame.fromDF(
    transformed_df,
    glue_context,
    "transformed_frame",
)


# Preserve the existing sat_id filter.
filtered_frame = Filter.apply(
    frame=transformed_frame,
    f=lambda row: bool(re.match("[^0]+", row["sat_id"])),
    transformation_ctx="filtered_frame",
)


# Write partitions such as month_year=2026-01.
target = glue_context.getSink(
    path="s3://orbiting-data-for-glue/cleaned",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=["month_year"],
    enableUpdateCatalog=True,
    transformation_ctx="target",
)

target.setCatalogInfo(
    catalogDatabase="orbiting-data",
    catalogTableName="data_parquet",
)

target.setFormat(
    "glueparquet",
    compression="uncompressed",
)

target.writeFrame(filtered_frame)

job.commit()
