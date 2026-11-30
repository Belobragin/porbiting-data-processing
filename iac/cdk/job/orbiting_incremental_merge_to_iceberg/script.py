import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql.functions import col, date_format, row_number


STAGING_PATH = "s3://orbiting-data-for-glue/incremental-staging/"
ICEBERG_WAREHOUSE = "s3://orbiting-data-for-glue/iceberg/"
ICEBERG_TABLE = "glue_catalog.`orbiting-data`.orbiting_data_iceberg"

ICEBERG_COLUMNS = [
    "intl_designator",
    "satellite_name",
    "inclination",
    "orbiting_date",
    "argument_of_perigee",
    "right_ascension",
    "mean_anomaly",
    "bstar_drag_term",
    "sat_id",
    "eccentricity",
    "mean_motion",
    "month_year",
]


args = getResolvedOptions(sys.argv, ["JOB_NAME"])

conf = SparkConf()
conf.set(
    "spark.sql.extensions",
    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
)
conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
conf.set(
    "spark.sql.catalog.glue_catalog.catalog-impl",
    "org.apache.iceberg.aws.glue.GlueCatalog",
)
conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
conf.set("spark.sql.catalog.glue_catalog.warehouse", ICEBERG_WAREHOUSE)
# Required because the database name "orbiting-data" contains a hyphen.
conf.set("spark.sql.catalog.glue_catalog.glue.skip-name-validation", "true")

sc = SparkContext(conf=conf)
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)


# Bookmark limits the read to staging files written since the last successful run.
staging_df = glue_context.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [STAGING_PATH], "recurse": True},
    format="parquet",
    transformation_ctx="staging_source",
).toDF()

if not staging_df.columns or staging_df.isEmpty():
    job.commit()
    sys.exit(0)


latest_change = Window.partitionBy("sat_id", "orbiting_date").orderBy(
    col("write_timestamp_micros").desc()
)

increments_df = (
    staging_df.withColumn("orbiting_date", col("orbiting_date").cast("date"))
    .filter(col("sat_id").isNotNull() & col("orbiting_date").isNotNull())
    .withColumn("rn", row_number().over(latest_change))
    .filter(col("rn") == 1)
    .withColumn("month_year", date_format(col("orbiting_date"), "yyyy-MM"))
    .select(*ICEBERG_COLUMNS)
)

increments_df.createOrReplaceTempView("increments")

spark.sql(
    f"""
    MERGE INTO {ICEBERG_TABLE} AS target
    USING increments AS source
    ON target.sat_id = source.sat_id
       AND target.orbiting_date = source.orbiting_date
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)
