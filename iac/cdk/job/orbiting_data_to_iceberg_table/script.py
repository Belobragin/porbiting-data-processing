import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1790694515751 = glueContext.create_dynamic_frame.from_catalog(database="orbiting-data", table_name="data_parquet", transformation_ctx="AWSGlueDataCatalog_node1790694515751")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=AWSGlueDataCatalog_node1790694515751, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1790680736761", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
additional_options = {}
tables_collection = spark.catalog.listTables("orbiting-data")
table_names_in_db = [table.name for table in tables_collection]
table_exists = "orbiting_data_iceberg" in table_names_in_db
if table_exists:
    AmazonS3_node1790694557160_df = AWSGlueDataCatalog_node1790694515751.toDF()
    AmazonS3_node1790694557160_df.sortWithinPartitions("month_year") \
        .writeTo("glue_catalog.`orbiting-data`.`orbiting_data_iceberg`") \
        .tableProperty("format-version", "2") \
        .tableProperty("location", "s3://orbiting-data-for-glue/iceberg/orbiting-data/orbiting_data_iceberg") \
        .tableProperty("write.parquet.compression-codec", "gzip") \
        .options(**additional_options) \
        .partitionedBy("month_year").append()
else:
    AmazonS3_node1790694557160_df = AWSGlueDataCatalog_node1790694515751.toDF()
    AmazonS3_node1790694557160_df.sortWithinPartitions("month_year") \
        .writeTo("glue_catalog.`orbiting-data`.`orbiting_data_iceberg`") \
        .tableProperty("format-version", "2") \
        .tableProperty("location", "s3://orbiting-data-for-glue/iceberg/orbiting-data/orbiting_data_iceberg") \
        .tableProperty("write.parquet.compression-codec", "gzip") \
        .options(**additional_options) \
        .partitionedBy("month_year").create()

job.commit()
