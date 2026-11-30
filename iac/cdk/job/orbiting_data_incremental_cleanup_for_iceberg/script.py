import re
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection
from awsglue.job import Job
from awsglue.transforms import ApplyMapping, Filter, SelectFromCollection
from awsglue.utils import getResolvedOptions
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.context import SparkContext


# Script generated for node Custom Transform
def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection
    from pyspark.sql.functions import col, concat, lit, quarter, to_date, year

    input_frame = dfc.select(list(dfc.keys())[0])

    output_df = (
        input_frame.toDF()
        .withColumn(
            "orbiting_date",
            to_date(col("orbiting_date"), "dd-MM-yyyy"),
        )
        .withColumn(
            "quarter_year",
            concat(
                year(col("orbiting_date")).cast("string"),
                lit("-Q"),
                quarter(col("orbiting_date")).cast("string"),
            ),
        )
    )

    output_frame = DynamicFrame.fromDF(
        output_df,
        glueContext,
        "quarterly_data",
    )

    return DynamicFrameCollection(
        {"quarterly_data": output_frame},
        glueContext,
    )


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

# Script generated for node Amazon S3
AmazonS3_node1790626381447 = glueContext.create_dynamic_frame.from_catalog(database="orbiting-data", table_name="incremental-data", transformation_ctx="AmazonS3_node1790626381447")

# Script generated for node Flatten
Flatten_node1790627818163 = AmazonS3_node1790626381447.gs_flatten()

# Script generated for node Change Schema
ChangeSchema_node1790421099947 = ApplyMapping.apply(frame=Flatten_node1790627818163, mappings=[("`Metadata.WriteTimestampMicros.N`", "string", "write_timestamp_micros", "long"), ("`Keys.sat_key.S`", "string", "sat_key", "string"), ("`NewImage.argument_of_perigee.N`", "string", "argument_of_perigee", "double"), ("`NewImage.bstar_drag_term.N`", "string", "bstar_drag_term", "double"), ("`NewImage.date.S`", "string", "orbiting_date", "string"), ("`NewImage.eccentricity.N`", "string", "eccentricity", "double"), ("`NewImage.inclination.N`", "string", "inclination", "double"), ("`NewImage.intl_designator.S`", "string", "intl_designator", "string"), ("`NewImage.mean_anomaly.N`", "string", "mean_anomaly", "double"), ("`NewImage.mean_motion.N`", "string", "mean_motion", "double"), ("`NewImage.name.S`", "string", "name", "string"), ("`NewImage.right_ascension.N`", "string", "right_ascension", "double"), ("`NewImage.sat_id.S`", "string", "sat_id", "string"), ("`NewImage.satellite_name.S`", "string", "satellite_name", "string")], transformation_ctx="ChangeSchema_node1790421099947")

# Script generated for node Custom Transform
CustomTransform_node1790437144061 = MyTransform(glueContext, DynamicFrameCollection({"ChangeSchema_node1790421099947": ChangeSchema_node1790421099947}, glueContext))

# Script generated for node Select From Collection
SelectFromCollection_node1790437365974 = SelectFromCollection.apply(dfc=CustomTransform_node1790437144061, key=list(CustomTransform_node1790437144061.keys())[0], transformation_ctx="SelectFromCollection_node1790437365974")

# Script generated for node Filter
Filter_node1790436669090 = Filter.apply(frame=SelectFromCollection_node1790437365974, f=lambda row: (bool(re.match("[^0]+", row["sat_id"]))), transformation_ctx="Filter_node1790436669090")

# Script generated for node Target S3 bucket
EvaluateDataQuality().process_rows(frame=Filter_node1790436669090, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1790420335697", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
TargetS3bucket_node1790421739691 = glueContext.write_dynamic_frame.from_options(frame=Filter_node1790436669090, connection_type="s3", format="glueparquet", connection_options={"path": "s3://orbiting-data-for-glue/incremental-staging/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="TargetS3bucket_node1790421739691")

job.commit()
