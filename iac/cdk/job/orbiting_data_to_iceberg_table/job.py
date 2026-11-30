from pathlib import Path

from aws_cdk import aws_glue as glue
from aws_cdk import aws_s3_assets as s3_assets
from constructs import Construct

SCRIPT_PATH = Path(__file__).parent / "script.py"


class OrbitingDataToIcebergTableJob(Construct):
    """Creates (once) and appends to the orbiting_data_iceberg table from the
    full data_parquet snapshot. Bookmarks are disabled: data_parquet is fully
    rewritten by orbiting-data-job on every run, not incrementally appended,
    so a bookmarked read here would silently skip whole partitions.
    """

    JOB_NAME = "orbiting-data-to-iceberg-table"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
    ) -> None:
        super().__init__(scope, construct_id)

        script_asset = s3_assets.Asset(self, "Script", path=str(SCRIPT_PATH))

        self.job = glue.CfnJob(
            self,
            "Job",
            name=self.JOB_NAME,
            description="create iceberg table and put there overall data but increments",
            role=role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                script_location=script_asset.s3_object_url,
                python_version="3",
            ),
            default_arguments={
                "--job-language": "python",
                "--job-bookmark-option": "job-bookmark-disable",
                "--datalake-formats": "iceberg",
                "--enable-glue-datacatalog": "",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-job-insights": "true",
                "--enable-observability-metrics": "true",
                "--enable-metrics": "",
                "--enable-spark-ui": "true",
                "--TempDir": f"s3://{glue_assets_bucket}/temporary/",
                "--spark-event-logs-path": f"s3://{glue_assets_bucket}/sparkHistoryLogs/",
                "--conf": (
                    "spark.eventLog.rolling.enabled=true "
                    "--conf spark.sql.catalog.glue_catalog.glue.skip-name-validation=true "
                    "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
                    "--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog "
                    "--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog "
                    "--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
                    "--conf spark.sql.catalog.glue_catalog.warehouse=file:///tmp/spark-warehouse"
                ),
            },
            glue_version="5.1",
            worker_type="G.1X",
            number_of_workers=10,
            timeout=30,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
        )
