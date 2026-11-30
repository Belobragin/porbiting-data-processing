from aws_cdk import aws_glue as glue
from constructs import Construct


class OrbitingIncrementalCrawler(Construct):
    """Crawls newly transferred raw DynamoDB export files under
    s3://<bucket>/raw/dynamodb-incremental/data/, registering tables prefixed
    with "incremental-" (e.g. "incremental-data").
    """

    CRAWLER_NAME = "orbiting-incremental-crawler"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        database_name: str,
        s3_bucket_name: str,
    ) -> None:
        super().__init__(scope, construct_id)

        self.crawler = glue.CfnCrawler(
            self,
            "Crawler",
            name=self.CRAWLER_NAME,
            role=role_arn,
            database_name=database_name,
            table_prefix="incremental-",
            targets=glue.CfnCrawler.TargetsProperty(
                s3_targets=[
                    glue.CfnCrawler.S3TargetProperty(
                        path=f"s3://{s3_bucket_name}/raw/dynamodb-incremental/data"
                    )
                ]
            ),
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="UPDATE_IN_DATABASE",
                delete_behavior="LOG",
            ),
            recrawl_policy=glue.CfnCrawler.RecrawlPolicyProperty(
                recrawl_behavior="CRAWL_EVERYTHING"
            ),
            configuration='{"Version":1.0,"CreatePartitionIndex":true}',
        )
