from aws_cdk import aws_glue as glue
from constructs import Construct


class OrbitingDataCrawler(Construct):
    """Crawls the orbiting-data DynamoDB table to (re)discover its schema."""

    CRAWLER_NAME = "orbiting-data"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        database_name: str,
        dynamodb_table_name: str,
    ) -> None:
        super().__init__(scope, construct_id)

        self.crawler = glue.CfnCrawler(
            self,
            "Crawler",
            name=self.CRAWLER_NAME,
            role=role_arn,
            database_name=database_name,
            description="orbiting data crawler with schema inheritance and all table scan",
            targets=glue.CfnCrawler.TargetsProperty(
                dynamo_db_targets=[
                    glue.CfnCrawler.DynamoDBTargetProperty(
                        path=dynamodb_table_name,
                        scan_all=True,
                    )
                ]
            ),
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="LOG",
                delete_behavior="LOG",
            ),
            recrawl_policy=glue.CfnCrawler.RecrawlPolicyProperty(
                recrawl_behavior="CRAWL_EVERYTHING"
            ),
        )
