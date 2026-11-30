from typing import Optional

from aws_cdk import aws_glue as glue
from constructs import Construct

from crawler.orbiting_data.crawler import OrbitingDataCrawler
from data_catalog.database import GlueDatabase
from data_catalog.raw_data_table import RawDataTable
from job.orbiting_data_job.job import OrbitingDataJob
from job.orbiting_data_to_iceberg_table.job import OrbitingDataToIcebergTableJob


class OrbitingStartWorkflow(Construct):
    """Run-once workflow: crawl the DynamoDB table, clean it into Parquet,
    then create/populate the Iceberg table from a full snapshot.

    Jobs are implemented as standalone constructs under ../job/ and simply
    imported here; changing a job's logic only touches its own module.
    """

    WORKFLOW_NAME = "orbiting-start-wf"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
        database_name: str,
        dynamodb_table_name: str,
        database: Optional[GlueDatabase] = None,
        cross_account_dynamodb_account: Optional[str] = None,
    ) -> None:
        super().__init__(scope, construct_id)

        workflow = glue.CfnWorkflow(self, "Workflow", name=self.WORKFLOW_NAME)

        # The "orbiting-data" crawler only works for a DynamoDB table in this same
        # account (Glue crawlers can't target cross-account DynamoDB tables). In
        # that mode, publish the known-rigid TLE schema as a hardcoded Catalog
        # table instead (for Athena/other jobs/Lake Formation) - orbiting-data-job
        # itself still reads via its own direct cross-account Scan either way.
        cross_account_mode = bool(cross_account_dynamodb_account)

        crawler = None
        if not cross_account_mode:
            crawler = OrbitingDataCrawler(
                self,
                "Crawler",
                role_arn=role_arn,
                database_name=database_name,
                dynamodb_table_name=dynamodb_table_name,
            )
            if database is not None:
                crawler.crawler.add_dependency(database.database)
        else:
            raw_data_table = RawDataTable(
                self,
                "RawDataTable",
                database_name=database_name,
                dynamodb_table_name=dynamodb_table_name,
                dynamodb_account=cross_account_dynamodb_account,
            )
            if database is not None:
                raw_data_table.table.add_dependency(database.database)

        clean_job = OrbitingDataJob(
            self,
            "CleanJob",
            role_arn=role_arn,
            glue_assets_bucket=glue_assets_bucket,
            cross_account_dynamodb_account=cross_account_dynamodb_account,
        )
        iceberg_job = OrbitingDataToIcebergTableJob(
            self,
            "IcebergJob",
            role_arn=role_arn,
            glue_assets_bucket=glue_assets_bucket,
        )

        if cross_account_mode:
            start_trigger = glue.CfnTrigger(
                self,
                "StartTrigger",
                name="start trigger",
                type="ON_DEMAND",
                workflow_name=workflow.name,
                description="cross-account mode: no local table to crawl, go straight to the clean job",
                actions=[glue.CfnTrigger.ActionProperty(job_name=clean_job.JOB_NAME)],
            )
            start_trigger.add_dependency(workflow)
            start_trigger.add_dependency(clean_job.job)
        else:
            start_trigger = glue.CfnTrigger(
                self,
                "StartTrigger",
                name="start trigger",
                type="ON_DEMAND",
                workflow_name=workflow.name,
                actions=[glue.CfnTrigger.ActionProperty(crawler_name=crawler.CRAWLER_NAME)],
            )
            start_trigger.add_dependency(workflow)
            start_trigger.add_dependency(crawler.crawler)

            after_crawl_trigger = glue.CfnTrigger(
                self,
                "AfterCrawlTrigger",
                name="after-dynamodb-table-crawl",
                type="CONDITIONAL",
                workflow_name=workflow.name,
                description="after crawler inherited schema of orbiting data",
                start_on_creation=True,
                actions=[glue.CfnTrigger.ActionProperty(job_name=clean_job.JOB_NAME)],
                predicate=glue.CfnTrigger.PredicateProperty(
                    logical="ANY",
                    conditions=[
                        glue.CfnTrigger.ConditionProperty(
                            logical_operator="EQUALS",
                            crawler_name=crawler.CRAWLER_NAME,
                            crawl_state="SUCCEEDED",
                        )
                    ],
                ),
            )
            after_crawl_trigger.add_dependency(clean_job.job)
            after_crawl_trigger.add_dependency(crawler.crawler)


        after_clean_trigger = glue.CfnTrigger(
            self,
            "AfterCleanTrigger",
            name="after-data-clean",
            type="CONDITIONAL",
            workflow_name=workflow.name,
            description="put data to iceberg table after cleaning",
            start_on_creation=True,
            actions=[glue.CfnTrigger.ActionProperty(job_name=iceberg_job.JOB_NAME)],
            predicate=glue.CfnTrigger.PredicateProperty(
                logical="ANY",
                conditions=[
                    glue.CfnTrigger.ConditionProperty(
                        logical_operator="EQUALS",
                        job_name=clean_job.JOB_NAME,
                        state="SUCCEEDED",
                    )
                ],
            ),
        )
        after_clean_trigger.add_dependency(iceberg_job.job)
        after_clean_trigger.add_dependency(clean_job.job)
