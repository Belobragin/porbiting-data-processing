from typing import Optional

from aws_cdk import aws_glue as glue
from constructs import Construct

from crawler.orbiting_incremental_crawler.crawler import OrbitingIncrementalCrawler
from data_catalog.database import GlueDatabase
from job.orbiting_data_incremental_cleanup_for_iceberg.job import (
    OrbitingDataIncrementalCleanupJob,
)
from job.orbiting_incremental_merge_to_iceberg.job import (
    OrbitingIncrementalMergeToIcebergJob,
)
from job.transfer_incremental_data_inside_s3.job import TransferIncrementalDataJob


class OrbitingRegularWorkflow(Construct):
    """On-demand, idempotent workflow: transfer new raw DynamoDB export files,
    crawl them, clean the increment, then MERGE it into the Iceberg table.

    Jobs are implemented as standalone constructs under ../job/ and simply
    imported here; changing a job's logic only touches its own module.
    """

    WORKFLOW_NAME = "orbiting-regular-wf"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        role_arn: str,
        glue_assets_bucket: str,
        s3_bucket_name: str,
        database_name: str,
        region: str,
        database: Optional[GlueDatabase] = None,
    ) -> None:
        super().__init__(scope, construct_id)

        workflow = glue.CfnWorkflow(
            self,
            "Workflow",
            name=self.WORKFLOW_NAME,
            description="regular processing and analysis of orbiting data",
        )

        transfer_job = TransferIncrementalDataJob(
            self,
            "TransferJob",
            role_arn=role_arn,
            glue_assets_bucket=glue_assets_bucket,
        )
        crawler = OrbitingIncrementalCrawler(
            self,
            "Crawler",
            role_arn=role_arn,
            database_name=database_name,
            s3_bucket_name=s3_bucket_name,
        )
        if database is not None:
            crawler.crawler.add_dependency(database.database)
        cleanup_job = OrbitingDataIncrementalCleanupJob(
            self,
            "CleanupJob",
            role_arn=role_arn,
            glue_assets_bucket=glue_assets_bucket,
            region=region,
        )
        merge_job = OrbitingIncrementalMergeToIcebergJob(
            self,
            "MergeJob",
            role_arn=role_arn,
            glue_assets_bucket=glue_assets_bucket,
        )

        start_trigger = glue.CfnTrigger(
            self,
            "StartTrigger",
            name="start-trigger",
            type="ON_DEMAND",
            workflow_name=workflow.name,
            actions=[glue.CfnTrigger.ActionProperty(job_name=transfer_job.JOB_NAME)],
        )
        start_trigger.add_dependency(workflow)
        start_trigger.add_dependency(transfer_job.job)

        after_transfer_trigger = glue.CfnTrigger(
            self,
            "AfterTransferTrigger",
            name="after-incremental-data-collected",
            type="CONDITIONAL",
            workflow_name=workflow.name,
            description="after data are transfered to /data older",
            start_on_creation=True,
            actions=[glue.CfnTrigger.ActionProperty(crawler_name=crawler.CRAWLER_NAME)],
            predicate=glue.CfnTrigger.PredicateProperty(
                logical="ANY",
                conditions=[
                    glue.CfnTrigger.ConditionProperty(
                        logical_operator="EQUALS",
                        job_name=transfer_job.JOB_NAME,
                        state="SUCCEEDED",
                    )
                ],
            ),
        )
        after_transfer_trigger.add_dependency(crawler.crawler)
        after_transfer_trigger.add_dependency(transfer_job.job)

        after_crawl_trigger = glue.CfnTrigger(
            self,
            "AfterCrawlTrigger",
            name="after-oerbiting-incremental-crawler",
            type="CONDITIONAL",
            workflow_name=workflow.name,
            description="on orbiting incremental data crawled well",
            start_on_creation=True,
            actions=[glue.CfnTrigger.ActionProperty(job_name=cleanup_job.JOB_NAME)],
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
        after_crawl_trigger.add_dependency(cleanup_job.job)
        after_crawl_trigger.add_dependency(crawler.crawler)

        after_cleanup_trigger = glue.CfnTrigger(
            self,
            "AfterCleanupTrigger",
            name="after-incremental-cleanup",
            type="CONDITIONAL",
            workflow_name=workflow.name,
            start_on_creation=True,
            actions=[glue.CfnTrigger.ActionProperty(job_name=merge_job.JOB_NAME)],
            predicate=glue.CfnTrigger.PredicateProperty(
                logical="AND",
                conditions=[
                    glue.CfnTrigger.ConditionProperty(
                        logical_operator="EQUALS",
                        job_name=cleanup_job.JOB_NAME,
                        state="SUCCEEDED",
                    )
                ],
            ),
        )
        after_cleanup_trigger.add_dependency(merge_job.job)
        after_cleanup_trigger.add_dependency(cleanup_job.job)
