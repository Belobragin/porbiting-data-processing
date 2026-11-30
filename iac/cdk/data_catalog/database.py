from aws_cdk import Stack
from aws_cdk import aws_glue as glue
from constructs import Construct


class GlueDatabase(Construct):
    """Glue Data Catalog database holding every table used by the
    orbiting-data pipeline (data_parquet, incremental-data,
    orbiting_data_iceberg, etc.). Crawlers/jobs only ever reference it by
    name; this is the one place that actually creates it.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        database_name: str,
        description: str = "database for orbiting-data",
    ) -> None:
        super().__init__(scope, construct_id)

        self.database = glue.CfnDatabase(
            self,
            "Database",
            catalog_id=Stack.of(self).account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=database_name,
                description=description,
            ),
        )
