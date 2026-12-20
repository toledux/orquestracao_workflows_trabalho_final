from prefect import flow
from prefect.schedules import Cron

import config


if __name__ == "__main__":
    flow.from_source(
        source="/app",
        entrypoint="pipeline_medalhao.py:worldbank_pipeline",
    ).deploy(
        name="worldbank-daily-deployment",
        work_pool_name=config.PREFECT_WORK_POOL,
        schedules=[Cron(config.FLOW_CRON, timezone=config.FLOW_TIMEZONE)],
        tags=["worldbank", "macroeconomia", "medalhao"],
        description="Orquestra diariamente Bronze -> Silver -> Gold da World Bank API v2.",
    )

    flow.from_source(
        source="/app",
        entrypoint="pipeline_medalhao.py:bronze_flow",
    ).deploy(
        name="worldbank-bronze-deployment",
        work_pool_name=config.PREFECT_WORK_POOL,
        tags=["worldbank", "bronze"],
    )

    flow.from_source(
        source="/app",
        entrypoint="pipeline_medalhao.py:silver_flow",
    ).deploy(
        name="worldbank-silver-deployment",
        work_pool_name=config.PREFECT_WORK_POOL,
        tags=["worldbank", "silver"],
    )

    flow.from_source(
        source="/app",
        entrypoint="pipeline_medalhao.py:gold_flow",
    ).deploy(
        name="worldbank-gold-deployment",
        work_pool_name=config.PREFECT_WORK_POOL,
        tags=["worldbank", "gold"],
    )
