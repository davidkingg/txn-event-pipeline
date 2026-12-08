"""Runs the dbt project as an Airflow DAG with astronomer-cosmos (one task per model).

Pass the enum member itself to source_rendering_behavior. Passing a string or a
different type breaks DAG parsing before any task runs, so pin the cosmos version.
"""
from datetime import datetime

from cosmos import DbtDag, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import SourceRenderingBehavior

profile = ProfileConfig(
    profile_name="txn_analytics",
    target_name="local",
    profiles_yml_filepath="/opt/airflow/dbt/profiles.yml",
)

analytics_dbt = DbtDag(
    dag_id="analytics_dbt",
    project_config=ProjectConfig("/opt/airflow/dbt"),
    profile_config=profile,
    render_config=RenderConfig(source_rendering_behavior=SourceRenderingBehavior.ALL),
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
)
