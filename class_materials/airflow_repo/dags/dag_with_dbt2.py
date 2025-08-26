from datetime import datetime
from airflow.decorators import dag

import os
from cosmos import (
    ProjectConfig,
    ProfileConfig,
    ExecutionConfig,
    ExecutionMode,
    DbtTaskGroup,
    ProjectConfig, ProfileConfig, RenderConfig, ExecutionConfig, ExecutionMode, LoadMode
)
from cosmos.constants import TestBehavior, InvocationMode
from airflow.operators.empty import EmptyOperator



default_args = {
    "start_date": datetime(2025, 4, 13),
    "end_date": datetime(2025, 4, 17),
}
dag_args = {
    "default_args": default_args,
    "schedule_interval": "@daily",
    "max_active_runs": 1,
    "max_active_tasks": 1,
}
time_zone = "Asia/Seoul"

@dag(dag_id="dag_with_dbt2", **dag_args)
def dbt_test2():
    vars = {
        "end_dt": "{{ data_interval_end.in_timezone('Asia/Seoul').strftime('%Y-%m-%d') }}"
    }

    tg = DbtTaskGroup(
        group_id="model_group",
        project_config=ProjectConfig(
            manifest_path=os.path.join("/usr/local/dbt_repo", "target", "manifest.json"),
            project_name="my_first_dbt_project",
            dbt_vars=vars,
        ),
        profile_config=ProfileConfig(
            profile_name="my_first_dbt_project",
            target_name="dev",
            profiles_yml_filepath=os.path.join("/usr/local/dbt_repo", "profiles", "profiles.yml"),
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_EACH,
            select=[
                # "config.tags:kr",
                # "config.meta.maturity:develop"
                # "models/incremental1"
                # "+price_of_kospi200_daily",

                "+price_of_kospi200_daily_inc3",
                # "resource_type:seed",
            ],
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            invocation_mode=InvocationMode.DBT_RUNNER,
            dbt_project_path="/usr/local/dbt_repo"
        ),
        operator_args={
            "install_deps": True
        },
    )


dbt_test2()