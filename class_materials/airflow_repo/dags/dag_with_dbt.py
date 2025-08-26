import os
from datetime import datetime

from airflow.decorators import dag
from cosmos import (DbtTaskGroup, ExecutionConfig, ExecutionMode, LoadMode,
                    ProfileConfig, ProjectConfig, RenderConfig)
from cosmos.constants import InvocationMode, TestBehavior

default_args = {
    "start_date": datetime(2025, 4, 15),
    "end_date": datetime(2025, 4, 15),
}
dag_args = {
    "default_args": default_args,
    "schedule_interval": "@daily",
    "max_active_runs": 1,
    "max_active_tasks": 1,
}
time_zone = "Asia/Seoul"


@dag(dag_id="dag_with_dbt", **dag_args)
def dbt_test():
    tg = DbtTaskGroup(
        project_config=ProjectConfig(
            manifest_path=os.path.join("/usr/local/dbt_repo", "target", "manifest.json"),
            project_name="my_first_dbt_project",
        ),
        profile_config=ProfileConfig(
            profile_name="my_first_dbt_project",
            target_name="prod",
            profiles_yml_filepath=os.path.join("/usr/local/dbt_repo", "profiles", "profiles.yml"),
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_EACH,
            select=[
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
    # from airflow.operators.empty import EmptyOperator
    # a = EmptyOperator(
    #     task_id="some_task",
    # )
    # a >> tg.tasks_map["model.my_first_dbt_project.price_of_kospi200_daily_inc3"]

dbt_test()