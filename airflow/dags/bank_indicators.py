import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project/"
DBT_PROJECT_DIR = "/opt/airflow/project/global_analytics/"
DBT = '/opt/airflow/dbt_venv/bin/dbt'

with DAG(
    dag_id="world_bank_indicators",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["world-bank", "indicators", "elt"],
) as dag:

    task1 = BashOperator(
        task_id="ingest_world_bank_api_data",
            bash_command=(
            "cd /opt/airflow/project && "
            "PYTHONPATH=/opt/airflow/project "
            "python -m ingestion.sources.world_bank.country_indicators"
        ),
    )

    task2 = BashOperator(
        task_id="test_dbt_models",
        bash_command=(
            f"{DBT} test "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROJECT_DIR}"
        ),    
    )

    task3 = BashOperator(
        task_id="build_dbt_models",
        bash_command=(
            f"{DBT} build "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROJECT_DIR}"
        ),
    ) 

    task1 >> task2 >> task3