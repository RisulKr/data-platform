import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project/"
DBT_PROJECT_DIR = "/opt/airflow/project/global_analytics/"
DBT = '/opt/airflow/dbt_venv/bin/dbt'

with DAG(
    dag_id="TMDB_api_ingestion",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["world-bank", "indicators", "elt"],
) as dag:

    load_actors_s3 = BashOperator(
        task_id="load_actors_s3",
            bash_command=(
            "cd /opt/airflow/project && "
            "PYTHONPATH=/opt/airflow/project "
            "python -m ingestion.sources.tmdb.extract_movie_actors"
        ),
    )

    load_movie_genres_s3 = BashOperator(
        task_id="load_movie_genres_s3",
            bash_command=(
            "cd /opt/airflow/project && "
            "PYTHONPATH=/opt/airflow/project "
            "python -m ingestion.sources.tmdb.extract_movie_genres"
        ),
    )

    load_popular_movies_s3 = BashOperator(
        task_id="load_popular_movies_s3",
            bash_command=(
            "cd /opt/airflow/project && "
            "PYTHONPATH=/opt/airflow/project "
            "python -m ingestion.sources.tmdb.extract_popular_movies"
        ),
    )
    
    load_actors_s3 >> load_movie_genres_s3 >> load_popular_movies_s3
    