"""
# staka_abstimmungen_archiv
Manually triggered DAG that uploads all past polls (2015 until yesterday) to the FTP folders of the test and live datasets:

- [100343](https://data.bs.ch/explore/dataset/100343) (Details, test)
- [100344](https://data.bs.ch/explore/dataset/100344) (Kennzahlen, test)
- [100345](https://data.bs.ch/explore/dataset/100345) (Details)
- [100346](https://data.bs.ch/explore/dataset/100346) (Kennzahlen)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

from common_variables import COMMON_ENV_VARS

default_args = {
    "owner": "jonas.bieri",
    "depend_on_past": False,
    "start_date": datetime(2024, 1, 29),
    "email": Variable.get("EMAIL_RECEIVERS"),
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    "staka_abstimmungen_archiv",
    description="Upload all past Abstimmungen to the FTP folders",
    default_args=default_args,
    schedule=None,
    catchup=False,
) as dag:
    dag.doc_md = __doc__
    upload_archive = DockerOperator(
        task_id="upload-archive",
        image="ghcr.io/opendatabs/data-processing/staka_abstimmungen:latest",
        force_pull=True,
        api_version="auto",
        auto_remove="force",
        mount_tmp_dir=False,
        command="uv run -m etl --archive",
        private_environment=COMMON_ENV_VARS,
        container_name="staka_abstimmungen_archiv",
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        tty=True,
        mounts=[
            Mount(
                source="/mnt/OGD-DataExch/StatA/Wahlen-Abstimmungen",
                target="/code/data",
                type="bind",
            ),
        ],
    )
