from datetime import datetime, timezone

from airflow.decorators import dag, task
from apartments.notifications import notify_task_failure

DAYS = 14


@dag(
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args={
        "on_failure_callback": notify_task_failure,
    },
    tags=["maintenance"],
)
def maintenance():
    @task.bash
    def cleanup_logs() -> str:
        return f'find /opt/airflow/logs -type f -name "*.log" -mtime +{DAYS} -print -delete && find /opt/airflow/logs -type d -empty -delete'

    @task.bash
    def cleanup_metadata_db() -> str:
        return (
            "airflow db clean --clean-before-timestamp '{{ macros.ds_add(ds, -"
            + str(DAYS)
            + ") }}' --yes"
        )

    cleanup_logs()
    cleanup_metadata_db()


dag_instance = maintenance()
