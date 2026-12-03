from pathlib import Path

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.timetables.base import TimeRestriction


def test_dag_runs_after_0700_wib_with_three_tasks():
    dag_file = Path(__file__).resolve().parents[1] / "dags"
    bag = DagBag(dag_folder=str(dag_file), include_examples=False)
    assert not bag.import_errors
    dag = bag.dags["jakarta_weather_daily"]
    assert {task.task_id for task in dag.tasks} == {"extract", "transform", "load"}
    assert dag.get_task("extract").downstream_task_ids == {"transform"}
    assert dag.get_task("transform").downstream_task_ids == {"load"}
    assert dag.get_task("extract").retries == 3

    first_run = dag.timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(
            earliest=pendulum.datetime(2025, 1, 1, 7, tz="Asia/Jakarta"),
            latest=None,
            catchup=True,
        ),
    )
    assert first_run.run_after == pendulum.datetime(2025, 1, 2, 7, tz="Asia/Jakarta")
    assert first_run.data_interval.end == first_run.run_after
