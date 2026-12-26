
from datetime import datetime

from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator



@dag(
    dag_id="olist_parent_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1
)
def olist_parent_pipeline():

    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="olist_bronze_layer",
        wait_for_completion=True,
        poke_interval=30
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="olist_silver_layer",
        wait_for_completion=True,
        poke_interval=30
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="olist_gold_layer",
        wait_for_completion=True,
        poke_interval=30
    )

    # Execution order
    trigger_bronze >> trigger_silver >> trigger_gold


olist_parent_pipeline()
