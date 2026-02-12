from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator
@dag(
        dag_id="operators_dag",
)
def operators_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")
# using bash operator to run a bash command
# 1st way
    @task.bash
    def run_after_loop():
        return "echo https://airflow.apache.org/"
# 2nd way
    also_run_this = BashOperator(
        task_id="also_run_this",
        bash_command="echo https://airflow.apache.org/"
    )
# Define the task dependencies
    first=first_task()
    second=second_task()
    third=run_after_loop()
    bash=also_run_this()
    first >> second >> third >> bash
# Instantiate the DAG
operators_dag()