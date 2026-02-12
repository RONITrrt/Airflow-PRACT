# start_date (Required): The date and time when the DAG should start running. This is typically set to a past date to allow the DAG to run immediately upon deployment.
#end_date (optional)
#catchup (optional): it is used to tell airfloe to run the dag for missed intervals
# schedule (Required): The schedule on which the DAG should run. This can be defined using a cron expression, a timedelta object, or one of Airflow's preset schedules (e.g., @daily, @hourly).
  # presets: @once, @hourly, @daily, @weekly, @monthly, @yearly  it runs at every 12:00 am on daily basis
#is_paused_upon_creation (optional): it is used to tell airflow whether the dag should be paused or not when it is created. By default, it is set to True, which means the DAG will be paused upon creation. If you want the DAG to start running immediately after creation, you can set this parameter to False.
from airflow.sdk import dag, task
from pendulum import datetime
@dag(
        dag_id="first_scheduled_dag",
        start_date=datetime(year=2026,month=2,day=12,tz="UTC"),
        schedule="@daily",
        is_paused_upon_creation=False
)
def first_scheduled_dag():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

# Define the task dependencies
    first=first_task()
    second=second_task()
    third=third_task()
    first >> second >> third
# Instantiate the DAG
first_scheduled_dag()