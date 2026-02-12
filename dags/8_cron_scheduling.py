#cron has a specific syntax to define schedules using five fields: minute, hour, day of month, month, and day of week.
#Each field can contain specific values, ranges, lists, or special characters to define the desired schedule.

from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable
@dag(
        dag_id="first_scheduled_dag",
        start_date=datetime(year=2026,month=2,day=12,tz="UTC"),
        schedule=CronTriggerTimetable("0 16 * * MON-FRI",timezone="UTC"),  # This cron expression schedules the DAG to run at 16:00 (4 PM) UTC from Monday to Friday.
        end_date=datetime(year=2026,month=2,day=20,tz="UTC"),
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