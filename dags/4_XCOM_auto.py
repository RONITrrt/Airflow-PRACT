from airflow.sdk import dag, task
@dag(
        dag_id="xcoms_dag_auto",
)
def xcoms_dag_auto():
    @task.python
    def first_task():
        print("Fetching data . . . This is the first task")
        fetched_data={"data": [1, 2, 3, 4, 5]}
        return fetched_data

    @task.python
    def second_task(data:dict):
        fetched_data=data["data"]
        transformed_data=fetched_data*2
        transformed_data_dict={"trans_data": transformed_data}
        return transformed_data_dict

    @task.python
    def third_task(data:dict):
        load_data=data 
        return load_data

# Define the task dependencies
# for XCOMS we have to provis the argumnets to the tasks and the data will be passed automatically
    first=first_task()
    second=second_task(first)
    third=third_task(second)
# first >> second >> third (we dont have to write this as airflow automatically knows the dag dependencies based on the arguments we have provided to the tasks)
# Instantiate the DAG
xcoms_dag_auto()