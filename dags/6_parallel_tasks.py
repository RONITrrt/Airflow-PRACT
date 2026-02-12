from airflow.sdk import dag, task
@dag(
        dag_id="parallel_dag",
)
def parallel_dag():
    @task.python
    def extract_task(**kwargs):
        print("Extracting data ...")
        ti=kwargs['ti']
        extracted_data_dict={"api_extracted_data":[1,2,3],
                             "db_extracted_data":[4,5,6],
                             "s3_extracted_data":[7,8,9]}
        ti.xcom_push(key="return_value", value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        ti=kwargs['ti']
        extracetd_data=ti.xcom_pull(key="return_value", task_ids="extract_task")["api_extracted_data"]
        print(f"transforming api data :{extracetd_data}...")
        tranformed_api_data=[i*10 for i in extracetd_data]
        ti.xcom_push(key="return_value", value=tranformed_api_data)
    @task
    def transform_task_db(**kwargs):
        ti=kwargs['ti']
        db_extracted_data=ti.xcom_pull(key="return_value", task_ids="extract_task")["db_extracted_data"]
        print(f"transforming db data :{db_extracted_data}...")
        tranformed_db_data=[i*100 for i in db_extracted_data]
        ti.xcom_push(key="return_value", value=tranformed_db_data)   

    @task.python
    def transform_task_s3(**kwargs):    
        ti=kwargs['ti']
        s3_extracted_data=ti.xcom_pull(key="return_value", task_ids="extract_task")["s3_extracted_data"]
        print(f"transforming s3 data :{s3_extracted_data}...")
        tranformed_s3_data=[i*1000 for i in s3_extracted_data]
        ti.xcom_push(key="return_value", value=tranformed_s3_data)
    @task.bash
    def load_task(**kwargs):
        print("Loading data ...")
        api_data=kwargs['ti'].xcom_pull(task_ids="transform_task_api")
        db_data=kwargs['ti'].xcom_pull(task_ids="transform_task_db")
        s3_data=kwargs['ti'].xcom_pull(task_ids="transform_task_s3")
        return f"echo 'load Data: api_data={api_data}, db_data={db_data}, s3_data={s3_data}'"
# Define the task dependencies
    extract=extract_task()
    transform_db=transform_task_db()
    transform_api=transform_task_api()
    transform_s3=transform_task_s3()
    load=load_task()
    extract >> [transform_api, transform_db, transform_s3] >> load  #[so these three tasks will run in parallel and then the load task will run after all of them are done]
# Instantiate the DAG
parallel_dag()