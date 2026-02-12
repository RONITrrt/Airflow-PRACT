# In Apache Airflow, an Asset is something valuable that a task produces or updates.
# Assets can be anything from a file, a database table, an API endpoint, or even a machine learning model.
# Assets are important because they represent the output of a task and can be used as inputs for other tasks.
# we associate the asset with the dataset or the end goal of the task.
# uri is a unique identifier for the asset, and metadata is additional information about the asset that can be used for tracking and management purposes.
from airflow.sdk import dag, task, asset
from pendulum import datetime
import os

@asset(
    schedule="@daily",
    # This is optional but good to include for clarity about the asset's location
    uri="/opt/airflow/logs/data/data_extract.txt",
    name="fetch_data"
)
def fetch_data(self):

    # Ensure the directory exists
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    # Simulate data fetching by writing to a file
    with open(self.uri, 'w') as f:
        f.write(f"Data fetched successfully")

    print(f"Data written to {self.uri}")