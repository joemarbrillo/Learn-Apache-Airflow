import requests
import json
from datetime import datetime
from pathlib import Path

URL = "https://opensky-network.org/api/states/all"

# def run_bronze_ingestion(**context):
#     response = requests.get(URL, timeout=30)
#     response.raise_for_status()
    
#     data = response.json()
    
#     timestamp =  datetime.utcnow().strftime("%Y%m%d%H%M%S")
    
#     path = Path(f"/opt/airflow/data/bronze/flight_{timestamp}.json")
    
#     with open(path, "w") as f:
#         json.dump(data, f)
        
#     # Push the value using bronze_file key
#     context["ti"].xcom_push(key="bronze_file", values=str(path))

def run_bronze_ingestion(**context):

    print("Starting bronze ingestion...")

    try:
        print("Connecting to flight API...")

        response = requests.get(URL, timeout=30)
        response.raise_for_status()

        print("API request successful!")

        data = response.json()

        print("JSON response received!")

        timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")

        bronze_dir = Path("/opt/airflow/data/bronze")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        path = bronze_dir / f"flight_{timestamp}.json"

        print(f"Writing file: {path}")

        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4)

        print(f"File exists: {path.exists()}")
        print(f"File size: {path.stat().st_size}")

        ti = context.get("ti")

        if ti is not None:
            ti.xcom_push(
                key="bronze_file",
                value=str(path)
            )

        print("Bronze ingestion completed successfully!")

        return str(path)

    except Exception as e:
        print(f"BRONZE INGESTION ERROR: {type(e).__name__}: {e}")
        raise

    # return str(path)
        