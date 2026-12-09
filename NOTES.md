> Check the airflow directory
```bash
docker compose exec -t airflow-webserver ls -a /opt/airflow
```

> Using this method: run_bronze_ingestion, we will write the contents of the URL (json)

> Create a DAG file
```bash
code dags/flight-pipeline.py
```

> Open the shell
```bash
docker compose exec airflow-webserver bash
```

