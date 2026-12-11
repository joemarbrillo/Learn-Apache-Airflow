# ETL with Airflow/Snowflake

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

> Setup your access to Snowflake

> Install snaflake, airflow libraries
```bash
pip install apache-airflow-providers-snowflake
```

> Generate an encrypted private key
```bash
choco install openssl

openssl version

# Generate your encrypted private key:
openssl genrsa 2048 | openssl pkcs8 `
    -topk8 `
    -inform PEM `
    -v2 aes-256-cbc `
    -out .\secrets\snowflake\rsa_key.p8

# Generate the public key:
openssl pkey `
    -in .\secrets\snowflake\rsa_key.p8 `
    -pubout `
    -out .\secrets\snowflake\rsa_key.pub

# Get the public key for Snowflake
$publicKey = (Get-Content .\secrets\snowflake\rsa_key.pub |
    Where-Object { $_ -notmatch "BEGIN|END" }) -join ""

$publicKey

# Copy the output to
ALTER USER AIRFLOW_SVC
SET RSA_PUBLIC_KEY = 'PASTE_PUBLIC_KEY_HERE';
```

> Check for import error
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
```

> Check your snowflake connection
```bash
docker compose exec airflow-scheduler python -c "from airflow.hooks.base import BaseHook; c=BaseHook.get_connection('flight_snowflake'); print('Login:',c.login); print('Password configured:',bool(c.password)); print('Key:',c.extra_dejson.get('private_key_file'))"
```

> Get hash
```bash
Get-FileHash .\secrets\snowflake\rsa_key.p8 -Algorithm SHA256
```


