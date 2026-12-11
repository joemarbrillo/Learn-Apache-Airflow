#!/usr/bin/env python
# coding: utf-8

import pandas as pd
import snowflake.connector
from airflow.hooks.base import BaseHook

import os
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend


def load_gold_to_snowflake(**context):
    gold_file = context["ti"].xcom_pull(
        key="gold_file",
        task_ids="gold_aggregate"
    )

    if not gold_file:
        raise ValueError("Gold file not found in xcom")

    # execution_date = context["data_interval_start"].strftime("%Y-%m-%d-%H-%M-%S")
    execution_date = context["data_interval_start"]
    df = pd.read_csv(gold_file)

     # Get Airflow connection
    conn = BaseHook.get_connection("flight_snowflake")
    extra = conn.extra_dejson

    print("Snowflake login:", conn.login)
    print("Passphrase configured:", bool(conn.password))
    print("Private key path:", conn.extra_dejson.get("private_key_file"))
    
    # Private key configuration
    private_key_file = extra.get(
        "private_key_file",
        "/opt/airflow/secrets/snowflake/rsa_key.p8"
    )

    private_key_passphrase = conn.password

    # Load encrypted private key
    with open(private_key_file, "rb") as key_file:
        private_key = serialization.load_pem_private_key(
            key_file.read(),
            password=(
                private_key_passphrase.encode()
                if private_key_passphrase
                else None
            ),
            backend=default_backend()
        )

    # Convert private key to DER format
    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    # Connect to Snowflake
    sf_conn = snowflake.connector.connect(
        user=conn.login,
        account=extra.get("account"),
        warehouse=extra.get("warehouse"),
        database=extra.get("database"),
        schema=conn.schema,
        role=extra.get("role"),
        private_key=private_key_der
    )

    try:
        cursor = sf_conn.cursor()

        print("Connected to Snowflake successfully!")
        print(f"Gold file: {gold_file}")
        print(f"Execution date: {execution_date}")

        # Continue with your Gold data loading logic here
        merge_sql = """
            MERGE INTO FLIGHTS_KPIS tgt
            USING (
                SELECT
                    TO_TIMESTAMP(%s) AS WINDOW_START,
                    %s AS ORIGIN_COUNTRY,
                    %s AS TOTAL_FLIGHTS,
                    %s AS AVG_VELOCITY,
                    %s AS ON_GROUND
            ) src
            ON tgt.WINDOW_START = src.WINDOW_START
                AND tgt.ORIGIN_COUNTRY = src.ORIGIN_COUNTRY
            WHEN MATCHED THEN UPDATE SET
                TOTAL_FLIGHTS = src.TOTAL_FLIGHTS,
                AVG_VELOCITY = src.AVG_VELOCITY,
                ON_GROUND = src.ON_GROUND,
                LOAD_TIME = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT
            (WINDOW_START, ORIGIN_COUNTRY, TOTAL_FLIGHTS, AVG_VELOCITY, ON_GROUND)
            VALUES
            (src.WINDOW_START, src.ORIGIN_COUNTRY, src.TOTAL_FLIGHTS, src.AVG_VELOCITY, src.ON_GROUND);
        """

        with sf_conn.cursor() as cursor:
            for _, row in df.iterrows():
                cursor.execute(
                    merge_sql,
                    (
                        execution_date,
                        row["origin_country"],
                        int(row["total_flights"]),
                        float(row["avg_velocity"]),
                        int(row["on_ground"]),
                    ),
                )
    finally:
        sf_conn.close()

