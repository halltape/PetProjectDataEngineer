import io
import os
import zlib
import logging

import requests
import pandas as pd
import psycopg2
import clickhouse_connect
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow_dbt_python.operators.dbt import DbtRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.hooks.base import BaseHook

FOLDER_PATH = "horvat/dev"
URL = "https://api.nytimes.com/svc/mostpopular/v2/shared/1/facebook.json"
GREENPLUM_SCHEMA = "horvat__raw_data"
GREENPLUM_RAW = "horvat__raw_data.ny_times_articles"
DATABASE = "horvat"


logger = logging.getLogger(__name__)


def create_log_table_if_not_exist():
    """
    Создает таблицу для логов в Postgres, если такой нет
    """
    pg_hook = BaseHook.get_connection("postgres_conn")

    conn = psycopg2.connect(
        host=pg_hook.host,
        port=pg_hook.port,
        user=pg_hook.login,
        password=pg_hook.password,
        dbname=pg_hook.schema
    )

    cur = conn.cursor()

    try:
        cur.execute("CREATE SCHEMA IF NOT EXISTS airflow_monitoring")
        conn.commit()

        cur.execute('''
        CREATE TABLE IF NOT EXISTS airflow_monitoring.tasks_logs (
            dag_id             TEXT,
            task_id            TEXT,
            run_id             TEXT,
            state              VARCHAR(50),
            execution_date     TIMESTAMP,
            duration_seconcds  DOUBLE PRECISION
        )
        ''')
        conn.commit()

        logger.info("Таблица airflow_monitoring.tasks_logs создана")
    except Exception as e:
        logger.error("Не удалось создать таблицу логов. Ошибка %s", e)
        raise
    finally:
        cur.close()
        conn.close()


def log_task_to_postgres(context, state: str):
    ti = context["task_instance"]
    execution_date = context.get("logical_date")

    pg_hook = BaseHook.get_connection("postgres_conn")

    conn = psycopg2.connect(
        host=pg_hook.host,
        port=pg_hook.port,
        user=pg_hook.login,
        password=pg_hook.password,
        dbname=pg_hook.schema
    )

    cur = conn.cursor()

    try:
        cur.execute(
            """
            INSERT INTO airflow_monitoring.tasks_logs (
                dag_id,
                task_id,
                run_id,
                state,
                execution_date,
                duration_seconcds
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (ti.dag_id, ti.task_id, ti.run_id, state, execution_date, ti.duration)
        )
        conn.commit()
    except Exception as e:
        logger.error("Не удалось добавить лог. Ошибка %s", e)
        raise
    finally:
        cur.close()
        conn.close()


def on_success_callback(context):
    log_task_to_postgres(context, state="SUCCESS")


def on_failure_callback(context):
    log_task_to_postgres(context, state="FAILED")


def get_data(url, token, ds):
    """
    Обращается к API и формирует датасет
    """
    response = requests.get(url=url, params={"api-key": token})

    if response.status_code == 200:
        data = pd.json_normalize(response.json()["results"])
        data = data[
            ["url", "published_date", "section", "byline", "type", "title", "abstract"]
        ]

        data["update_date"] = ds
        data["url_hash"] = data["url"].apply(lambda x: zlib.crc32(x.encode()))

        logger.info("Получено %s строк", data.shape[0])

        return data
    else:
        logger.warning("%s", response.status_code)


def push_data_to_s3(url, folder_path, **context):
    """
    Отправляет данные в S3
    """

    token = Variable.get("NT_TOKEN_KEY").strip()
    data = get_data(url, token, context["ds"])

    filename = f"{folder_path}/new_york_times_{context['ds']}.parquet"

    if (data is not None) and (not data.empty):
        # Создаем буфер в оперативной памяти
        buffer = io.BytesIO()

        # Записываем в буфер файлик
        data.to_parquet(buffer, index=False)

        # Ставим указатель буфера в самое начало, чтобы читать сначала
        buffer.seek(0)

        hook = S3Hook(aws_conn_id="minios3_conn")  # Airflow -> connections

        try:
            hook.load_bytes(
                bytes_data=buffer.read(),
                key=filename,
                bucket_name="dev",
                replace=True,
            )

            logger.info("Данные загружены в S3")

            return filename  # Помещаем в XCOM имя файла

        except Exception as e:
            logger.error("%s", e)
            raise
        finally:
            buffer.close()
    else:
        logger.error("Функция get_data вернула пустой набор данных")


def create_gp_schema_if_not_exists(schema_name: str):
    """
    Перед записью в GreenPlum, создадим схему, если её нет
    """

    hook = BaseHook.get_connection("greenplum_conn")

    conn = psycopg2.connect(
        host=hook.host,
        port=hook.port,
        user=hook.login,
        password=hook.password,
        dbname=hook.extra_dejson.get("dbname")
    )

    cur = conn.cursor()

    try:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
        conn.commit()

        logger.info("Схема %s создана", schema_name)
    except Exception as e:
        logger.error("Не удалось создать схему данных. Ошибка %s", e)
        raise
    finally:
        cur.close()
        conn.close()


def get_spark_session():
    """
    Создает Spark сессию
    """
    spark = (
        SparkSession.builder.appName("DAG_api_s3_gp_ch")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "ru.yandex.clickhouse:clickhouse-jdbc:0.3.2,"
            "org.postgresql:postgresql:42.5.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
        )
        .getOrCreate()
    )

    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", os.getenv("MINIO_ROOT_USER"))
    hadoop_conf.set("fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD"))
    hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.path.style.access", "true")

    return spark


def get_spark_df(
    spark,
    filename: str
):
    """
    Получает датасет из S3 и формирует Spark DataFrame
    """
    s3_path = f"s3a://dev/{filename}"

    try:
        data = spark.read.parquet(s3_path)

        logger.info("Получены данные из S3")
        return data

    except Exception as e:
        logger.error("Не удалось получить данные из S3. Ошибка %s", e)
        raise


def push_data_to_greenplum(
    table_name: str,
    data: DataFrame
):
    """
    Отправляет Spark датфрейм в GreenPlum
    """
    hook = BaseHook.get_connection("greenplum_conn")
    gp_url = f'jdbc:postgresql://{hook.host}:{hook.port}/{hook.extra_dejson.get("dbname")}'

    try:
        (
            data.write.format("jdbc")
            .option("url", gp_url)
            .option("dbtable", table_name)
            .option("user", hook.login)
            .option("password", hook.password)
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        logger.info("Данные загружены в GreenPlum")
    except Exception as e:
        logger.error("Не удалось загрузить данные в GreenPlum. Ошибка %s", e)
        raise


def download_spark_df_and_push_greenplum(
    table_name: str,
    ti=None
):
    """
    Получает данные из S3, формирует датафрейм Spark и отправляет в GreenPlum
    """
    spark = get_spark_session()

    try:
        filename = ti.xcom_pull(task_ids="upload_api_to_s3")

        data = get_spark_df(spark, filename)
        push_data_to_greenplum(table_name, data)

    except Exception as e:
        logger.error("%s", e)
        raise

    finally:
        spark.stop()


def create_clickhouse_environment(database: str):
    """
    Создает необходимое окружение в ClickHouse:
    1. Строит локальные таблицы
    2. Строит дистрибуцированную таблицу
    """
    hook = BaseHook.get_connection("clickhouse_conn")

    client = clickhouse_connect.get_client(
        host=hook.host,
        port=hook.port,
        username=hook.login,
        password=hook.password
    )

    # Создаем окружение
    client.command(f'''
    CREATE DATABASE IF NOT EXISTS {database} ON CLUSTER '{{cluster}}'
    ''')

    # Создаем локальные таблицы на кластере
    client.command(f'''
    CREATE TABLE IF NOT EXISTS {database}.local_tab_v5__ny_times on CLUSTER '{{cluster}}'
    (
        url String,
        url_hash UInt32,
        published_date Date,
        section String,
        byline String,
        type String,
        title String,
        abstract String,
        update_date Date
    )
    ENGINE = ReplicatedReplacingMergeTree(
        '/clickhouse/tables/{{cluster}}/{{shard}}/local_tab_v5__ny_times',
        '{{replica}}',
        update_date
    )
    ORDER BY (url_hash)
    ''')

    # Создаем дистрибуцированную таблицу:
    client.command(f'''
    CREATE TABLE IF NOT EXISTS {database}.distributed_tab_v5__ny_times ON CLUSTER '{{cluster}}'
    AS {database}.local_tab_v5__ny_times
    ENGINE = Distributed('{{cluster}}', {database}, local_tab_v5__ny_times, url_hash)
    ''')


def push_data_from_greenplum_to_clickhouse(database: str):
    """
    Берет данные из Mart слоя GreenPlum и помещает в ClickHouse
    """
    spark = get_spark_session()

    hook_gp = BaseHook.get_connection("greenplum_conn")
    hook_click = BaseHook.get_connection("clickhouse_conn")

    gp_url = f'jdbc:postgresql://{hook_gp.host}:{hook_gp.port}/{hook_gp.extra_dejson.get("dbname")}'
    jdbc_url_dev = f'jdbc:clickhouse://{hook_click.host}:{hook_click.port}/{database}'

    try:
        ny_times = (
            spark.read
            .format("jdbc")
            .option("url", gp_url)
            .option("dbtable", "horvat__mart.mart_horvat__ny_times")
            .option("user", hook_gp.login)
            .option("password", hook_gp.password)
            .option("driver", "org.postgresql.Driver")
            .load()
        )

        logger.info("Данные успешно прочитаны из Mart слоя GreenPlum")
    except Exception as e:
        logger.error("Ошибка при чтении из Mart слоя GreenPlum. Ошибка %s", e)
        raise

    # Находим максимальную дату
    max_date = ny_times.select(F.max("update_date")).first()[0]
    # Оставляем только строки с этой датой
    fresh_data = ny_times.filter(F.col("update_date") == max_date)

    try:
        fresh_data.write \
            .format("jdbc") \
            .option("url", jdbc_url_dev) \
            .option("user", hook_click.login) \
            .option("password", hook_click.password) \
            .option("dbtable", f'{database}.distributed_tab_v5__ny_times') \
            .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
            .option("isolationLevel", "NONE") \
            .mode("append") \
            .save()

        logger.info("Данные успешно записаны в ClickHouse")
    except Exception as e:
        logger.error("Ошибка при записи данных в ClickHouse. Ошибка %s", e)
        raise
    finally:
        spark.stop()


default_args = {
    "owner": "ArtemHorvat",
    "start_date": days_ago(1),
    "retries": 3,
}

with DAG(
    "dev__Artem_Horvat__API_S3_GreenPlum_ClickHouse__logs",
    default_args=default_args,
    schedule_interval="0 7 * * *",
    tags=["API", "S3", "GreenPlum", "ClickHouse", "Spark"],
) as dag:

    with TaskGroup(group_id="environment") as env_group:
        create_log_table = PythonOperator(
            task_id="create_log_table",
            python_callable=create_log_table_if_not_exist
        )

        create_clickhouse_env = PythonOperator(
            task_id="create_clickhouse_env",
            op_args=[DATABASE],
            python_callable=create_clickhouse_environment
        )

        create_gp_schema = PythonOperator(
            task_id="create_gp_schema",
            op_args=[GREENPLUM_SCHEMA],
            python_callable=create_gp_schema_if_not_exists,
        )

    upload_api_to_s3 = PythonOperator(
        task_id="upload_api_to_s3",
        op_args=[URL, FOLDER_PATH],
        python_callable=push_data_to_s3,
        on_success_callback=on_success_callback,
        on_failure_callback=on_failure_callback,
    )

    upload_s3_to_gp = PythonOperator(
        task_id="upload_s3_to_gp",
        op_args=[GREENPLUM_RAW],
        python_callable=download_spark_df_and_push_greenplum,
        on_success_callback=on_success_callback,
        on_failure_callback=on_failure_callback,
    )

    upload_gp_click = PythonOperator(
        task_id="upload_gp_click",
        op_args=[DATABASE],
        python_callable=push_data_from_greenplum_to_clickhouse,
        on_success_callback=on_success_callback,
        on_failure_callback=on_failure_callback,
    )

    with TaskGroup(group_id="dbt") as dbt_group:
        stage = DbtRunOperator(
            task_id="stg",
            project_dir="/opt/dbt/",
            profiles_dir="/home/airflow/.dbt/",
            select=["stg_horvat__ny_times"],
            target="gp",
            on_success_callback=on_success_callback,
            on_failure_callback=on_failure_callback,
        )

        ods = DbtRunOperator(
            task_id="ods",
            project_dir="/opt/dbt/",
            profiles_dir="/home/airflow/.dbt/",
            select=["ods_horvat__ny_times"],
            target="gp",
            on_success_callback=on_success_callback,
            on_failure_callback=on_failure_callback,
        )

        mart = DbtRunOperator(
            task_id="mart",
            project_dir="/opt/dbt/",
            profiles_dir="/home/airflow/.dbt/",
            select=[
                "mart_horvat__ny_times",
                "mart_horvat__ny_times__sections_stats",
                "mart_horvat__ny_times__autor_stats",
            ],
            target="gp",
            on_success_callback=on_success_callback,
            on_failure_callback=on_failure_callback,
        )

        stage >> ods >> mart

    env_group >> upload_api_to_s3 >> upload_s3_to_gp >> dbt_group

    dbt_group >> upload_gp_click
