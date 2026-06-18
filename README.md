# PET PROJECT: NYTimes API -> S3 -> GreenPlum -> ClickHouse

![Preview](pic/preview_pet.png)

[Видео на YouTube](https://youtu.be/pC9AvMwv10Y)

[Презентация проекта](pres/Презентация_Дата_Инженер.pdf)

## Что делает пайплайн

Этот проект забирает популярные статьи из New York Times API, сохраняет сырые данные в S3/MinIO, загружает их в GreenPlum, строит dbt-слои `stage`, `ods` и `mart`, а затем отправляет готовую витрину в ClickHouse. Отдельно DAG пишет технические логи выполнения задач в Postgres.

## Основной DAG

Файл DAG:

```text
dags/horvat/ArtemHorvat__api_S3_GP_ClickHouse__logging.py
```

DAG называется:

```text
dev__Artem_Horvat__API_S3_GreenPlum_ClickHouse__logs
```

Расписание:

```text
0 7 * * *
```

То есть пайплайн запускается каждый день в 07:00.

## Как идет поток данных

1. DAG создает техническое окружение:
   - таблицу логов `airflow_monitoring.tasks_logs` в Postgres;
   - схему `horvat__raw_data` в GreenPlum;
   - базу и таблицы ClickHouse в базе `horvat`.

2. Задача `upload_api_to_s3` обращается к New York Times API:

```text
https://api.nytimes.com/svc/mostpopular/v2/shared/1/facebook.json
```

Из ответа берутся поля:

```text
url, published_date, section, byline, type, title, abstract
```

Дополнительно добавляются:

```text
update_date - дата запуска DAG
url_hash    - CRC32-хэш URL для распределения и ключа ClickHouse
```

3. Данные сохраняются в parquet-файл в S3/MinIO:

```text
s3://dev/horvat/dev/new_york_times_<ds>.parquet
```

4. Задача `upload_s3_to_gp` читает parquet из S3 через Spark и добавляет данные в GreenPlum:

```text
horvat__raw_data.ny_times_articles
```

5. Группа задач `dbt` строит слои GreenPlum:
   - `stg_horvat__ny_times` - stage-слой из raw-таблицы;
   - `ods_horvat__ny_times` - очищенный ODS-слой с приведением дат;
   - `mart_horvat__ny_times` - основная витрина статей;
   - `mart_horvat__ny_times__sections_stats` - статистика количества статей по разделам;
   - `mart_horvat__ny_times__autor_stats` - статистика количества статей по авторам.

6. Задача `upload_gp_click` читает основную mart-витрину из GreenPlum:

```text
horvat__mart.mart_horvat__ny_times
```

Затем выбирает только данные за максимальную `update_date` и записывает их в ClickHouse:

```text
horvat.distributed_tab_v5__ny_times
```

## Логирование

DAG использует callback-функции Airflow:

```text
on_success_callback
on_failure_callback
```

После выполнения задач в Postgres добавляется запись в таблицу:

```text
airflow_monitoring.tasks_logs
```

В лог пишутся:

```text
dag_id, task_id, run_id, state, execution_date, duration_seconcds
```

Так можно видеть, какие задачи завершились успешно, какие упали и сколько времени они выполнялись.

## Что нужно для запуска

В Airflow должны быть настроены подключения:

```text
postgres_conn    - Postgres для логов
greenplum_conn   - GreenPlum для raw/stage/ods/mart слоев
clickhouse_conn  - ClickHouse
minios3_conn     - S3/MinIO
```

В Airflow Variables должен быть ключ:

```text
NT_TOKEN_KEY - API key New York Times
```

Для Spark/S3 нужны переменные окружения:

```text
MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
```

Для dbt-профиля нужны переменные:

```text
GREENPLUM_USER
GREENPLUM_PASSWORD
CLICKHOUSE_USER
CLICKHOUSE_PASSWORD
```

## Структура проекта

```text
PET PROJECT/
  README.md
  dags/
    horvat/
      ArtemHorvat__api_S3_GP_ClickHouse__logging.py
  dbt/
    dbt_project.yml
    requirements.txt
    root/
      profiles.yml
    macros/
    models/
      gp_horvat/
        stage/
        ods/
        mart/
```

## Коротко по смыслу

Пайплайн автоматизирует полный путь данных: забирает статьи NYTimes из API, кладет исходный слой в S3, переносит его в GreenPlum, строит аналитические dbt-витрины и публикует свежую витрину в ClickHouse для быстрых запросов. Дополнительно он сохраняет логи выполнения Airflow-задач в Postgres, чтобы контролировать стабильность загрузки.
