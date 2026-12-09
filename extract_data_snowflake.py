"""Prescreen extraction only: Snowflake SQL -> PySpark DataFrame -> S3 Parquet.

Run with spark-submit and the Snowflake Spark/JDBC and Hadoop AWS packages.
Required environment: AWS_DEFAULT_REGION, SECRET_ARN, S3_BUCKET.
Optional CLI: --limit 1000, --rows-per-file 25000.
No raw transaction history, feature engineering, or model execution.
"""
import argparse
import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ACCOUNT = "jubhawe-ig37785"
HOST = ACCOUNT + ".snowflakecomputing.com"
DATABASE = "PRESCREEN_POC_DB"
SCHEMA = "PRESCREEN"
WAREHOUSE = "PRESCREEN_POC_WH"
ROLE = "PRESCREEN_PIPELINE_READER"
BASE = "CAMPAIGN_OUTCOMES"
SNAPSHOTS = (
    "CUSTOMER_DEMOGRAPHICS", "CUSTOMER_BUREAU", "BUSINESS_INFORMATION",
    "ADDRESS_QUALITY", "PROMOTIONAL_HISTORY", "CUSTOMER_FICO",
)
TRANSACTIONS = "CUSTOMER_TRANSACTIONS"
WIDE_TABLES = (BASE, *SNAPSHOTS)
TABLES = (*WIDE_TABLES, TRANSACTIONS)
KEYS = ("CONTACT_ID", "CAMPAIGN_ID")
AGGREGATES = (
    "POSTED_TXN_COUNT_365D", "POSTED_TXN_AMOUNT_365D",
    "POSTED_TXN_AVG_AMOUNT_365D", "POSTED_TXN_MAX_AMOUNT_365D",
)
ROWS_PER_FILE = 25_000
EXPECTED_FULL_ROWS = 1_997_992  # PDF baseline; actual filtered count is reconciled.


def q(name):
    """Quote a Snowflake SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def fq(table):
    return ".".join(q(name) for name in (DATABASE, SCHEMA, table))


def population_sql(limit=None):
    sql = f"SELECT * FROM {fq(BASE)} WHERE IS_TEST_ROW = 0"
    if limit is not None:
        if not isinstance(limit, int) or limit <= 0:
            raise ValueError("--limit must be a positive integer")
        sql += f" ORDER BY CAMPAIGN_ID, CONTACT_ID LIMIT {limit}"
    return sql


def get_login(region):
    import boto3
    response = boto3.client("secretsmanager", region_name=region).get_secret_value(
        SecretId=os.environ["SECRET_ARN"]
    )
    login = json.loads(response["SecretString"])
    if not login.get("user") or not login.get("token"):
        raise ValueError("The AWS secret must contain user and token.")
    return login


def source_metadata(login, limit):
    """Only metadata and small count results use the Python connector."""
    import snowflake.connector
    columns = {table: [] for table in TABLES}
    with snowflake.connector.connect(
        account=ACCOUNT, host=HOST, user=login["user"], password=login["token"],
        database=DATABASE, schema=SCHEMA, warehouse=WAREHOUSE, role=ROLE,
        session_parameters={"TIMEZONE": "UTC"},
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT TABLE_NAME, COLUMN_NAME
                FROM {q(DATABASE)}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = %s
                ORDER BY TABLE_NAME, ORDINAL_POSITION
            """, (SCHEMA,))
            for table, column in cur:
                if table in columns:
                    columns[table].append(column)
            for table, names in columns.items():
                if not names:
                    raise RuntimeError(f"No visible columns for {table}")
                print(f"{table}: {len(names)} source columns", flush=True)
                if len(names) != 250:
                    print(f"WARNING: {table} differs from the PDF's 250 columns.", flush=True)
            cur.execute(f"""
                SELECT COUNT(*), COUNT(DISTINCT CONTACT_ID, CAMPAIGN_ID),
                       COALESCE(COUNT_IF(CONTACT_ID IS NULL OR CAMPAIGN_ID IS NULL
                                         OR MAIL_DATE IS NULL), 0)
                FROM ({population_sql(limit)}) p
            """)
            rows, pairs, invalid = map(int, cur.fetchone())
    if not rows or rows != pairs or invalid:
        raise RuntimeError(f"Invalid campaign population: {rows} rows, "
                           f"{pairs} distinct pairs, {invalid} invalid keys/dates")
    if limit is None and rows != EXPECTED_FULL_ROWS:
        print(f"WARNING: current source count {rows:,} differs from PDF "
              f"baseline {EXPECTED_FULL_ROWS:,}.", flush=True)
    return columns, rows


def column_mapping(columns):
    """Keep every column from seven tables; prefix every overlapping name.

    The base CONTACT_ID/CAMPAIGN_ID remain canonical join keys.
    Prefix collisions are rejected instead of silently dropping columns.
    """
    counts = Counter(name.upper() for table in WIDE_TABLES for name in columns[table])
    used = set(AGGREGATES)
    mapping = {}
    for table in WIDE_TABLES:
        mapping[table] = {}
        for name in columns[table]:
            upper = name.upper()
            if table == BASE and upper in KEYS:
                alias = name
            elif counts[upper] > 1 or upper in AGGREGATES:
                alias = f"{table}_{name}"
            else:
                alias = name
            if alias.upper() in used or alias.upper() in {"_JOIN_CONTACT_ID", "_JOIN_CAMPAIGN_ID"}:
                raise ValueError(f"Output column collision: {alias}")
            used.add(alias.upper())
            mapping[table][name] = alias
    return mapping


def build_query(columns, limit=None):
    """Generate point-in-time SQL; Snowflake executes all joins and aggregations."""
    required = {BASE: {"CONTACT_ID", "CAMPAIGN_ID", "MAIL_DATE", "IS_TEST_ROW"},
                TRANSACTIONS: {"CONTACT_ID", "TRANSACTION_ID", "TRANSACTION_DATE",
                               "AMOUNT_USD", "STATUS", "IS_TEST_ROW"}}
    required.update({table: {"CONTACT_ID", "SNAPSHOT_DATE", "IS_TEST_ROW"}
                     for table in SNAPSHOTS})
    for table, names in required.items():
        missing = names - set(columns[table])
        if missing:
            raise ValueError(f"{table} missing required columns: {sorted(missing)}")
    mapping = column_mapping(columns)
    ctes = [f"campaign AS ({population_sql(limit)})"]
    select = [f"c.{q(name)} AS {q(alias)}" for name, alias in mapping[BASE].items()]
    joins = []
    for index, table in enumerate(SNAPSHOTS, 1):
        alias = f"snap{index}"
        fields = ",\n                ".join(f"s.{q(name)} AS {q(output)}"
                                             for name, output in mapping[table].items())
        ctes.append(f"""{alias} AS (
            SELECT c.CONTACT_ID AS _JOIN_CONTACT_ID,
                   c.CAMPAIGN_ID AS _JOIN_CAMPAIGN_ID,
                   {fields}
            FROM campaign c
            INNER JOIN (SELECT * FROM {fq(table)} WHERE IS_TEST_ROW = 0) s
                ON s.CONTACT_ID = c.CONTACT_ID
               AND s.SNAPSHOT_DATE <= c.MAIL_DATE
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY c.CONTACT_ID, c.CAMPAIGN_ID
                ORDER BY s.SNAPSHOT_DATE DESC NULLS LAST
            ) = 1
        )""")
        # The final LEFT JOIN preserves campaigns without an eligible snapshot.
        joins.append(f"""LEFT JOIN {alias}
            ON c.CONTACT_ID = {alias}._JOIN_CONTACT_ID
           AND c.CAMPAIGN_ID = {alias}._JOIN_CAMPAIGN_ID""")
        select.extend(f"{alias}.{q(output)}" for output in mapping[table].values())

    # Project only the fields used in the transaction join and four aggregates.
    ctes.append(f"""txn_source AS (
        SELECT CONTACT_ID, TRANSACTION_ID, TRANSACTION_DATE, AMOUNT_USD
        FROM {fq(TRANSACTIONS)}
        WHERE IS_TEST_ROW = 0 AND UPPER(STATUS) = 'POSTED'
    )""")
    ctes.append("""txn AS (
        SELECT c.CONTACT_ID, c.CAMPAIGN_ID,
               COUNT(DISTINCT t.TRANSACTION_ID) AS POSTED_TXN_COUNT_365D,
               SUM(t.AMOUNT_USD) AS POSTED_TXN_AMOUNT_365D,
               AVG(t.AMOUNT_USD) AS POSTED_TXN_AVG_AMOUNT_365D,
               MAX(t.AMOUNT_USD) AS POSTED_TXN_MAX_AMOUNT_365D
        FROM campaign c
        INNER JOIN txn_source t
            ON c.CONTACT_ID = t.CONTACT_ID
           AND t.TRANSACTION_DATE >= DATEADD(DAY, -365, c.MAIL_DATE)
           AND t.TRANSACTION_DATE < c.MAIL_DATE
        GROUP BY c.CONTACT_ID, c.CAMPAIGN_ID
    )""")
    joins.append("""LEFT JOIN txn t ON c.CONTACT_ID = t.CONTACT_ID
                                    AND c.CAMPAIGN_ID = t.CAMPAIGN_ID""")
    select.extend((
        "COALESCE(t.POSTED_TXN_COUNT_365D, 0) AS POSTED_TXN_COUNT_365D",
        "COALESCE(t.POSTED_TXN_AMOUNT_365D, 0) AS POSTED_TXN_AMOUNT_365D",
        "t.POSTED_TXN_AVG_AMOUNT_365D", "t.POSTED_TXN_MAX_AMOUNT_365D",
    ))
    sql = ("WITH " + ",\n".join(ctes) + "\nSELECT\n    " + ",\n    ".join(select)
           + "\nFROM campaign c\n" + "\n".join(joins))
    output_columns = [alias for table in WIDE_TABLES for alias in mapping[table].values()]
    output_columns.extend(AGGREGATES)
    return sql, mapping, output_columns


def create_spark(region):
    from pyspark.sql import SparkSession
    # S3A buffers multipart blocks, rather than building whole local Parquet files.
    buffer_dir = Path.home() / ".prescreen_s3a_buffer"
    buffer_dir.mkdir(mode=0o700, exist_ok=True)
    return (SparkSession.builder.appName("PrescreenSnowflakeExtract")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.redaction.regex", "(?i)secret|password|token|access[.]?key")
            .config("spark.sql.redaction.options.regex", "(?i)url|secret|password|token|access[.]?key")
            .config("spark.hadoop.fs.s3a.endpoint.region", region)
            .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
            .config("spark.hadoop.fs.s3a.buffer.dir", str(buffer_dir))
            .config("spark.hadoop.fs.s3a.multipart.size", str(64 * 1024 * 1024))
            .config("spark.hadoop.fs.s3a.fast.upload.active.blocks", "2")
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
            .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
            .config("spark.sql.shuffle.partitions", "32")
            .getOrCreate())


def read_snowflake(spark, login, sql):
    options = {
        "sfURL": HOST, "sfUser": login["user"], "sfPassword": login["token"],
        "sfDatabase": DATABASE, "sfSchema": SCHEMA,
        "sfWarehouse": WAREHOUSE, "sfRole": ROLE,
        "sfTimezone": "UTC", "use_copy_unload": "false",
        # Recommended uncompressed size of each incoming Spark partition.
        "partition_size_in_mb": "64",
    }
    return (spark.read.format("net.snowflake.spark.snowflake")
            .options(**options).option("query", sql).load())


def validate(spark, path, expected_rows, expected_columns):
    from pyspark.sql import functions as F
    saved = spark.read.parquet(path)
    if saved.columns != expected_columns:
        raise RuntimeError("Saved Parquet column names/order do not match the query.")
    # Only the two join-key columns need to be scanned for row reconciliation.
    result = saved.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("CONTACT_ID", "CAMPAIGN_ID").alias("pairs"),
    ).first()
    rows, pairs = int(result["rows"]), int(result["pairs"])
    print(f"PySpark: {rows:,} rows, {pairs:,} unique pairs, "
          f"{len(saved.columns):,} columns", flush=True)
    if rows != expected_rows or pairs != expected_rows:
        raise RuntimeError(f"Validation failed: expected {expected_rows:,} rows/pairs, "
                           f"got {rows:,}/{pairs:,}.")
    return rows, pairs


def positive_int(value):
    result = int(value)
    if result <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=positive_int, help="Limit campaign mailings for a sample run")
    parser.add_argument("--rows-per-file", type=positive_int, default=ROWS_PER_FILE,
                        help="Maximum rows per Spark output file (default: 25000)")
    args = parser.parse_args()
    region = os.environ["AWS_DEFAULT_REGION"]
    bucket = os.environ["S3_BUCKET"]
    login = get_login(region)
    columns, expected_rows = source_metadata(login, args.limit)
    sql, mapping, output_columns = build_query(columns, args.limit)
    print(f"Expected: {expected_rows:,} mailings, {len(output_columns):,} columns", flush=True)
    kind = "sample" if args.limit is not None else "full"
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    prefix = f"prescreen/joined_data/{kind}/spark_run_{run_id}"
    path = f"s3a://{bucket}/{prefix}/"
    print(f"Output: {path}", flush=True)

    spark = create_spark(region)
    try:
        spark.sparkContext.setLogLevel("WARN")
        print("Reading joined Snowflake query into Spark...", flush=True)
        df = read_snowflake(spark, login, sql)
        if df.columns != output_columns:
            raise RuntimeError("Snowflake Spark schema does not match the expected column names/order.")
        print(f"DataFrame: {len(df.columns):,} columns; writing Parquet to S3 "
              f"(maximum {args.rows_per_file:,} rows per file)...", flush=True)
        # One write action; no count(), collect(), cache() or repartition() on the source DF.
        # Spark streams incoming partitions and may split each into several output files.
        (df.write.mode("errorifexists").option("compression", "snappy")
         .option("maxRecordsPerFile", args.rows_per_file)
         .option("parquet.block.size", 32 * 1024 * 1024)
         .parquet(path))
        print("Parquet write complete. Validating S3 dataset...", flush=True)
        rows, pairs = validate(spark, path, expected_rows, output_columns)
        # Only mark the run successful after reconciliation with Snowflake.
        import boto3
        s3 = boto3.client("s3", region_name=region)
        manifest = {
            "rows": rows, "unique_pairs": pairs, "columns": len(output_columns),
            "source_columns": {table: len(names) for table, names in columns.items()},
            "column_mapping": mapping, "transaction_aggregates": list(AGGREGATES),
            "max_rows_per_file": args.rows_per_file, "limit": args.limit,
            "source_schema": f"{DATABASE}.{SCHEMA}", "run_id": run_id,
        }
        s3.put_object(Bucket=bucket, Key=f"{prefix}/_manifest.json",
                      Body=json.dumps(manifest, indent=2).encode("utf-8"),
                      ContentType="application/json")
        s3.put_object(Bucket=bucket, Key=f"{prefix}/_SUCCESS", Body=b"")
        print(f"Completed: {path}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
