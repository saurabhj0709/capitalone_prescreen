"""Prescreen recovery: verify existing S3 keys, then resume full extraction.

All business transformations execute in local Spark. Snowflake SQL is used only
for metadata, source-count reconciliation, and contact-range routing/projection.
Each range is staged in local Parquet before any business filter is applied.
Required env: AWS_DEFAULT_REGION, SECRET_ARN, S3_BUCKET.
Run with spark-submit and the existing Snowflake/JDBC/S3A packages.
"""
import argparse
import gc
import json
import os
import shutil
import tempfile
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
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
TX_FIELDS = ("CONTACT_ID", "TRANSACTION_ID", "TRANSACTION_DATE", "AMOUNT_USD",
             "STATUS", "IS_TEST_ROW")
AGGREGATES = ("POSTED_TXN_COUNT_365D", "POSTED_TXN_AMOUNT_365D",
              "POSTED_TXN_AVG_AMOUNT_365D", "POSTED_TXN_MAX_AMOUNT_365D")
CONTACTS_PER_BATCH = 5_000
ROWS_PER_FILE = 25_000
EXPECTED_FULL_ROWS = 1_997_992
GIB = 1024 ** 3


def q(name):
    return '"' + name.replace('"', '""') + '"'


def fq(table):
    return ".".join(q(x) for x in (DATABASE, SCHEMA, table))


def literal(value):
    # Bounds originate only from Snowflake CONTACT_ID values, not CLI strings.
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    if isinstance(value, bool):
        raise TypeError("Boolean contact IDs are not supported")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal) and value.is_finite():
        return format(value, "f")
    raise TypeError(f"Unsupported contact ID type: {type(value).__name__}")


def positive_int(value):
    n = int(value)
    if n <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return n


def get_login(region):
    import boto3
    reply = boto3.client("secretsmanager", region_name=region).get_secret_value(
        SecretId=os.environ["SECRET_ARN"])
    login = json.loads(reply["SecretString"])
    if not login.get("user") or not login.get("token"):
        raise ValueError("Secret must contain user and token")
    return login


def plan_source(login, contacts_per_batch):
    """Read only metadata, reconciliation counts and ordered contact identifiers.

    The filtered COUNT is a separate source-side audit, not the dataset used by
    Spark. Boundary discovery deliberately includes test contacts.
    """
    import snowflake.connector
    columns = {table: [] for table in TABLES}
    contact_types = {}
    bounds = []
    last_contact = None
    with snowflake.connector.connect(
        account=ACCOUNT, host=HOST, user=login["user"], password=login["token"],
        database=DATABASE, schema=SCHEMA, warehouse=WAREHOUSE, role=ROLE,
        session_parameters={"TIMEZONE": "UTC"},
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(f"""SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
                FROM {q(DATABASE)}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION""", (SCHEMA,))
            for table, name, dtype in cur:
                if table in columns:
                    columns[table].append(name)
                    if name == "CONTACT_ID":
                        contact_types[table] = dtype
            required = {BASE: {"CONTACT_ID", "CAMPAIGN_ID", "MAIL_DATE", "IS_TEST_ROW"},
                        TRANSACTIONS: set(TX_FIELDS)}
            required.update({t: {"CONTACT_ID", "SNAPSHOT_DATE", "IS_TEST_ROW"} for t in SNAPSHOTS})
            for table, names in columns.items():
                if len(names) != 250:
                    raise RuntimeError(f"{table}: expected 250 source columns, got {len(names)}")
                if not required[table].issubset(names):
                    raise RuntimeError(f"Missing required columns in {table}: {required[table] - set(names)}")
                print(f"{table}: {len(names)} source columns", flush=True)
            if len(contact_types) != len(TABLES) or len(set(contact_types.values())) != 1:
                raise RuntimeError("CONTACT_ID types differ; review before range batching")
            cur.execute(f"""SELECT COUNT(*), COUNT(DISTINCT CONTACT_ID, CAMPAIGN_ID),
                    COALESCE(COUNT_IF(CONTACT_ID IS NULL OR CAMPAIGN_ID IS NULL OR MAIL_DATE IS NULL),0)
                FROM {fq(BASE)} WHERE IS_TEST_ROW = 0""")
            expected, unique, invalid = map(int, cur.fetchone())
            if not expected or expected != unique or invalid:
                raise RuntimeError(f"Invalid eligible source population: {expected=}, {unique=}, {invalid=}")
            if expected != EXPECTED_FULL_ROWS:
                print(f"WARNING: source has {expected:,} eligible rows, PDF baseline is {EXPECTED_FULL_ROWS:,}", flush=True)
            # Ordered DISTINCT keys are used solely to define disjoint read ranges.
            # Do not fetch transaction or predictor data through this driver cursor.
            cur.execute(f"SELECT DISTINCT CONTACT_ID FROM {fq(BASE)} "
                        "WHERE CONTACT_ID IS NOT NULL ORDER BY CONTACT_ID")
            n = 0
            while True:
                rows = cur.fetchmany(10_000)
                if not rows:
                    break
                for (contact_id,) in rows:
                    if n % contacts_per_batch == 0:
                        literal(contact_id)  # Validate type before starting Spark.
                        bounds.append(contact_id)
                    last_contact = contact_id
                    n += 1
    if not bounds:
        raise RuntimeError("No contact ranges found")
    ranges = [(lower, bounds[i+1] if i+1 < len(bounds) else last_contact,
               i+1 == len(bounds)) for i, lower in enumerate(bounds)]
    print(f"Planned {len(ranges):,} ranges for {n:,} raw campaign contacts", flush=True)
    return columns, expected, ranges


def column_mapping(columns):
    counts = Counter(name.upper() for t in WIDE_TABLES for name in columns[t])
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
            if alias.upper() in used or alias.startswith("_PRESCREEN_"):
                raise ValueError(f"Output column collision: {alias}")
            used.add(alias.upper())
            mapping[table][name] = alias
    return mapping


def range_query(table, lower, upper, include_upper=False):
    fields = ", ".join(q(c) for c in TX_FIELDS) if table == TRANSACTIONS else "*"
    sql = f"SELECT {fields} FROM {fq(table)} WHERE {q('CONTACT_ID')} >= {literal(lower)}"
    if upper is not None:
        op = "<=" if include_upper else "<"
        sql += f" AND {q('CONTACT_ID')} {op} {literal(upper)}"
    return sql


def check_disk(work, minimum_bytes=GIB):
    free = shutil.disk_usage(work).free
    if free < minimum_bytes:
        raise RuntimeError(f"Low EBS scratch space: {free / GIB:.2f} GiB free at {work}. "
                           "Increase EBS or decrease --contacts-per-batch before retrying.")
    return free


def create_spark(region, work):
    from pyspark.sql import SparkSession
    spill = work / "spill"
    buffer_dir = work / "s3-buffer"
    for p in (spill, buffer_dir):
        p.mkdir(mode=0o700, exist_ok=True)
    # SPARK_LOCAL_DIRS is checked by Spark before spark.local.dir in local mode.
    os.environ["SPARK_LOCAL_DIRS"] = str(spill)
    return (SparkSession.builder.appName("PrescreenEC2PySpark")
            .config("spark.local.dir", str(spill))
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.redaction.regex", "(?i)secret|password|token|access[.]?key")
            .config("spark.sql.redaction.options.regex", "(?i)url|secret|password|token|access[.]?key")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", str(32 * 1024 * 1024))
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")
            .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
            .config("spark.sql.parquet.columnarReaderBatchSize", "256")
            .config("spark.hadoop.fs.s3a.endpoint.region", region)
            .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
            .config("spark.hadoop.fs.s3a.buffer.dir", str(buffer_dir))
            .config("spark.hadoop.fs.s3a.multipart.size", str(32 * 1024 * 1024))
            .config("spark.hadoop.fs.s3a.fast.upload.active.blocks", "1")
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
            .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
            .getOrCreate())


def read_raw_batch(spark, login, table, lower, upper, include_upper, stage, columns):
    """Materialize one raw range to EC2 EBS, then read local Parquet.

    The materialization is an explicit engine boundary: subsequent Spark
    filters/joins cannot be translated back into a Snowflake query.
    """
    check_disk(stage)
    options = {"sfURL": HOST, "sfUser": login["user"], "sfPassword": login["token"],
               "sfDatabase": DATABASE, "sfSchema": SCHEMA, "sfWarehouse": WAREHOUSE,
               "sfRole": ROLE, "sfTimezone": "UTC", "autopushdown": "off",
               "use_copy_unload": "false", "partition_size_in_mb": "16"}
    source = (spark.read.format("net.snowflake.spark.snowflake")
              .options(**options).option("query", range_query(table, lower, upper, include_upper)).load())
    expected = list(TX_FIELDS) if table == TRANSACTIONS else columns[table]
    if source.columns != expected:
        raise RuntimeError(f"Unexpected source column names/order for {table}")
    path = (stage / table).as_uri()
    (source.write.mode("errorifexists").option("compression", "snappy")
     .option("parquet.block.size", 16 * 1024 * 1024).parquet(path))
    check_disk(stage)
    return spark.read.parquet(path)


def eligible(df):
    from pyspark.sql import functions as F
    # IS_TEST_ROW=0 excludes NULL as specified in the PDF.
    from pyspark.sql.types import BooleanType
    flag = F.col("IS_TEST_ROW")
    if isinstance(df.schema["IS_TEST_ROW"].dataType, BooleanType):
        return df.filter(flag == F.lit(False))
    return df.filter(flag == F.lit(0))


def prepare_base(raw, mapping, limit=None):
    from pyspark.sql import functions as F
    base = eligible(raw)
    if limit is not None:
        # A deterministic sample within this contact range; full run has no limit.
        base = base.orderBy(*KEYS).limit(limit)
    return base.select(*(F.col(name).alias(alias) for name, alias in mapping.items()))


def choose_snapshot(mailings, raw, mapping):
    from pyspark.sql import functions as F, Window
    c = F.broadcast(mailings).alias("c")
    s = eligible(raw).alias("s")
    matches = c.join(s, (F.col("c.CONTACT_ID") == F.col("s.CONTACT_ID")) &
                     (F.col("s.SNAPSHOT_DATE") <= F.col("c.MAIL_DATE")), "inner")
    w = Window.partitionBy(F.col("c.CONTACT_ID"), F.col("c.CAMPAIGN_ID")).orderBy(
        F.col("s.SNAPSHOT_DATE").desc_nulls_last())
    # If multiple rows share the exact latest timestamp, ROW_NUMBER selects one;
    # the PDF does not specify a tie-breaker.
    return (matches.withColumn("_PRESCREEN_RN", F.row_number().over(w))
            .filter(F.col("_PRESCREEN_RN") == 1)
            .select(F.col("c.CONTACT_ID").alias("CONTACT_ID"),
                    F.col("c.CAMPAIGN_ID").alias("CAMPAIGN_ID"),
                    *(F.col(f"s.`{name.replace('`', '``')}`").alias(alias)
                      for name, alias in mapping.items())))


def aggregate_transactions(mailings, raw):
    from pyspark.sql import functions as F
    c = F.broadcast(mailings).alias("c")
    t = eligible(raw).filter(F.upper(F.col("STATUS")) == "POSTED").alias("t")
    matches = c.join(t, (F.col("c.CONTACT_ID") == F.col("t.CONTACT_ID")) &
                     (F.col("t.TRANSACTION_DATE") >= (F.col("c.MAIL_DATE") - F.expr("INTERVAL 365 DAYS"))) &
                     (F.col("t.TRANSACTION_DATE") < F.col("c.MAIL_DATE")), "inner")
    return (matches.select(F.col("c.CONTACT_ID").alias("CONTACT_ID"),
                           F.col("c.CAMPAIGN_ID").alias("CAMPAIGN_ID"),
                           F.col("t.TRANSACTION_ID").alias("TRANSACTION_ID"),
                           F.col("t.AMOUNT_USD").alias("AMOUNT_USD"))
            .groupBy(*KEYS).agg(F.countDistinct("TRANSACTION_ID").alias(AGGREGATES[0]),
                                F.sum("AMOUNT_USD").alias(AGGREGATES[1]),
                                F.avg("AMOUNT_USD").alias(AGGREGATES[2]),
                                F.max("AMOUNT_USD").alias(AGGREGATES[3])))


def join_batch(base, snapshots, txn_raw, mapping):
    from pyspark.sql import functions as F
    mailings = base.select(*KEYS, F.col(mapping[BASE]["MAIL_DATE"]).alias("MAIL_DATE"))
    result = base
    for table in SNAPSHOTS:
        latest = choose_snapshot(mailings, snapshots[table], mapping[table])
        result = result.join(latest, list(KEYS), "left")
    tx = aggregate_transactions(mailings, txn_raw)
    result = result.join(tx, list(KEYS), "left")
    # Zero for missing count/sum only. Average and maximum stay NULL.
    for col in AGGREGATES[:2]:
        result = result.withColumn(col, F.coalesce(F.col(col), F.lit(0).cast(result.schema[col].dataType)))
    output = [alias for t in WIDE_TABLES for alias in mapping[t].values()] + list(AGGREGATES)
    return result.select(*output)


def process_range(spark, login, columns, mapping, lower, upper, include_upper, stage, path, remaining, rows_per_file):
    from pyspark.sql import functions as F
    raw_base = read_raw_batch(spark, login, BASE, lower, upper, include_upper, stage, columns)
    base = prepare_base(raw_base, mapping[BASE], remaining)
    audit = base.select(*KEYS, F.col(mapping[BASE]["MAIL_DATE"]).alias("MAIL_DATE")).agg(
        F.count("*").alias("rows"), F.countDistinct(*KEYS).alias("pairs"),
        F.count(F.when(F.col("CONTACT_ID").isNull() | F.col("CAMPAIGN_ID").isNull() |
                       F.col("MAIL_DATE").isNull(), 1)).alias("invalid")).first()
    n = int(audit["rows"])
    if n != audit["pairs"] or audit["invalid"]:
        raise RuntimeError("Invalid or duplicate mailing keys in local batch")
    if not n:
        return 0
    snapshots = {table: read_raw_batch(spark, login, table, lower, upper, include_upper, stage, columns)
                 for table in SNAPSHOTS}
    txn = read_raw_batch(spark, login, TRANSACTIONS, lower, upper, include_upper, stage, columns)
    result = join_batch(base, snapshots, txn, mapping)
    if len(result.columns) != 1754:
        raise RuntimeError(f"Expected 1754 columns, got {len(result.columns)}")
    # No global collect, cache, coalesce(1), or full-table shuffle.
    (result.write.mode("append").option("compression", "snappy")
     .option("maxRecordsPerFile", rows_per_file)
     .option("parquet.block.size", 16 * 1024 * 1024).parquet(path))
    return n


def validate(spark, path, expected, output_columns):
    from pyspark.sql import functions as F
    saved = spark.read.parquet(path)
    if saved.columns != output_columns:
        raise RuntimeError("Saved columns do not match expected names/order")
    result = saved.agg(F.count("*").alias("rows"), F.countDistinct(*KEYS).alias("pairs")).first()
    rows, pairs = int(result["rows"]), int(result["pairs"])
    print(f"PySpark: {rows:,} rows, {pairs:,} unique pairs, {len(saved.columns):,} columns", flush=True)
    if rows != expected or pairs != expected:
        raise RuntimeError(f"Validation failed: expected {expected:,} rows/pairs; got {rows:,}/{pairs:,}")
    return rows, pairs


def verify_resume(spark, login, path, boundary, expected_existing, output_columns):
    """Read-only audit: require exact equality of saved and eligible prefix keys."""
    from pyspark.sql import functions as F
    saved = spark.read.parquet(path)
    if saved.columns != output_columns:
        raise RuntimeError("Existing S3 columns differ from expected names/order")
    keys = saved.select(*KEYS)
    audit = keys.agg(F.count("*").alias("rows"), F.countDistinct(*KEYS).alias("pairs"),
                     F.max("CONTACT_ID").alias("max_id")).first()
    if int(audit["rows"]) != expected_existing or int(audit["pairs"]) != expected_existing:
        raise RuntimeError(f"Existing S3 key audit failed: {audit}; expected {expected_existing:,}")
    if audit["max_id"] is None or audit["max_id"] >= boundary:
        raise RuntimeError("Existing output overlaps the requested resume range")
    query = (f"SELECT CONTACT_ID, CAMPAIGN_ID FROM {fq(BASE)} "
             f"WHERE IS_TEST_ROW = 0 AND CONTACT_ID < {literal(boundary)}")
    options = {"sfURL": HOST, "sfUser": login["user"], "sfPassword": login["token"],
               "sfDatabase": DATABASE, "sfSchema": SCHEMA, "sfWarehouse": WAREHOUSE,
               "sfRole": ROLE, "sfTimezone": "UTC", "autopushdown": "off",
               "use_copy_unload": "false", "partition_size_in_mb": "16"}
    source_keys = (spark.read.format("net.snowflake.spark.snowflake")
                   .options(**options).option("query", query).load().select(*KEYS))
    source_count = source_keys.count()
    if source_count != expected_existing:
        raise RuntimeError(f"Source prefix contains {source_count:,} keys, expected {expected_existing:,}")
    # plan_source checks source key uniqueness across the full population. Since
    # both sides have equal counts and unique keys, one anti join is sufficient.
    if source_keys.join(keys, list(KEYS), "left_anti").limit(1).count():
        raise RuntimeError("Saved S3 keys do not exactly match the eligible Snowflake prefix")
    print(f"Resume audit passed: {expected_existing:,} existing keys; next range starts at {boundary}", flush=True)
    return expected_existing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=positive_int, help="Maximum mailing rows (sample only)")
    parser.add_argument("--contacts-per-batch", type=positive_int, default=CONTACTS_PER_BATCH)
    parser.add_argument("--rows-per-file", type=positive_int, default=ROWS_PER_FILE)
    parser.add_argument("--work-dir", default=str(Path.home() / "prescreen_pyspark_work"),
                        help="Local EBS scratch root; do not use RAM-backed /tmp")
    parser.add_argument("--resume-path", required=True, help="Existing full-run s3a:// folder")
    parser.add_argument("--start-batch", required=True, type=positive_int)
    parser.add_argument("--expected-existing", required=True, type=positive_int)
    parser.add_argument("--audit-only", action="store_true", help="Verify saved keys without writing")
    args = parser.parse_args()
    if args.limit is not None:
        parser.error("Resume supports full extraction only")
    region = os.environ["AWS_DEFAULT_REGION"]
    bucket = os.environ["S3_BUCKET"]
    login = get_login(region)
    batch_size = min(args.contacts_per_batch, args.limit) if args.limit else args.contacts_per_batch
    root = Path(args.work_dir).expanduser().resolve()
    if root == Path("/tmp") or Path("/tmp") in root.parents:
        raise ValueError("Use EBS scratch, not /tmp")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    free = check_disk(root, 2 * GIB)
    print(f"EBS scratch: {root} ({free / GIB:.2f} GiB free)", flush=True)
    if args.limit is None and free < 15 * GIB:
        print("WARNING: less than 15 GiB free; full run may fail during shuffle/staging. "
              "30 GiB EBS recommended, or use smaller batches after benchmarking.", flush=True)
    columns, full_expected, ranges = plan_source(login, batch_size)
    mapping = column_mapping(columns)
    output_columns = [alias for table in WIDE_TABLES for alias in mapping[table].values()] + list(AGGREGATES)
    expected = min(full_expected, args.limit) if args.limit else full_expected
    import re
    path = args.resume_path.rstrip("/") + "/"
    root_prefix = f"s3a://{bucket}/prescreen/joined_data/full/"
    if not path.startswith(root_prefix):
        raise ValueError("Resume path must point to a full run in S3_BUCKET")
    folder = path[len(root_prefix):].rstrip("/")
    if not re.fullmatch(r"pyspark_run_[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}", folder):
        raise ValueError("Unexpected full-run folder name")
    if expected != EXPECTED_FULL_ROWS or len(ranges) != 200 or batch_size != CONTACTS_PER_BATCH:
        raise RuntimeError("Full source count or range plan differs from the original run")
    if not 2 <= args.start_batch <= len(ranges):
        raise ValueError("Invalid start batch")
    if args.expected_existing >= expected:
        raise ValueError("Existing row count must be smaller than full expected count")
    run_id = folder.removeprefix("pyspark_run_")
    prefix = f"prescreen/joined_data/full/{folder}"
    boundary = ranges[args.start_batch - 1][0]
    print(f"Expected: {expected:,} mailings, {len(output_columns):,} columns", flush=True)
    print(f"Output: {path}", flush=True)
    total = 0
    completed_batches = args.start_batch - 1
    # Dedicated scratch is cleaned on normal termination or Python exceptions.
    with tempfile.TemporaryDirectory(prefix="run_", dir=root) as scratch:
        work = Path(scratch)
        spark = create_spark(region, work)
        try:
            spark.sparkContext.setLogLevel("WARN")
            total = verify_resume(spark, login, path, boundary, args.expected_existing, output_columns)
            if args.audit_only:
                print("Audit only: no S3 data written", flush=True)
                return
            for i, (lower, upper, include_upper) in enumerate(ranges, 1):
                if i < args.start_batch:
                    continue
                if args.limit is not None and total >= expected:
                    break
                remaining = expected - total if args.limit is not None else None
                print(f"Batch {i}/{len(ranges)}: reading raw Snowflake tables...", flush=True)
                with tempfile.TemporaryDirectory(prefix=f"batch_{i:05d}_", dir=work) as tmp:
                    n = process_range(spark, login, columns, mapping, lower, upper, include_upper, Path(tmp),
                                      path, remaining, args.rows_per_file)
                total += n
                completed_batches += 1
                print(f"Batch {i}/{len(ranges)} written: {n:,} expected mailing rows; "
                      f"cumulative {total:,}/{expected:,}", flush=True)
                # Release batch plans and allow Spark to clean old shuffle data.
                spark.catalog.clearCache()
                gc.collect()
                if total > expected:
                    raise RuntimeError("Source population changed or ranges overlapped")
            if total != expected:
                raise RuntimeError(f"Processed {total:,} source mailings, expected {expected:,}")
            rows, pairs = validate(spark, path, expected, output_columns)
            import boto3
            s3 = boto3.client("s3", region_name=region)
            manifest = {"rows": rows, "unique_pairs": pairs, "columns": len(output_columns),
                        "column_mapping": mapping, "transaction_aggregates": list(AGGREGATES),
                        "contacts_per_batch": batch_size, "max_rows_per_file": args.rows_per_file,
                        "limit": args.limit, "batches_processed": completed_batches,
                        "resumed_from_batch": args.start_batch, "rows_before_resume": args.expected_existing,
                        "run_id": run_id, "source_schema": f"{DATABASE}.{SCHEMA}",
                        "transformation_engine": "PySpark on EC2"}
            s3.put_object(Bucket=bucket, Key=f"{prefix}/_manifest.json",
                          Body=json.dumps(manifest, indent=2).encode(), ContentType="application/json")
            s3.put_object(Bucket=bucket, Key=f"{prefix}/_SUCCESS", Body=b"")
            print(f"Completed: {path}", flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
