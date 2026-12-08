"""Prescreen: Snowflake point-in-time join -> S3 Parquet -> PySpark validation.

Retains all fields of eligible campaign/snapshot records and all fields of
eligible transactions as JSON objects inside TRANSACTION_HISTORY_JSON.
Run with optional --limit 1000 using the AWS role and secret from the PDF.
No training or feature engineering is performed here.
"""
import argparse
import json
import os
import re
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ACCOUNT = 'jubhawe-ig37785'
DATABASE = 'PRESCREEN_POC_DB'
WAREHOUSE = 'PRESCREEN_POC_WH'
ROLE = 'PRESCREEN_PIPELINE_READER'
OUTCOMES = 'CAMPAIGN_OUTCOMES'
TRANSACTIONS = 'CUSTOMER_TRANSACTIONS'
SNAPSHOTS = {
    'DEMO': 'CUSTOMER_DEMOGRAPHICS',
    'BUREAU': 'CUSTOMER_BUREAU',
    'BUSINESS': 'BUSINESS_INFORMATION',
    'ADDRESS': 'ADDRESS_QUALITY',
    'PROMO': 'PROMOTIONAL_HISTORY',
    'FICO': 'CUSTOMER_FICO',
}
TABLES = [OUTCOMES, *SNAPSHOTS.values(), TRANSACTIONS]
ROWS_PER_FILE = 50_000
ROW_GROUP_ROWS = 1_024
ROW_GROUP_BYTES = 64 * 1024 * 1024
DERIVED = ['POSTED_TXN_COUNT_365D', 'POSTED_TXN_AMOUNT_365D',
           'POSTED_TXN_AVG_AMOUNT_365D', 'TRANSACTION_HISTORY_JSON']


def q(name):
    return '"' + name.replace('"', '""') + '"'


def fq(schema, table):
    return '.'.join(map(q, (DATABASE, schema, table)))


def connect(schema, region):
    import boto3
    import snowflake.connector
    reply = boto3.client('secretsmanager', region_name=region).get_secret_value(
        SecretId=os.environ['SECRET_ARN'])
    login = json.loads(reply['SecretString'])
    return snowflake.connector.connect(
        account=ACCOUNT, host=ACCOUNT + '.snowflakecomputing.com',
        user=login['user'], password=login['token'], database=DATABASE,
        schema=schema, warehouse=WAREHOUSE, role=ROLE,
        arrow_number_to_decimal=True,
        session_parameters={"ROWS_PER_RESULTSET": 0},
    )


def get_columns(conn, schema):
    result = {name: [] for name in TABLES}
    with conn.cursor() as cur:
        cur.execute(f'''SELECT TABLE_NAME, COLUMN_NAME
            FROM {DATABASE}.INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION''',
            (schema,))
        for table, column in cur:
            if table in result:
                result[table].append(column)
    for table, columns in result.items():
        if not columns:
            raise RuntimeError(f'No visible columns for {table}')
        print(f'{table}: {len(columns)} source columns', flush=True)
    return result


def population_sql(schema, limit=None):
    sql = f'SELECT * FROM {fq(schema, OUTCOMES)} WHERE IS_TEST_ROW = 0'
    if limit is not None:
        sql += f' ORDER BY CAMPAIGN_ID, CONTACT_ID LIMIT {int(limit)}'
    return sql


def build_sql(schema, columns, limit=None):
    """Generate unique output names while retaining original model fields."""
    campaign = population_sql(schema, limit)
    counts = Counter(col.upper() for t in [OUTCOMES, *SNAPSHOTS.values()]
                     for col in columns[t])
    used = set(DERIVED) | {col.upper() for col in columns[OUTCOMES]}
    if set(DERIVED) & {col.upper() for col in columns[OUTCOMES]}:
        raise ValueError('Campaign columns conflict with generated field names')
    ctes = [f'campaign AS ({campaign})']
    select = ['c.' + q(col) for col in columns[OUTCOMES]]
    joins = []
    mapping = {OUTCOMES: {col: col for col in columns[OUTCOMES]}}
    for alias, table in SNAPSHOTS.items():
        mapping[table] = {}
        # Rename source columns in the CTE itself, keeping join keys separate.
        fields = []
        for col in columns[table]:
            name = col if counts[col.upper()] == 1 and col.upper() not in used else f'{alias}_{col}'
            if name.upper() in used or name.upper() in {'_JOIN_CAMPAIGN_ID', '_JOIN_CONTACT_ID'}:
                raise ValueError(f'Output column collision: {name}')
            used.add(name.upper())
            mapping[table][col] = name
            fields.append(f's.{q(col)} AS {q(name)}')
            select.append(f'{alias}.{q(name)}')
        ctes.append(f'''{alias} AS (
            SELECT c.CAMPAIGN_ID AS _JOIN_CAMPAIGN_ID,
                   c.CONTACT_ID AS _JOIN_CONTACT_ID,
                   {', '.join(fields)}
            FROM campaign c
            JOIN (SELECT * FROM {fq(schema, table)} WHERE IS_TEST_ROW = 0) s
              ON s.CONTACT_ID = c.CONTACT_ID AND s.SNAPSHOT_DATE <= c.MAIL_DATE
            QUALIFY ROW_NUMBER() OVER (
              PARTITION BY c.CAMPAIGN_ID, c.CONTACT_ID
              ORDER BY s.SNAPSHOT_DATE DESC) = 1
        )''')
        joins.append(f'''LEFT JOIN {alias}
            ON c.CAMPAIGN_ID = {alias}._JOIN_CAMPAIGN_ID
            AND c.CONTACT_ID = {alias}._JOIN_CONTACT_ID''')
    # A separate object per actual transaction retains all 250 keys, including nulls.
    ctes.append(f'''txn_source AS (
        SELECT t.CONTACT_ID, t.TRANSACTION_ID, t.TRANSACTION_DATE, t.AMOUNT_USD,
               OBJECT_CONSTRUCT_KEEP_NULL(t.*) AS TXN_RECORD
        FROM {fq(schema, TRANSACTIONS)} t
        WHERE t.IS_TEST_ROW = 0 AND UPPER(t.STATUS) = 'POSTED'
    )''')
    ctes.append('''txn AS (
        SELECT c.CAMPAIGN_ID, c.CONTACT_ID,
               COUNT(DISTINCT t.TRANSACTION_ID) AS POSTED_TXN_COUNT_365D,
               SUM(t.AMOUNT_USD) AS POSTED_TXN_AMOUNT_365D,
               AVG(t.AMOUNT_USD) AS POSTED_TXN_AVG_AMOUNT_365D,
               ARRAY_AGG(t.TXN_RECORD) WITHIN GROUP (
                   ORDER BY t.TRANSACTION_DATE, t.TRANSACTION_ID) AS TXN_HISTORY
        FROM campaign c JOIN txn_source t
          ON t.CONTACT_ID = c.CONTACT_ID
         AND t.TRANSACTION_DATE >= DATEADD(day, -365, c.MAIL_DATE)
         AND t.TRANSACTION_DATE < c.MAIL_DATE
        GROUP BY c.CAMPAIGN_ID, c.CONTACT_ID
    )''')
    select += [
        'COALESCE(t.POSTED_TXN_COUNT_365D, 0) AS POSTED_TXN_COUNT_365D',
        'COALESCE(t.POSTED_TXN_AMOUNT_365D, 0) AS POSTED_TXN_AMOUNT_365D',
        't.POSTED_TXN_AVG_AMOUNT_365D',
        'TO_JSON(COALESCE(t.TXN_HISTORY, ARRAY_CONSTRUCT())) AS TRANSACTION_HISTORY_JSON',
    ]
    joins.append('LEFT JOIN txn t ON c.CAMPAIGN_ID = t.CAMPAIGN_ID AND c.CONTACT_ID = t.CONTACT_ID')
    mapping[TRANSACTIONS] = {col: f'TRANSACTION_HISTORY_JSON[].{col}' for col in columns[TRANSACTIONS]}
    sql = ('WITH ' + ',\n'.join(ctes) + '\nSELECT\n' + ',\n'.join(select)
           + '\nFROM campaign c\n' + '\n'.join(joins))
    return sql, mapping, len(select)


def expected_population(conn, schema, limit):
    with conn.cursor() as cur:
        cur.execute(f'''SELECT COUNT(*), COUNT(DISTINCT CAMPAIGN_ID, CONTACT_ID),
                COALESCE(COUNT_IF(CAMPAIGN_ID IS NULL OR CONTACT_ID IS NULL OR MAIL_DATE IS NULL), 0)
                FROM ({population_sql(schema, limit)}) p''')
        rows, pairs, invalid = map(int, cur.fetchone())
    if not rows or rows != pairs or invalid:
        raise RuntimeError(f'Invalid population: {rows} rows, {pairs} keys, {invalid} invalid rows')
    return rows


def fetch_complete_batches(cur, conn, expected_rows):
    """Read every Snowflake result chunk, checking the advertised row counts."""
    query_id = cur.sfqid
    result_batches = cur.get_result_batches() or []
    advertised = sum(b.rowcount for b in result_batches)
    if advertised != expected_rows:
        # Reattach to the completed query to refresh the result/chunk metadata.
        cur.get_results_from_sfqid(query_id)
        result_batches = cur.get_result_batches() or []
        advertised = sum(b.rowcount for b in result_batches)
    if advertised != expected_rows:
        # Re-read the saved server result instead of rerunning the expensive join.
        # Query IDs come from Snowflake, but validate before interpolating.
        if not re.fullmatch(r'[0-9a-fA-F-]+', query_id):
            raise RuntimeError('Unexpected Snowflake query ID')
        cur.execute(f"SELECT * FROM TABLE(RESULT_SCAN('{query_id}'))")
        result_batches = cur.get_result_batches() or []
        advertised = sum(b.rowcount for b in result_batches)
    print(f'Snowflake result: {advertised:,} rows in {len(result_batches):,} batches', flush=True)
    if advertised != expected_rows:
        raise RuntimeError(f'Snowflake returned {advertised:,} rows; expected {expected_rows:,}')
    for result_batch in result_batches:
        if not result_batch.rowcount:
            continue
        batch = result_batch.to_arrow(connection=conn, force_microsecond_precision=True)
        if batch.num_rows != result_batch.rowcount:
            # Retry this individual download once before failing; never skip rows.
            batch = result_batch.to_arrow(connection=conn, force_microsecond_precision=True)
        if batch.num_rows != result_batch.rowcount:
            raise RuntimeError(f'Incomplete result batch: {batch.num_rows:,} of {result_batch.rowcount:,} rows')
        yield batch


def export_batches(conn, sql, s3, bucket, prefix, expected_columns, expected_rows):
    """Stream Arrow batches into Parquet parts of at most 50,000 rows."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    total = 0
    schema = None
    part_index = 0
    part_rows = 0
    writer = None
    path = None
    pending = []
    pending_rows = 0
    pending_bytes = 0

    with conn.cursor() as cur, tempfile.TemporaryDirectory() as workdir:
        def flush_row_group():
            nonlocal pending_rows, pending_bytes
            if not pending:
                return
            # Concatenation normally reuses Arrow buffers rather than copying rows.
            table = pa.concat_tables(pending)
            writer.write_table(table, row_group_size=ROW_GROUP_ROWS)
            pending.clear()
            pending_rows = 0
            pending_bytes = 0

        def finish_part():
            nonlocal writer, part_index, part_rows, total, path
            if writer is None:
                return
            flush_row_group()
            writer.close()
            writer = None
            s3.upload_file(str(path), bucket, f'{prefix}/{path.name}')
            total += part_rows
            print(f'{path.name}: {part_rows:,} rows; cumulative {total:,}', flush=True)
            path.unlink()
            part_index += 1
            part_rows = 0
            path = None

        print('Executing Snowflake join...', flush=True)
        cur.execute(sql)
        print(f'Snowflake query ID: {cur.sfqid}', flush=True)
        try:
            for batch in fetch_complete_batches(cur, conn, expected_rows):
                if batch is None or batch.num_rows == 0:
                    continue
                if batch.num_columns != expected_columns:
                    raise RuntimeError('Unexpected output column count')
                if schema is None:
                    schema = batch.schema
                elif not schema.equals(batch.schema, check_metadata=False):
                    raise RuntimeError('Arrow schema changed across batches; inspect source types')
                offset = 0
                while offset < batch.num_rows:
                    if writer is None:
                        path = Path(workdir) / f'part-{part_index:06d}.parquet'
                        writer = pq.ParquetWriter(path, schema, compression='snappy')
                    # Limit each buffered row group by rows and approximate Arrow bytes.
                    # A single unusually large row may exceed the byte target.
                    take = min(batch.num_rows - offset,
                               ROWS_PER_FILE - part_rows,
                               ROW_GROUP_ROWS - pending_rows)
                    piece = batch.slice(offset, take)
                    if pending and pending_bytes + piece.nbytes > ROW_GROUP_BYTES:
                        flush_row_group()
                        continue
                    while piece.nbytes > ROW_GROUP_BYTES and take > 1:
                        take = max(1, take // 2)
                        piece = batch.slice(offset, take)
                    pending.append(piece)
                    pending_rows += take
                    pending_bytes += piece.nbytes
                    part_rows += take
                    offset += take
                    if pending_rows >= ROW_GROUP_ROWS or pending_bytes >= ROW_GROUP_BYTES:
                        flush_row_group()
                    if part_rows == ROWS_PER_FILE:
                        finish_part()
            if total + part_rows != expected_rows:
                raise RuntimeError(f'Fetched {total + part_rows:,} rows; expected {expected_rows:,}')
            finish_part()
        finally:
            if writer is not None:
                writer.close()
    return total


def read_and_validate(s3_path, expected_rows, expected_columns, region):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.appName('PrescreenExtract')
             .config('spark.hadoop.fs.s3a.endpoint.region', region)
             .config('spark.sql.session.timeZone', 'UTC')
             .getOrCreate())
    try:
        df = spark.read.parquet(s3_path)
        stats = df.agg(F.count('*').alias('rows'),
                       F.count_distinct('CAMPAIGN_ID', 'CONTACT_ID').alias('pairs')).first()
        print(f'PySpark: {stats.rows:,} rows, {stats.pairs:,} unique pairs, {len(df.columns)} columns', flush=True)
        if stats.rows != expected_rows or stats.pairs != expected_rows or len(df.columns) != expected_columns:
            raise RuntimeError('S3 validation failed')
    finally:
        spark.stop()


def main():
    import boto3
    parser = argparse.ArgumentParser()
    parser.add_argument('--limit', type=int, help='Limit campaign population for smoke test')
    parser.add_argument('--schema', choices=['PRESCREEN', 'PRESCREEN_PILOT_VERIFIED'], default='PRESCREEN')
    args = parser.parse_args()
    if args.limit is not None and args.limit <= 0:
        parser.error('--limit must be positive')
    region = os.environ['AWS_DEFAULT_REGION']
    bucket = os.environ['S3_BUCKET']
    run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid4().hex[:8]
    kind = 'sample' if args.limit is not None else 'full'
    prefix = f'prescreen/joined_data/{kind}/run_{run}'
    s3 = boto3.client('s3', region_name=region)
    path = f's3a://{bucket}/{prefix}/'
    print(f'Output: {path}', flush=True)
    with connect(args.schema, region) as conn:
        columns = get_columns(conn, args.schema)
        expected = expected_population(conn, args.schema, args.limit)
        sql, mapping, width = build_sql(args.schema, columns, args.limit)
        print(f'Expected: {expected:,} mailings, {width} top-level columns', flush=True)
        total = export_batches(conn, sql, s3, bucket, prefix, width, expected)
    if total != expected:
        raise RuntimeError(f'Exported {total:,} rows; expected {expected:,}')
    read_and_validate(path, expected, width, region)
    manifest = {'source_schema': args.schema, 'population_limit': args.limit,
                'rows': total, 'top_level_columns': width, 'max_rows_per_file': ROWS_PER_FILE,
                'column_mapping': mapping}
    s3.put_object(Bucket=bucket, Key=f'{prefix}/_manifest.json',
                  Body=json.dumps(manifest, indent=2).encode(), ContentType='application/json')
    s3.put_object(Bucket=bucket, Key=f'{prefix}/_SUCCESS', Body=b'')
    print(f'Completed: {path}', flush=True)


if __name__ == '__main__':
    main()
