"""Validate one physical-file SQL sample against DuckDB, across all formats."""
import argparse
import json
import os
import resource
import tempfile
import time

import duckdb

parser = argparse.ArgumentParser()
parser.add_argument('--format', choices=['csv', 'json', 'ndjson', 'parquet'], required=True)
parser.add_argument('--source', choices=['local', 's3'], required=True)
parser.add_argument('--case', choices=['inner', 'left'], required=True)
parser.add_argument('--file-pattern', default='part-*')
parser.add_argument('--sql-rows', type=int, default=100000000)
args = parser.parse_args()
with tempfile.TemporaryDirectory(prefix='duck-file-bench-', dir='/workspace/work/all-format-perf') as temp:
    connection = duckdb.connect(config={'threads': 1, 'memory_limit': '256MiB', 'temp_directory': temp})
    connection.execute('SET preserve_insertion_order=false')
    uri = f'/workspace/fssql-data/wide-100m-v1/{args.format}/{args.file_pattern}.{args.format}'
    if args.source == 's3':
        connection.execute("SET extension_directory='/workspace/.fssql-dev/duckdb-extensions'")
        connection.execute('LOAD httpfs')
        connection.execute("SET s3_endpoint='127.0.0.1:19000'")
        connection.execute('SET s3_use_ssl=false')
        connection.execute("SET s3_url_style='path'")
        connection.execute("SET s3_region='us-east-1'")
        connection.execute('SET s3_access_key_id=?', [os.environ['FSSQL_MINIO_ACCESS_KEY']])
        connection.execute('SET s3_secret_access_key=?', [os.environ['FSSQL_MINIO_SECRET_KEY']])
        uri = f"s3://{os.environ['FSSQL_MINIO_BUCKET']}/wide-100m-v1/{args.format}/{args.file_pattern}.{args.format}"
    options = ''
    if args.format == 'json':
        options = ", format='array'"
    if args.format != 'parquet':
        fields = ["'id':'BIGINT'"] + [f"'{chr(name)}':'BIGINT'" for name in range(ord('a'), ord('n') + 1)] + ["'o':'VARCHAR'"]
        options += ', columns={' + ','.join(fields) + '}'
        if args.format == 'csv':
            options += ", header=true, auto_detect=false, delim=',', buffer_size=1048576"
    reader = f"read_{args.format}('{uri}'{options})"
    fact = f'(SELECT id%1000 AS grp FROM {reader})'
    if args.case == 'inner':
        sql = f'SELECT COUNT(*),SUM(d.weight) FROM {fact} f JOIN (SELECT id AS grp,1.0+CAST(id AS DOUBLE)*0.5 AS weight FROM range(1000) t(id)) d ON f.grp=d.grp'
        expected = [(args.sql_rows, args.sql_rows * 250.75)]
    else:
        sql = f'SELECT COUNT(*),COUNT(d.grp) FROM {fact} f LEFT JOIN (SELECT id AS grp FROM range(500) t(id)) d ON f.grp=d.grp'
        expected = [(args.sql_rows, args.sql_rows // 2)]
    before = resource.getrusage(resource.RUSAGE_SELF)
    start = time.perf_counter()
    result = connection.execute(sql).fetchall()
    seconds = time.perf_counter() - start
    after = resource.getrusage(resource.RUSAGE_SELF)
    assert result == expected, (result, expected)
    output = {'format': args.format, 'source': args.source, 'case': args.case, 'rows': args.sql_rows, 'seconds': seconds, 'cpu_seconds': after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime, 'reference_version': duckdb.__version__, 'sql': sql, 'process_max_rss_bytes': after.ru_maxrss * 1024}
    output['sum' if args.case == 'inner' else 'matched'] = result[0][1]
    print(json.dumps(output))
