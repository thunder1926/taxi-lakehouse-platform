from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from decimal import Decimal

from pyhive import hive

conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
cur = conn.cursor()
cur.execute('select * from phase1.staging.dq_partition_metrics order by partition_key')
columns = [item[0] for item in cur.description]
rows = cur.fetchall()
canonical = []
for row in rows:
    item = {}
    for name, value in sorted(zip(columns, row)):
        if isinstance(value, Decimal):
            item[name] = format(value, 'f')
        elif isinstance(value, (date, datetime)):
            item[name] = value.isoformat()
        else:
            item[name] = value
    canonical.append(item)
encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
print(json.dumps({'status': 'passed', 'table': 'phase1.staging.dq_partition_metrics', 'row_count': len(rows), 'partition_keys': [str(row[columns.index('partition_key')]) for row in rows], 'column_count': len(columns), 'canonical_method': 'ordered partition rows, sorted column names, Decimal fixed strings, compact UTF-8 JSON, SHA-256', 'sha256': hashlib.sha256(encoded).hexdigest()}, sort_keys=True))
cur.close(); conn.close()
