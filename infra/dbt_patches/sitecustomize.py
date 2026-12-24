"""PyHive compatibility for dbt unit-test DDL on Spark Thrift.

Spark Thrift can return a successful operation handle with hasResultSet=false
for CREATE TEMPORARY VIEW. PyHive 0.7.0 raises while dbt's unit-test macro
fetches the empty DDL result. Treat a successful no-result operation as an
empty result set; normal SELECT result handling remains unchanged.
"""

from pyhive import hive
from TCLIService import ttypes


def _fetch_more_allow_empty_ddl(self):
    assert self._state == self._STATE_RUNNING, "Should be running in _fetch_more"
    assert self._operationHandle is not None, "Should have an operation handle in _fetch_more"
    if not self._operationHandle.hasResultSet:
        self._state = self._STATE_FINISHED
        return

    request = ttypes.TFetchResultsReq(
        operationHandle=self._operationHandle,
        orientation=ttypes.TFetchOrientation.FETCH_NEXT,
        maxRows=self.arraysize,
    )
    response = self._connection.client.FetchResults(request)
    hive._check_status(response)
    if response.results.columns is None:
        self._state = self._STATE_FINISHED
        return

    assert not response.results.rows, "expected data in columnar format"
    schema = self.description
    columns = [
        hive._unwrap_column(column, column_schema[1])
        for column, column_schema in zip(response.results.columns, schema)
    ]
    new_data = list(zip(*columns))
    self._data += new_data
    if not new_data:
        self._state = self._STATE_FINISHED


hive.Cursor._fetch_more = _fetch_more_allow_empty_ddl
