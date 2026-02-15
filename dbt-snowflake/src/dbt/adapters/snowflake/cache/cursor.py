class DuckDBCacheCursor:
    def __init__(self, duckdb_cursor):
        self._cursor = duckdb_cursor
        self._description = duckdb_cursor.description

    @property
    def description(self):
        return self._description

    @property
    def rowcount(self):
        rc = self._cursor.rowcount
        return 0 if rc == -1 else rc

    @property
    def sqlstate(self):
        return None

    @property
    def sfqid(self):
        return "duckdb-cache"

    @property
    def stats(self):
        return None

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()

    def fetchmany(self, size=None):
        if size is None:
            return self._cursor.fetchmany()
        return self._cursor.fetchmany(size)

    def close(self):
        pass
