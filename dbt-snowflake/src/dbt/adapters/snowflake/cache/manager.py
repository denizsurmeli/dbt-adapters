import hashlib
from typing import Optional, Tuple, TYPE_CHECKING

import sqlglot
from sqlglot import exp

from dbt.adapters.snowflake.connections import SnowflakeConnectionManager
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.events.logging import AdapterLogger

from dbt.adapters.snowflake.cache.router import SQLRouter, Target
from dbt.adapters.snowflake.cache.transforms import transform_sql
from dbt.adapters.snowflake.cache.duckdb_backend import DuckDBCacheBackend
from dbt.adapters.snowflake.cache.cursor import DuckDBCacheCursor

if TYPE_CHECKING:
    import agate

logger = AdapterLogger("Snowflake")


class CachingSnowflakeConnectionManager(SnowflakeConnectionManager):
    TYPE = "snowflake_cached"

    def __init__(self, profile, mp_context):
        super().__init__(profile, mp_context)
        self._duckdb_backend = None
        self._router = None
        self._cache_config = None

        creds = self.profile.credentials
        if hasattr(creds, "cache") and creds.cache and creds.cache.enabled:
            self._cache_config = creds.cache
            if self._cache_config.cached_tables:
                cached_fqns = {t.fqn() for t in self._cache_config.cached_tables}
                self._router = SQLRouter(cached_fqns)
            else:
                self._router = SQLRouter()
            self._duckdb_backend = DuckDBCacheBackend(self._cache_config.cache_dir)
            mode = (
                f"{len(self._cache_config.cached_tables)} tables"
                if self._cache_config.cached_tables
                else "all tables"
            )
            logger.info(
                f"DuckDB cache enabled: {mode}, "
                f"TTL={self._cache_config.ttl_seconds}s, "
                f"dir={self._cache_config.cache_dir}"
            )

    def execute(
        self, sql: str, auto_begin: bool = False, fetch: bool = False, limit: Optional[int] = None
    ) -> Tuple[AdapterResponse, "agate.Table"]:
        if not self._router or not self._duckdb_backend:
            return super().execute(sql, auto_begin, fetch, limit)

        target = self._router.classify(sql)
        if target == Target.SNOWFLAKE:
            logger.debug(f"[SNOWFLAKE] {sql[:120]}")
            return super().execute(sql, auto_begin, fetch, limit)

        try:
            return self._execute_on_duckdb(sql, fetch, limit)
        except Exception as e:
            logger.warning(f"[CACHE FALLBACK] DuckDB failed ({e}), falling back to Snowflake")
            return super().execute(sql, auto_begin, fetch, limit)

    def _execute_on_duckdb(
        self, sql: str, fetch: bool, limit: Optional[int]
    ) -> Tuple[AdapterResponse, "agate.Table"]:
        from dbt_common.clients.agate_helper import empty_table

        parsed = sqlglot.parse_one(sql, dialect="snowflake")
        is_ctas = isinstance(parsed, exp.Create) and parsed.expression is not None

        if is_ctas:
            result = self._handle_ctas(parsed, sql)
        else:
            duckdb_sql = transform_sql(sql)
            logger.info(f"[CACHE HIT] DuckDB: {duckdb_sql[:200]}")
            result = self._duckdb_backend.execute(duckdb_sql)

        cursor = DuckDBCacheCursor(result)
        response = self.get_response(cursor)

        if fetch:
            table = self.get_result_from_cursor(cursor, limit)
        else:
            table = empty_table()

        return response, table

    def _handle_ctas(self, parsed: exp.Create, original_sql: str):
        target_fqn = self._extract_target_fqn(parsed)

        if self._all_sources_local(parsed.expression):
            duckdb_sql = transform_sql(original_sql)
            logger.info(f"[CACHE HIT] Local CTAS: {duckdb_sql[:200]}")
            if target_fqn:
                self._duckdb_backend.ensure_schema(target_fqn)
            result = self._duckdb_backend.execute(duckdb_sql)
        else:
            inner = parsed.expression
            if isinstance(inner, exp.Subquery):
                inner = inner.this
            inner_sql = inner.sql(dialect="snowflake")
            sql_hash = hashlib.md5(inner_sql.encode()).hexdigest()

            if target_fqn and self._duckdb_backend.has_cached_result(
                target_fqn, sql_hash, self._cache_config.ttl_seconds
            ):
                logger.info(f"[CACHE HIT] Parquet exists: {target_fqn}")
                result = self._duckdb_backend.create_table_from_cache(target_fqn)
            else:
                logger.info(f"[CACHE MISS] Running on Snowflake: {inner_sql[:120]}")
                _, sf_cursor = self.add_query(inner_sql, auto_begin=False)
                result = self._duckdb_backend.cache_query_result(target_fqn, sql_hash, sf_cursor)

        if target_fqn:
            self._duckdb_backend.register_local_table(target_fqn)
        return result

    def _extract_target_fqn(self, create_ast: exp.Create) -> Optional[str]:
        target = create_ast.this
        if isinstance(target, exp.Schema):
            target = target.this
        if isinstance(target, exp.Table):
            return SQLRouter._table_fqn(target)
        return None

    def _all_sources_local(self, ast: exp.Expression) -> bool:
        for table in ast.find_all(exp.Table):
            fqn = SQLRouter._table_fqn(table)
            if not self._duckdb_backend.is_local_table(fqn):
                return False
        return True
