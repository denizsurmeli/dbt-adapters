import json
import re
import time
from pathlib import Path
from typing import Dict, Set

import duckdb
import pyarrow.parquet as pq

from fakesnow.macros import FS_FLATTEN, FS_TO_TIMESTAMP, ARRAY_CONSTRUCT_COMPACT

from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("Snowflake")


class DuckDBCacheBackend:
    def __init__(self, cache_dir: str):
        self._cache_dir = Path(cache_dir)
        self._cache_dir.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect()
        self._local_tables: Set[str] = set()
        self._sql_hashes = self._load_metadata()
        self._register_macros()

    def _register_macros(self):
        for macro_template in [FS_FLATTEN, FS_TO_TIMESTAMP, ARRAY_CONSTRUCT_COMPACT]:
            sql = macro_template.substitute(catalog="")
            sql = re.sub(r"MACRO\s+\.", "MACRO ", sql)
            self._conn.execute(sql)

    def _load_metadata(self) -> Dict[str, str]:
        meta_path = self._cache_dir / "metadata.json"
        if meta_path.exists():
            with open(meta_path) as f:
                return json.load(f)
        return {}

    def _save_metadata(self):
        meta_path = self._cache_dir / "metadata.json"
        with open(meta_path, "w") as f:
            json.dump(self._sql_hashes, f)

    def is_local_table(self, fqn: str) -> bool:
        return fqn in self._local_tables

    def has_cached_result(self, fqn: str, sql_hash: str, ttl_seconds: int) -> bool:
        if self._sql_hashes.get(fqn) != sql_hash:
            return False
        parquet_path = self._parquet_path(fqn)
        if not parquet_path.exists():
            return False
        age = time.time() - parquet_path.stat().st_mtime
        return age < ttl_seconds

    def cache_query_result(self, fqn: str, sql_hash: str, sf_cursor):
        parquet_path = self._parquet_path(fqn)
        parquet_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            arrow_table = sf_cursor.fetch_arrow_all()
        except Exception:
            import pyarrow as pa
            columns = [desc[0] for desc in sf_cursor.description]
            rows = sf_cursor.fetchall()
            if rows:
                arrays = [pa.array([row[i] for row in rows]) for i in range(len(columns))]
                arrow_table = pa.table(dict(zip(columns, arrays)))
            else:
                arrow_table = pa.table({col: pa.array([]) for col in columns})

        pq.write_table(arrow_table, str(parquet_path))
        self._sql_hashes[fqn] = sql_hash
        self._save_metadata()
        logger.info(f"[CACHE] Wrote {fqn} -> {parquet_path} ({arrow_table.num_rows} rows)")
        return self._create_table_from_parquet(fqn)

    def create_table_from_cache(self, fqn: str):
        return self._create_table_from_parquet(fqn)

    def _create_table_from_parquet(self, fqn: str):
        db, schema, table = fqn.split(".")
        duckdb_schema = f"{db}__{schema}"
        self.ensure_schema(fqn)
        return self._conn.execute(
            f'CREATE OR REPLACE TABLE "{duckdb_schema}"."{table}" '
            f"AS SELECT * FROM read_parquet('{self._parquet_path(fqn)}')"
        )

    def ensure_schema(self, fqn: str):
        parts = fqn.upper().split(".")
        if len(parts) >= 2:
            duckdb_schema = f"{parts[0]}__{parts[1]}"
            try:
                self._conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{duckdb_schema}"')
            except duckdb.CatalogException:
                pass

    def register_local_table(self, fqn: str):
        self._local_tables.add(fqn)

    def _parquet_path(self, fqn: str) -> Path:
        parts = fqn.upper().split(".")
        return self._cache_dir / f"{parts[0]}__{parts[1]}" / f"{parts[2]}.parquet"

    def execute(self, sql: str):
        return self._conn.execute(sql)

    @property
    def connection(self):
        return self._conn
