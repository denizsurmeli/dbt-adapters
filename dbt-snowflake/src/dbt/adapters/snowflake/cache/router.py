from enum import Enum
from typing import Optional, Set

import sqlglot
from sqlglot import exp


class Target(Enum):
    DUCKDB = "duckdb"
    SNOWFLAKE = "snowflake"


class SQLRouter:
    def __init__(self, cached_fqns: Optional[Set[str]] = None):
        self._cached_fqns = cached_fqns
        self._cache_all = cached_fqns is None

    def classify(self, sql: str) -> Target:
        try:
            parsed = sqlglot.parse_one(sql, dialect="snowflake")
        except sqlglot.errors.ParseError:
            return Target.SNOWFLAKE

        if isinstance(parsed, (exp.Select, exp.Union, exp.Subquery)):
            return self._check_source_tables(parsed)

        if isinstance(parsed, exp.Create) and parsed.expression:
            return self._check_source_tables(parsed.expression)

        return Target.SNOWFLAKE

    def _check_source_tables(self, ast: exp.Expression) -> Target:
        tables = list(ast.find_all(exp.Table))
        if not tables:
            return Target.DUCKDB
        if self._cache_all:
            return Target.DUCKDB
        for table in tables:
            fqn = self._table_fqn(table)
            if fqn not in self._cached_fqns:
                return Target.SNOWFLAKE
        return Target.DUCKDB

    @staticmethod
    def _table_fqn(table: exp.Table) -> str:
        parts = []
        if table.catalog:
            parts.append(table.catalog)
        if table.db:
            parts.append(table.db)
        parts.append(table.name)
        return ".".join(parts).upper()
