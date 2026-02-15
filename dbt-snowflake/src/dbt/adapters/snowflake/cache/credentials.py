from dataclasses import dataclass, field
from typing import List, Optional

from dbt.adapters.snowflake.connections import SnowflakeCredentials


@dataclass
class CachedTableRef:
    database: str
    schema: str
    table: str

    def fqn(self) -> str:
        return f"{self.database}.{self.schema}.{self.table}".upper()


@dataclass
class CacheConfig:
    enabled: bool = False
    cache_dir: str = "/tmp/dbt_duckdb_cache"
    cached_tables: List[CachedTableRef] = field(default_factory=list)
    ttl_seconds: int = 3600

    def __post_init__(self):
        self.cached_tables = [
            CachedTableRef(**t) if isinstance(t, dict) else t
            for t in self.cached_tables
        ]


@dataclass
class CachingSnowflakeCredentials(SnowflakeCredentials):
    cache: Optional[CacheConfig] = None

    def __post_init__(self):
        super().__post_init__()
        if isinstance(self.cache, dict):
            self.cache = CacheConfig(**self.cache)

    @property
    def type(self):
        return "snowflake_cached"
