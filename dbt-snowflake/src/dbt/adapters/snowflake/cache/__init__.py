from dbt.adapters.base import AdapterPlugin
from dbt.include import snowflake_cached

from dbt.adapters.snowflake.cache.adapter import CachingSnowflakeAdapter
from dbt.adapters.snowflake.cache.credentials import CachingSnowflakeCredentials

Plugin = AdapterPlugin(
    adapter=CachingSnowflakeAdapter,
    credentials=CachingSnowflakeCredentials,
    include_path=snowflake_cached.PACKAGE_PATH,
    dependencies=["snowflake"],
)
