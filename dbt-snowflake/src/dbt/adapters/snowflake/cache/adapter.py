from dbt.adapters.contracts.relation import RelationConfig
from dbt.adapters.base.impl import AdapterTrackingRelationInfo
from dbt.adapters.snowflake.impl import SnowflakeAdapter
from dbt.adapters.snowflake.cache.manager import CachingSnowflakeConnectionManager


class CachingSnowflakeAdapter(SnowflakeAdapter):
    ConnectionManager = CachingSnowflakeConnectionManager

    @classmethod
    def get_adapter_run_info(cls, config: RelationConfig) -> AdapterTrackingRelationInfo:
        from importlib import import_module

        return AdapterTrackingRelationInfo(
            adapter_name="snowflake_cached",
            base_adapter_version=import_module("dbt.adapters.__about__").version,
            adapter_version=import_module("dbt.adapters.snowflake_cached.__version__").version,
            model_adapter_details=cls._get_adapter_specific_run_info(config),
        )
