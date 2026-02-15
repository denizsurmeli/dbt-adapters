import sqlglot
from sqlglot import exp

from fakesnow.transforms.transforms import (
    array_construct_etc,
    dateadd_date_cast,
    dateadd_string_literal_timestamp_cast,
    datediff_string_literal_timestamp_cast,
    flatten,
    flatten_value_cast_as_varchar,
    float_to_double,
    indices_to_json_extract,
    integer_precision,
    json_extract_cast_as_varchar,
    json_extract_cased_as_varchar,
    json_extract_precedence,
    object_construct,
    regex_replace,
    regex_substr,
    semi_structured_types,
    to_date,
    to_timestamp,
    upper_case_unquoted_identifiers,
    values_columns,
)

TRANSFORMS = [
    upper_case_unquoted_identifiers,
    semi_structured_types,
    float_to_double,
    integer_precision,
    values_columns,
    flatten,
    flatten_value_cast_as_varchar,
    indices_to_json_extract,
    json_extract_cast_as_varchar,
    json_extract_cased_as_varchar,
    json_extract_precedence,
    to_date,
    to_timestamp,
    regex_replace,
    regex_substr,
    dateadd_date_cast,
    dateadd_string_literal_timestamp_cast,
    datediff_string_literal_timestamp_cast,
    object_construct,
    array_construct_etc,
]


def _rewrite_table_refs(expression: exp.Expression) -> exp.Expression:
    if isinstance(expression, exp.Table) and expression.catalog:
        schema_name = f"{expression.catalog}__{expression.db}" if expression.db else expression.catalog
        expression.set("catalog", None)
        expression.set("db", exp.Identifier(this=schema_name, quoted=False))
    return expression


def transform_sql(sql: str) -> str:
    parsed = sqlglot.parse_one(sql, dialect="snowflake")
    for transform in TRANSFORMS:
        parsed = parsed.transform(transform)
    parsed = parsed.transform(_rewrite_table_refs)
    return parsed.sql(dialect="duckdb")
