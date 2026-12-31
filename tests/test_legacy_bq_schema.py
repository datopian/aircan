"""bq_schema_from_table_schema type mapping (issue #160)."""
import logging
import sys
import types

import pytest

# Stub Airflow when it is not installed, so this test only needs google-cloud-bigquery.
try:
    import airflow  # noqa: F401
except ImportError:
    for name, attrs in {
        'airflow': {}, 'airflow.hooks': {}, 'airflow.hooks.base': {'BaseHook': object},
        'airflow.exceptions': {'AirflowFailException': Exception},
        'airflow.models': {'Variable': object}, 'airflow.sdk': {'BaseHook': object},
    }.items():
        sys.modules[name] = types.ModuleType(name)
        sys.modules[name].__dict__.update(attrs)

from aircan.dependencies_legacy.google_cloud.bigquery_handler import bq_schema_from_table_schema


def bq_types(*types):
    schema = [{'name': f'col{i}', 'type': t} for i, t in enumerate(types)]
    return [f.field_type for f in bq_schema_from_table_schema(schema)]


def test_text_maps_to_string():
    assert bq_types('text') == ['STRING']


@pytest.mark.parametrize('frictionless,expected', [
    ('string', 'STRING'), ('number', 'NUMERIC'), ('integer', 'NUMERIC'),
    ('boolean', 'BOOLEAN'), ('date', 'DATE'), ('datetime', 'DATETIME'),
    ('any', 'STRING'),
])
def test_existing_mappings_unchanged(frictionless, expected):
    assert bq_types(frictionless) == [expected]


def test_case_insensitive():
    assert bq_types('Text', 'STRING', 'Integer') == ['STRING', 'STRING', 'NUMERIC']


def test_bigquery_type_names_pass_through():
    assert bq_types('TIMESTAMP', 'float64', 'INT64') == ['TIMESTAMP', 'FLOAT64', 'INT64']


def test_unknown_type_falls_back_to_string_with_warning(caplog):
    with caplog.at_level(logging.WARNING):
        assert bq_types('float8', None) == ['STRING', 'STRING']
    assert "Unknown type 'float8'" in caplog.text


def test_fields_stay_nullable_and_keep_names():
    field = bq_schema_from_table_schema([{'name': 'Q2 Value', 'type': 'text'}])[0]
    assert (field.name, field.mode) == ('Q2 Value', 'NULLABLE')
