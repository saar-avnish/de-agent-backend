import pytest

from de_agent.agent.synthesizer.sql_generator import resolve_dialect


@pytest.mark.parametrize(
    ("warehouse", "raw_type", "expected"),
    [
        ("duckdb", "string", "VARCHAR"),
        ("bigquery", "string", "STRING"),
        ("bigquery", "float", "FLOAT64"),
        ("snowflake", "string", "VARCHAR"),
        ("snowflake", "timestamp", "TIMESTAMP_NTZ"),
    ],
)
def test_native_types(warehouse: str, raw_type: str, expected: str) -> None:
    assert resolve_dialect(warehouse).sql_type(raw_type) == expected


def test_bigquery_surrogate_key_is_native() -> None:
    key = resolve_dialect("bigquery").surrogate_key(["order_id", "customer_id"])
    assert "TO_HEX(MD5(" in key
    assert "CONCAT_WS" not in key


def test_duckdb_surrogate_key_uses_md5() -> None:
    assert "md5(" in resolve_dialect("duckdb").surrogate_key(["id"]).lower()


def test_unknown_warehouse_rejected() -> None:
    with pytest.raises(ValueError):
        resolve_dialect("oracle")
