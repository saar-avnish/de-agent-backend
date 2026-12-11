from de_agent.agent import DagSorter


def test_extract_model_refs() -> None:
    deps = ["ref('stg_orders')", 'ref("dim_customers")', "source('raw', 'orders')", "raw.events", "int_sessions"]
    assert DagSorter.extract_model_refs(deps) == {"stg_orders", "dim_customers", "int_sessions"}


def test_extract_model_refs_skips_known_source_tables() -> None:
    assert DagSorter.extract_model_refs(["orders", "stg_x"], known_source_tables={"orders"}) == {"stg_x"}


def test_extract_sources() -> None:
    deps = ["source('raw_crm', 'orders')", "raw_aws_cur.line_items", "ref('stg_x')", "customers"]
    assert DagSorter.extract_sources(deps, known_source_map={"customers": "raw_crm"}) == {
        ("raw_crm", "orders"),
        ("raw_aws_cur", "line_items"),
        ("raw_crm", "customers"),
    }
