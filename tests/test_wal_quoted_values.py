"""Test quoted values of all types in logical replication rows."""

from types import SimpleNamespace

import pytest

from pgsync.base import Base
from pgsync.sync import Sync


@pytest.mark.parametrize(
    "type_, value, expected",
    [
        ("date", "'2024-02-29'", "2024-02-29"),
        (
            "timestamp without time zone",
            "'2024-02-29 10:00:00'",
            "2024-02-29 10:00:00",
        ),
        ("numeric(10,2)", "'12.50'", "12.50"),
        ("mood", "'happy'", "happy"),
        ("mood", "'it''s fine'", "it's fine"),
        ("cidr", "'192.168.0.0/16'", "192.168.0.0/16"),
        ("text", "'null'", "null"),
        ("integer", "5", 5),
        ("date", "null", None),
    ],
)
def test_parse_quoted_values(type_, value, expected):
    base = object.__new__(Base)
    base.verbose = False
    payload = base.parse_logical_slot(
        f"table public.events: INSERT: id[{type_}]:{value}"
    )
    assert payload.data == {"id": expected}


@pytest.mark.parametrize(
    "type_, value, expected",
    [
        ("date", "'2024-02-29'", "2024-02-29"),
        (
            "timestamp with time zone",
            "'2024-02-29 10:00:00+00'",
            "2024-02-29 10:00:00+00",
        ),
        ("mood", "'happy'", "happy"),
    ],
)
def test_delete_document_with_quoted_key(type_, value, expected):
    deleted = []
    node = SimpleNamespace(
        is_root=True,
        table="events",
        model=SimpleNamespace(primary_keys=["id"]),
    )
    sync = SimpleNamespace(
        verbose=False,
        routing=None,
        index="events",
        tree=SimpleNamespace(root=node),
        search_client=SimpleNamespace(
            prepare_action=lambda doc: doc,
            bulk=lambda index, docs, **kwargs: deleted.extend(docs),
        ),
    )
    sync.get_doc_id = lambda keys, table: Sync.get_doc_id(sync, keys, table)
    sync._queue_root_delete = lambda *args: Sync._queue_root_delete(
        sync, *args
    )

    parser = object.__new__(Base)
    parser.verbose = False
    payload = parser.parse_logical_slot(
        f"table public.events: DELETE: id[{type_}]:{value}"
    )
    Sync._delete_op(sync, node, {}, [payload])

    assert deleted == [
        {"_id": expected, "_index": "events", "_op_type": "delete"}
    ]
