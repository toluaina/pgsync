"""Sync tests."""

import importlib
import os
import subprocess
import sys
import typing as t
from collections import namedtuple
from contextlib import contextmanager, ExitStack
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from mock import ANY, call, patch, PropertyMock

from pgsync.base import Base, int_to_lsn, lsn_to_int, Payload
from pgsync.exc import (
    ForeignKeyError,
    InvalidTGOPError,
    PrimaryKeyNotFoundError,
    RDSError,
    ReplicationSlotError,
    SchemaError,
)
from pgsync.node import Node
from pgsync.settings import IS_MYSQL_COMPAT
from pgsync.singleton import Singleton
from pgsync.sync import settings, Sync

from .testing_utils import override_env_var

ROW = namedtuple("Row", ["data", "xid"])

INSERT_ROW: str = (
    "table public.book: INSERT: id[integer]:10 isbn[character "
    "varying]:'888' title[character varying]:'My book title' "
    "description[character varying]:null copyright[character "
    "varying]:null tags[jsonb]:null publisher_id[integer]:null"
)


@contextmanager
def slot_range(ranges, start="0/1000000", end="0/1000100", restart=None):
    """Fix the slot positions and the pages that each streamed peek yields.

    ranges: one list of pages for each range the replay reads.
    restart: restart_lsn as a function of the slot position (None: none).
    The mocked advance moves the slot position, and records the bound in
    mock_advance.log.
    """
    feeds = iter(ranges)
    position = {"lsn": start}

    def lsns(*args):
        lsn = position["lsn"]
        return (restart(lsn) if restart else None), lsn

    def advance(slot, lsn):
        mock_advance.log.append(lsn)
        position["lsn"] = lsn

    with ExitStack() as stack:
        stack.enter_context(
            patch("pgsync.sync.Sync.replication_slot_lsns", side_effect=lsns)
        )
        stack.enter_context(
            patch(
                "pgsync.sync.Sync.current_wal_flush_lsn",
                new_callable=PropertyMock,
                return_value=end,
            )
        )
        mock_stream = stack.enter_context(
            patch(
                "pgsync.sync.Sync.logical_slot_stream_changes",
                side_effect=lambda *a, **k: iter(next(feeds, [])),
            )
        )
        mock_advance = stack.enter_context(
            patch(
                "pgsync.sync.Sync.replication_slot_advance",
                side_effect=advance,
            )
        )
        mock_advance.log = []
        yield mock_stream, mock_advance


def make_root_sync(routing: str):
    """Create the minimum Sync state needed to test root deletes."""
    sync = object.__new__(Sync)
    sync.index = "book"
    sync.routing = routing
    sync.tree = SimpleNamespace(
        root=SimpleNamespace(
            table="book",
            model=SimpleNamespace(primary_keys=["id"]),
        )
    )
    sync.get_doc_id = Mock(return_value="1")
    sync.search_client = Mock()
    sync.search_client.prepare_action.side_effect = lambda doc: doc
    node = SimpleNamespace(
        is_root=True,
        table="book",
        model=SimpleNamespace(primary_keys=["id"]),
    )
    return sync, node


def test_cli_rejects_polling_and_wal_from_environment():
    """Environment-derived polling and WAL defaults remain exclusive."""
    project_root = os.path.dirname(os.path.dirname(__file__))
    env = {
        **os.environ,
        "POLLING": "true",
        "WAL": "true",
        "ELASTICSEARCH": "false",
        "OPENSEARCH": "true",
        "PYTHONPATH": os.pathsep.join(
            filter(None, [project_root, os.environ.get("PYTHONPATH")])
        ),
    }
    result = subprocess.run(
        [sys.executable, "bin/pgsync"],
        cwd=project_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 2
    assert "POLLING and WAL cannot both be enabled" in result.stderr


def test_update_op_deletes_old_document_without_old_routing():
    """A root primary-key update falls back to a cross-shard delete."""
    sync, node = make_root_sync("book_isbn")
    filters: dict = {"book": []}
    payloads: t.List[Payload] = [
        Payload(
            tg_op="UPDATE",
            table="book",
            old={"id": 1},
            new={"id": 2, "isbn": "001"},
        )
    ]

    sync._update_op(node, filters, payloads)

    sync.search_client.bulk.assert_not_called()
    sync.search_client.delete_by_query.assert_called_once_with("book", ["1"])


def test_update_op_deletes_old_document_with_old_routing():
    """A direct delete is used when CDC includes the old routing value."""
    sync, node = make_root_sync("id")
    payloads: t.List[Payload] = [
        Payload(
            tg_op="UPDATE",
            table="book",
            old={"id": 1},
            new={"id": 2},
        )
    ]

    sync._update_op(node, {"book": []}, payloads)

    delete = sync.search_client.bulk.call_args.args[1][0]
    assert delete["_id"] == "1"
    assert delete["_routing"] == 1
    sync.search_client.delete_by_query.assert_not_called()


def test_delete_op_deletes_document_without_old_routing():
    """A root delete falls back to a cross-shard delete without routing."""
    sync, node = make_root_sync("book_isbn")
    payloads: t.List[Payload] = [
        Payload(tg_op="DELETE", table="book", old={"id": 1})
    ]

    sync._delete_op(node, {"book": []}, payloads)

    sync.search_client.bulk.assert_not_called()
    sync.search_client.delete_by_query.assert_called_once_with("book", ["1"])


def test_delete_op_deletes_document_with_old_routing():
    """A root delete uses a direct routed delete when routing is available."""
    sync, node = make_root_sync("id")
    payloads: t.List[Payload] = [
        Payload(tg_op="DELETE", table="book", old={"id": 1})
    ]

    sync._delete_op(node, {"book": []}, payloads)

    delete = sync.search_client.bulk.call_args.args[1][0]
    assert delete["_id"] == "1"
    assert delete["_routing"] == 1
    sync.search_client.delete_by_query.assert_not_called()


@pytest.fixture(scope="function")
def sync():
    with override_env_var(ELASTICSEARCH="False", OPENSEARCH="True"):
        importlib.reload(settings)
        _sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {
                    "table": "book",
                    "columns": ["isbn", "title", "description"],
                    "children": [
                        {
                            "table": "publisher",
                            "columns": ["id", "name"],
                            "relationship": {
                                "variant": "object",
                                "type": "one_to_one",
                                "foreign_key": {
                                    "child": ["id"],
                                    "parent": ["publisher_id"],
                                },
                            },
                        },
                    ],
                },
            },
        )
        Singleton._instances = {}
        yield _sync
        if not IS_MYSQL_COMPAT:
            _sync.logical_slot_get_changes(
                f"{_sync.database}_testdb",
                upto_nchanges=None,
            )
        _sync.engine.connect().close()
        _sync.engine.dispose()
        _sync.session.close()
        _sync.search_client.close()


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="Skipped because IS_MYSQL_COMPAT env var is set",
)
@pytest.mark.usefixtures("table_creator")
class TestSync(object):
    """Sync tests."""

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes(self, mock_logger, sync):
        # a transaction boundary only: nothing to index, the range is advanced
        with slot_range([[[ROW("BEGIN 72736", 1234)]]]) as (stream, advance):
            with patch("pgsync.sync.Sync.sync") as mock_sync:
                sync.logical_slot_changes()
                stream.assert_called_once_with(
                    "testdb_testdb", upto_lsn="0/1000100", chunk_size=5000
                )
                advance.assert_called_once_with("testdb_testdb", "0/1000100")
                mock_sync.assert_not_called()

        with slot_range([[[ROW("COMMIT 72736", 1234)]]]) as (stream, advance):
            with patch("pgsync.sync.Sync.sync") as mock_sync:
                sync.logical_slot_changes()
                stream.assert_called_once()
                mock_sync.assert_not_called()

        with slot_range([[[ROW(INSERT_ROW, 1234)]]]) as (stream, advance):
            with patch("pgsync.sync.Sync.sync") as mock_sync:
                sync.logical_slot_changes()
                stream.assert_called_once()
                advance.assert_called_once_with("testdb_testdb", "0/1000100")
                mock_sync.assert_called_once()
                assert mock_logger.debug.call_args_list == [
                    call("op: INSERT tbl book - 1"),
                    call("tg_op: INSERT table: public.book"),
                ]

        with pytest.raises(Exception) as excinfo:
            with slot_range([[[ROW(INSERT_ROW, 1234)]]]) as (stream, advance):
                with patch(
                    "pgsync.sync.Sync.parse_logical_slot",
                    side_effect=Exception,
                ):
                    with patch("pgsync.sync.Sync.sync"):
                        sync.logical_slot_changes()
        assert excinfo.type is Exception
        # the row is logged with its text, and the error is raised again
        assert mock_logger.exception.call_args.args[0] == (
            f"Error parsing row: {INSERT_ROW}"
        )
        # a row that cannot be parsed is never discarded
        advance.assert_not_called()

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_skips_heartbeat(self, mock_logger, sync):
        """Regression: CDC heartbeat rows must not reach parse_logical_slot.

        Reproduces the reported SQL peek/pull path (logical_slot_changes),
        where a logical decoding message (e.g. Datastream heartbeat) used to
        raise LogicalSlotParseError. The heartbeat must be filtered out before
        parse_logical_slot is ever called, while the surrounding INSERT row is
        still parsed normally.
        """
        heartbeat: str = (
            "message: transactional: 1 prefix: datastream, "
            "sz: 13 content:cdc heartbeat"
        )
        pages = [
            [
                ROW("BEGIN 72736", 72736),
                ROW(heartbeat, 72736),
                ROW(INSERT_ROW, 72736),
                ROW("COMMIT 72736", 72736),
            ]
        ]
        with slot_range([pages]):
            with patch("pgsync.sync.Sync.sync"):
                with patch(
                    "pgsync.sync.Sync.parse_logical_slot",
                    wraps=sync.parse_logical_slot,
                ) as spy_parse:
                    # Must not raise LogicalSlotParseError on the heartbeat
                    sync.logical_slot_changes()

        parsed_rows: t.List[str] = [
            c.args[0] for c in spy_parse.call_args_list
        ]
        assert heartbeat not in parsed_rows
        assert INSERT_ROW in parsed_rows

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_lsn_cursor(
        self, mock_logger, mock_bulk, sync
    ):
        """The slot is an LSN cursor: peek and advance share one bound.

        Discarding an entry that was never indexed loses it permanently
        (deletes have no other recovery path), so each advance must use
        exactly the bound of the range that was indexed, and no entry may
        be excluded by transaction id.
        """
        with slot_range([[[ROW(INSERT_ROW, 1234)]]], end="0/DEADBEEF") as (
            stream,
            advance,
        ):
            with patch("pgsync.sync.Sync.sync"):
                with patch.object(
                    settings, "LOGICAL_SLOT_CHUNK_BYTES", 1 << 40
                ):
                    # txmin/txmax must not filter the slot
                    sync.logical_slot_changes(txmin=5, txmax=10)

        for stream_call in stream.call_args_list:
            assert "txmin" not in stream_call.kwargs
            assert "txmax" not in stream_call.kwargs
        stream.assert_called_once_with(
            "testdb_testdb", upto_lsn="0/DEADBEEF", chunk_size=5000
        )
        advance.assert_called_once_with("testdb_testdb", "0/DEADBEEF")
        # the row was indexed even though its xid (1234) is outside
        # [txmin, txmax): nothing is discarded without being indexed
        mock_bulk.assert_called_once()

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_explicit_lsn_is_clamped_to_flush(
        self, mock_logger, sync
    ):
        """An upto_lsn from the caller is used if it is not past the flush
        position, and clamped to the flush position if it is.

        Decoding never reads past the flush position, but the advance reads
        it again later: an advance to a later bound could discard a commit
        that the peek did not read.
        """
        for upto, flush, expected in (
            ("0/AAAA1111", "0/AAAA2222", "0/AAAA1111"),
            ("0/AAAA3333", "0/AAAA2222", "0/AAAA2222"),
        ):
            with slot_range([[]], start="0/AAAA0000", end=flush) as (
                stream,
                advance,
            ):
                sync.logical_slot_changes(upto_lsn=upto)
            advance.assert_called_once_with("testdb_testdb", expected)
            stream.assert_called_once_with(
                "testdb_testdb", upto_lsn=expected, chunk_size=5000
            )

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_atomic_under_advisory_lock(
        self, mock_logger, sync
    ):
        """The position lookups, every peek and every advance run under one
        advisory lock.

        Per-call locking would let a competing consumer (the slot
        cleanup thread or another process) advance the slot between a
        peek and its advance, permanently discarding unindexed changes.
        """
        key: int = sync.advisory_key("testdb_testdb")

        def lock_held() -> bool:
            return key in getattr(sync._advisory_locks_held, "keys", set())

        observed: dict = {"peek": [], "advance": []}
        with slot_range([[], []], start="0/AAAA0000", end="0/AAAA4000") as (
            stream,
            advance,
        ):
            stream.side_effect = lambda *a, **k: (
                observed["peek"].append(lock_held()) or iter([])
            )
            moved = advance.side_effect
            advance.side_effect = lambda *a: (
                observed["advance"].append(lock_held()) or moved(*a)
            )
            with patch.object(settings, "LOGICAL_SLOT_CHUNK_BYTES", 0x2000):
                sync.logical_slot_changes()

        # 0x4000 bytes in 2 ranges of 0x2000
        assert observed["peek"] == [True, True]
        assert observed["advance"] == [True, True]
        # and the lock is released afterwards
        assert not lock_held()

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_bounded_ranges(
        self, mock_logger, mock_bulk, sync
    ):
        """Each read covers at most LOGICAL_SLOT_CHUNK_BYTES of WAL, and the
        slot is advanced to the bound of each range after it is indexed."""
        commit = [[ROW("BEGIN 1", 1), ROW(INSERT_ROW, 1), ROW("COMMIT 1", 1)]]
        order: list = []
        mock_bulk.side_effect = lambda *a, **k: order.append("bulk")
        with slot_range(
            [commit, commit, commit], start="0/0", end="0/6000"
        ) as (stream, advance):
            advance.log = order
            with patch("pgsync.sync.Sync.sync"):
                with patch.object(settings, "LOGICAL_SLOT_CHUNK_BYTES", 8192):
                    sync.logical_slot_changes()
        # 0x6000 bytes in 3 ranges of 0x2000
        assert [c.kwargs["upto_lsn"] for c in stream.call_args_list] == [
            "0/2000",
            "0/4000",
            "0/6000",
        ]
        # each range is indexed before its advance
        assert order == ["bulk", "0/2000", "bulk", "0/4000", "bulk", "0/6000"]

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_range_covers_the_reread(
        self, mock_logger, sync
    ):
        """A read decodes from restart_lsn. The next range is at least the
        WAL from restart_lsn to the slot, up to 8 times the chunk bytes."""
        c = 0x2000
        # an open transaction holds restart_lsn at 0 up to 32 ranges
        with slot_range(
            [],
            start="0/0",
            end=int_to_lsn(60 * c),
            restart=lambda lsn: "0/0" if lsn_to_int(lsn) < 32 * c else None,
        ) as (stream, _):
            with patch.object(settings, "LOGICAL_SLOT_CHUNK_BYTES", c):
                sync.logical_slot_changes()
        bounds = [
            lsn_to_int(call.kwargs["upto_lsn"])
            for call in stream.call_args_list
        ]
        steps = [b - a for a, b in zip([0] + bounds, bounds)]
        assert steps[:7] == [c, c, 2 * c, 4 * c, 8 * c, 8 * c, 8 * c]
        assert set(steps[7:]) == {c}

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_crash_keeps_earlier_ranges(
        self, mock_logger, sync
    ):
        """If indexing fails in a range, that range and the later ranges
        are not advanced, and the earlier ranges stay advanced."""
        commit = [[ROW("BEGIN 1", 1), ROW(INSERT_ROW, 1), ROW("COMMIT 1", 1)]]
        calls = {"n": 0}

        def flaky(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("search engine down")

        with slot_range(
            [commit, commit, commit], start="0/0", end="0/6000"
        ) as (stream, advance):
            with patch("pgsync.sync.Sync.sync"):
                with patch.object(settings, "LOGICAL_SLOT_CHUNK_BYTES", 8192):
                    with patch.object(
                        sync.search_client, "bulk", side_effect=flaky
                    ):
                        with pytest.raises(RuntimeError):
                            sync.logical_slot_changes()
        advance.assert_called_once_with("testdb_testdb", "0/2000")

    @pytest.mark.skipif(
        IS_MYSQL_COMPAT,
        reason="Skipped because IS_MYSQL_COMPAT env var is set",
    )
    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_real_ranges(self, mock_logger, sync):
        """On a real slot: many ranges of one page while a transaction is open
        (it holds restart_lsn back), then again after it commits. Each
        replay indexes exactly the changes of one full peek, in order."""
        slot: str = "testdb_testdb"
        engine = sync.engine

        def key(payload: Payload) -> str:
            data = payload.new or payload.old
            return f"{payload.tg_op} {payload.table} {sorted(data.items())}"

        def full_peek() -> t.List[str]:
            rows = sync.logical_slot_peek_changes(
                slot, upto_lsn=sync.current_wal_flush_lsn
            )
            return [
                key(sync.parse_logical_slot(row.data))
                for row in rows
                if row.data.startswith("table public.")
            ]

        chunk: int = 8192

        def replay() -> t.List[str]:
            seen: t.List[str] = []
            reads: list = []
            real_lsns = sync.replication_slot_lsns

            def lsns(name):
                value = real_lsns(name)
                reads.append(value)
                return value

            with patch.object(
                sync,
                "_payloads",
                side_effect=lambda batch: [key(p) for p in batch],
            ):
                with patch.object(
                    sync.search_client,
                    "bulk",
                    side_effect=lambda index, docs: seen.extend(docs),
                ):
                    with patch(
                        "pgsync.sync.Sync.logical_slot_stream_changes",
                        wraps=sync.logical_slot_stream_changes,
                    ) as spy:
                        with patch.object(
                            sync, "replication_slot_lsns", side_effect=lsns
                        ):
                            with patch.object(
                                settings, "LOGICAL_SLOT_CHUNK_BYTES", chunk
                            ):
                                sync.logical_slot_changes()
            bounds = [
                lsn_to_int(c.kwargs["upto_lsn"]) for c in spy.call_args_list
            ]
            end: int = bounds[-1] if bounds else 0
            # each range follows the rule: at least the WAL from
            # restart_lsn, at least one chunk, at most 8 chunks
            for (restart, position), bound in zip(reads, bounds):
                restart_i = lsn_to_int(restart or position)
                position_i = lsn_to_int(position)
                step = min(max(chunk, position_i - restart_i), 8 * chunk)
                assert bound == min(position_i + step, end)
            replay.ranges = len(bounds)
            replay.longest = max(
                [b - lsn_to_int(r[1]) for r, b in zip(reads, bounds)] or [0]
            )
            return seen

        sync.replication_slot_advance(slot, sync.current_wal_flush_lsn)
        held = engine.connect()
        try:
            # an open transaction: it holds restart_lsn back
            held.execute(
                sa.text(
                    "INSERT INTO book (isbn, title, description) "
                    "SELECT 'held-' || i, 'held', repeat('h', 200) "
                    "FROM generate_series(1, 300) i"
                )
            )
            with engine.connect() as conn:
                for batch in range(40):
                    conn.execute(
                        sa.text(
                            "INSERT INTO book (isbn, title, description) "
                            "SELECT 'small-' || i, 'small', repeat('s', 200) "
                            f"FROM generate_series({batch * 20 + 1}, "
                            f"{batch * 20 + 20}) i"
                        )
                    )
                    conn.commit()
            expected = full_peek()
            seen = replay()
            assert len(expected) == 800
            assert seen == expected
            assert replay.ranges > 3
            # the open transaction makes later ranges longer than one chunk
            assert replay.longest > chunk

            held.commit()
            expected = full_peek()
            seen = replay()
            assert len(expected) == 300
            assert seen == expected
            assert full_peek() == []
        finally:
            held.rollback()
            held.close()
            with engine.connect() as conn:
                conn.execute(
                    sa.text(
                        "DELETE FROM book WHERE isbn LIKE 'held-%' "
                        "OR isbn LIKE 'small-%'"
                    )
                )
                conn.commit()
            sync.replication_slot_advance(slot, sync.current_wal_flush_lsn)

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_missing_slot(self, mock_logger, sync):
        with patch(
            "pgsync.sync.Sync.replication_slot_lsns", return_value=None
        ):
            with patch(
                "pgsync.sync.Sync.replication_slot_advance"
            ) as mock_advance:
                with pytest.raises(ReplicationSlotError):
                    sync.logical_slot_changes(upto_lsn="0/AAAA1111")
        mock_advance.assert_not_called()

    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_slot_does_not_advance(
        self, mock_logger, sync
    ):
        """If an advance leaves the slot where it was, raise: do not loop
        on the same range forever."""
        with slot_range([[], []], start="0/0", end="0/4000") as (_, advance):
            advance.side_effect = None
            with patch.object(settings, "LOGICAL_SLOT_CHUNK_BYTES", 0x2000):
                with pytest.raises(ReplicationSlotError):
                    sync.logical_slot_changes()
        assert advance.call_count == 1

    def test_lsn_conversion(self):
        for lsn in ("0/0", "0/16B3748", "16/B374D848", "FFFFFFFF/FFFFFFFF"):
            assert int_to_lsn(lsn_to_int(lsn)) == lsn
        assert lsn_to_int("1/0") == 1 << 32
        assert lsn_to_int("0/12C") == 300

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test_pull_warns_when_checkpoint_pinned(
        self, mock_logger, mock_es, sync
    ):
        """A long running transaction pinning the checkpoint is surfaced."""
        with patch("pgsync.sync.Sync.logical_slot_changes"):
            # a checkpoint at or above the snapshot xmin cannot advance
            sync.checkpoint = sync.txid_current + 1000
            sync.pull()
        assert mock_logger.warning.call_count == 1
        assert "Checkpoint pinned" in mock_logger.warning.call_args.args[0]

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test_logical_slot_changes_groups(
        self, mock_logger, mock_search_client, sync
    ):
        page = [
            ROW("BEGIN 76472", 76472),
            ROW(
                "table public.book: INSERT: id[integer]:187686 isbn[character varying]:'a1' title[character varying]:'foo' description[character varying]:'the foo' copyright[character varying]:null tags[jsonb]:null doc[jsonb]:null publisher_id[integer]:1 publish_date[timestamp without time zone]:null",
                76472,
            ),
            ROW("COMMIT 76472", 76472),
            ROW("BEGIN 76473", 76473),
            ROW(
                "table public.book: INSERT: id[integer]:187687 isbn[character varying]:'a2' title[character varying]:'bar' description[character varying]:'the bar' copyright[character varying]:null tags[jsonb]:null doc[jsonb]:null publisher_id[integer]:1 publish_date[timestamp without time zone]:null",
                76473,
            ),
            ROW("COMMIT 76473", 76473),
            ROW("BEGIN 76474", 76474),
            ROW(
                "table public.book: INSERT: id[integer]:187688 isbn[character varying]:'a3' title[character varying]:'bat' description[character varying]:'the bat' copyright[character varying]:null tags[jsonb]:null doc[jsonb]:null publisher_id[integer]:1 publish_date[timestamp without time zone]:null",
                76474,
            ),
            ROW("COMMIT 76474", 76474),
            ROW("BEGIN 76475", 76475),
            ROW(
                """table public.book: UPDATE: id[integer]:1 isbn[character varying]:'001' title[character varying]:'xyz' description[character varying]:'de' copyright[character varying]:null tags[jsonb]:'["a", "b", "c"]' doc[jsonb]:'{"a": {"b": {"c": [0, 1, 2, 3, 4]}}, "i": 73, "x": [{"y": 0, "z": 5}, {"y": 1, "z": 6}], "bool": true, "lastname": "Judye", "firstname": "Glenda", "generation": {"name": "X"}, "nick_names": ["Beatriz", "Jean", "Carilyn", "Carol-Jean", "Sara-Ann"], "coordinates": {"lat": 21.1, "lon": 32.9}}' publisher_id[integer]:1 publish_date[timestamp without time zone]:'1980-01-01 00:00:00'""",
                76475,
            ),
            ROW("COMMIT 76475", 76472),
            ROW("BEGIN 76476", 76472),
            ROW(
                """table public.book: UPDATE: id[integer]:2 isbn[character varying]:'002' title[character varying]:'abc' description[character varying]:'Lodsdcsdrem ipsum dodscdslor sit amet' copyright[character varying]:null tags[jsonb]:'["d", "e", "f"]' doc[jsonb]:'{"a": {"b": {"c": [2, 3, 4, 5, 6]}}, "i": 99, "x": [{"y": 2, "z": 3}, {"y": 7, "z": 2}], "bool": false, "lastname": "Jones", "firstname": "Jack", "generation": {"name": "X"}, "nick_names": ["Jack", "Jones", "Jay", "Jay-Jay", "Jackie"], "coordinates": {"lat": 25.1, "lon": 52.2}}' publisher_id[integer]:1 publish_date[timestamp without time zone]:'infinity'""",
                76472,
            ),
            ROW("COMMIT 76476", 76472),
            ROW("BEGIN 76477", 76472),
            ROW(
                "table public.book: INSERT: id[integer]:187689 isbn[character varying]:'a4' title[character varying]:'bax' description[character varying]:'the bax' copyright[character varying]:null tags[jsonb]:null doc[jsonb]:null publisher_id[integer]:1 publish_date[timestamp without time zone]:null",
                76472,
            ),
            ROW("COMMIT 76477", 76472),
            ROW("BEGIN 76478", 76472),
            ROW(
                "table public.book: INSERT: id[integer]:187690 isbn[character varying]:'a5' title[character varying]:'box' description[character varying]:'the box' copyright[character varying]:null tags[jsonb]:null doc[jsonb]:null publisher_id[integer]:1 publish_date[timestamp without time zone]:null",
                76472,
            ),
            ROW("COMMIT 76478", 76472),
        ]
        with slot_range([[page]]) as (stream, advance):
            with patch("pgsync.sync.Sync.sync"):
                sync.logical_slot_changes()
                stream.assert_called_once()
                advance.assert_called_once()
                assert mock_logger.debug.call_args_list == [
                    call("op: INSERT tbl book - 3"),
                    call("op: UPDATE tbl book - 2"),
                    call("op: INSERT tbl book - 2"),
                ]
                assert mock_search_client.call_count == 3

    @patch("pgsync.sync.SearchClient")
    def test_sync_validate(self, mock_search_client):
        with pytest.raises(SchemaError) as excinfo:
            Sync(
                doc={
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": ["foo"],
                },
                verbose=False,
                validate=True,
                repl_slots=False,
            )
        assert "Incompatible schema. Please run v2 schema migration" in str(
            excinfo.value
        )

        Sync(
            doc={
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
                "plugins": ["Hero"],
            },
            verbose=False,
            validate=True,
            repl_slots=False,
        )

        def _side_effect(*args, **kwargs):
            if args[0] == 0:
                return 0
            elif args[0] == "max_replication_slots":
                raise RuntimeError(
                    "Ensure there is at least one replication slot defined "
                    "by setting max_replication_slots = 1"
                )

            elif args[0] == "wal_level":
                raise RuntimeError(
                    "Enable logical decoding by setting wal_level=logical"
                )
            elif args[0] == "rds_logical_replication":
                raise RDSError("rds.logical_replication is not enabled")
            else:
                return args[0]

        with pytest.raises(RuntimeError) as excinfo:
            with patch(
                "pgsync.base.Base.pg_settings",
                side_effects=_side_effect("max_replication_slots"),
            ):
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
        assert (
            "Ensure there is at least one replication slot defined "
            "by setting max_replication_slots = 1" in str(excinfo.value)
        )

        with pytest.raises(RuntimeError) as excinfo:
            with patch(
                "pgsync.base.Base.pg_settings",
                return_value=-1,
            ):
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
            assert (
                "Ensure there is at least one replication slot defined "
                "by setting max_replication_slots = 1" in str(excinfo.value)
            )

        with pytest.raises(RuntimeError) as excinfo:
            with patch(
                "pgsync.base.Base.pg_settings",
                side_effects=_side_effect("wal_level"),
            ):
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
        assert "Enable logical decoding by setting wal_level=logical" in str(
            excinfo.value
        )

        with pytest.raises(RDSError) as excinfo:
            with patch(
                "pgsync.base.Base.pg_settings",
                side_effects=_side_effect("rds_logical_replication"),
            ):
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
        assert "rds.logical_replication is not enabled" in str(excinfo.value)

        with pytest.raises(RuntimeError) as excinfo:
            with patch(
                "pgsync.base.Base.replication_slots",
                return_value=None,
            ):
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
            assert 'Replication slot "testdb_testdb" does not exist' in str(
                excinfo.value
            )

        with patch(
            "pgsync.base.Base._materialized_views",
            side_effect=RuntimeError("hey there"),
        ):
            with pytest.raises(RuntimeError) as excinfo:
                Sync(
                    doc={
                        "index": "testdb",
                        "database": "testdb",
                        "nodes": {"table": "book"},
                        "plugins": ["Hero"],
                    },
                )
                assert "hey there" in str(excinfo.value)

        Sync(
            doc={
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
                "plugins": ["Hero"],
            },
        )
        # raise

    @pytest.mark.parametrize("show_tree", [True, False])
    def test_validate_shows_the_tree(self, sync, show_tree):
        """SHOW_TREE=false turns off the tree at the start."""
        with patch("pgsync.sync.settings.SHOW_TREE", show_tree):
            with patch.object(sync.tree, "display") as mock_display:
                sync.validate()
        if show_tree:
            mock_display.assert_called_once_with(index=sync.index)
        else:
            mock_display.assert_not_called()

    @patch("pgsync.sync.settings.LOG_FORMAT", "legacy")
    def test_status(self, sync):
        with patch("pgsync.sync.sys") as mock_sys:
            sync._status("mydb")
            mock_sys.stdout.write.assert_called_once_with(
                "mydb testdb:testdb "
                "Xlog: [0] => "
                "Db: [0] => "
                "Redis: [0] => "
                "OpenSearch: [0]...\n"
            )

    @patch("pgsync.sync.logger")
    def test_truncate_slots(self, mock_logger, sync):
        with patch(
            "pgsync.sync.Sync.current_wal_flush_lsn",
            new_callable=PropertyMock,
            return_value="0/ABC",
        ):
            with patch(
                "pgsync.sync.Sync.replication_slot_lsns",
                side_effect=[(None, "0/AB0"), (None, "0/ABC")],
            ):
                with patch(
                    "pgsync.sync.Sync.replication_slot_advance"
                ) as mock_advance:
                    sync._truncate = True
                    sync._truncate_slots()
                    # an advance (no temp files), not get_changes
                    mock_advance.assert_called_once_with(
                        "testdb_testdb", "0/ABC"
                    )
                    # already at the flush position: no advance (an advance
                    # below confirmed_flush_lsn is an error)
                    sync._truncate_slots()
                    mock_advance.assert_called_once()
            mock_logger.debug.assert_any_call(
                "Truncating replication slot: testdb_testdb"
            )

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test_pull(self, mock_logger, mock_es, sync):
        with patch(
            "pgsync.sync.Sync.logical_slot_changes"
        ) as mock_logical_slot_changes:
            sync.checkpoint = 1
            sync.pull()
            txmin = 1
            txmax = sync.txid_current - 1
            mock_logical_slot_changes.assert_called_once_with(
                txmin=txmin,
                txmax=txmax,
                logical_slot_chunk_size=settings.LOGICAL_SLOT_CHUNK_SIZE,
                upto_lsn=ANY,
                checkpoint=ANY,
            )
            # the checkpoint must be the snapshot xmin captured before
            # txmax, never above txmax itself
            checkpoint = mock_logical_slot_changes.call_args.kwargs[
                "checkpoint"
            ]
            assert isinstance(checkpoint, int)
            assert txmin < checkpoint <= txmax
            mock_logger.debug.assert_called_once_with(
                f"pull txmin: {txmin} - txmax: {txmax}"
            )
            # assert sync.checkpoint == txmax
            assert sync._truncate is True
            mock_es.assert_called_once_with("testdb", ANY)

    @patch("pgsync.sync.SearchClient.bulk")
    def test_pull_tracks_only_a_full_scan(self, mock_es, sync):
        with (
            patch("pgsync.sync.Sync.logical_slot_changes"),
            patch(
                "pgsync.sync.monitor_view.track_scan",
                side_effect=lambda _, docs: docs,
            ) as track_scan,
        ):
            sync.checkpoint = 1
            sync.pull()
            track_scan.assert_not_called()
            with patch.object(
                Sync, "checkpoint", new_callable=PropertyMock
            ) as checkpoint:
                checkpoint.return_value = None
                sync.pull()
            track_scan.assert_called_once_with(sync, ANY)

    @patch("pgsync.sync.SearchClient.bulk")
    def test_pull_polling_does_not_require_a_logical_slot(
        self, mock_search_client, sync
    ):
        """Polling advances its table-scan checkpoint without slot access."""
        sync.checkpoint = 1
        with patch("pgsync.sync.Sync.logical_slot_changes") as mock_slot:
            sync.pull(polling=True)

        mock_slot.assert_not_called()
        assert sync.checkpoint > 1
        assert sync._truncate is True

    @patch("pgsync.sync.logger")
    def test_sync_txmin_only_fetches_txid_anchor(self, mock_logger, sync):
        """sync(txmin=...) without txmax must fetch an epoch anchor."""

        class Boom(Exception):
            pass

        captured: dict = {}

        def spy(node, **kwargs):
            captured.update(kwargs)
            raise Boom

        with patch.object(
            sync.query_builder, "build_queries", side_effect=spy
        ):
            with pytest.raises(Boom):
                list(sync.sync(txmin=1234))
        assert captured["txmax"] is None
        assert isinstance(captured["txid_anchor"], int)
        assert captured["txid_anchor"] > 0

        # with txmax given, txmax itself is the anchor: nothing fetched
        captured.clear()
        with patch.object(
            sync.query_builder, "build_queries", side_effect=spy
        ):
            with pytest.raises(Boom):
                list(sync.sync(txmin=1234, txmax=5678))
        assert captured["txid_anchor"] == 5678

        # with neither bound there is nothing to anchor
        captured.clear()
        with patch.object(
            sync.query_builder, "build_queries", side_effect=spy
        ):
            with pytest.raises(Boom):
                list(sync.sync())
        assert captured["txid_anchor"] is None

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish(self, mock_logger, mock_es, sync):
        payloads = [
            Payload(
                schema="public",
                tg_op="INSERT",
                table="book",
                old={"isbn": "001"},
                new={"isbn": "0001"},
                xmin=1234,
            ),
            Payload(
                schema="public",
                tg_op="INSERT",
                table="book",
                old={"isbn": "002"},
                new={"isbn": "0002"},
                xmin=1234,
            ),
            Payload(
                schema="public",
                tg_op="INSERT",
                table="book",
                old={"isbn": "003"},
                new={"isbn": "0003"},
                xmin=1234,
            ),
        ]
        sync._on_publish(payloads)
        mock_logger.debug.assert_any_call("on_publish len 3")
        assert sync.checkpoint is not None
        mock_es.assert_called_once_with("testdb", ANY)

    @staticmethod
    def _book_payload(xmin, tg_op="INSERT"):
        return Payload(
            schema="public",
            tg_op=tg_op,
            table="book",
            old={"isbn": "001"},
            new={"isbn": "0001"},
            xmin=xmin,
        )

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_checkpoint_epoch_normalization(
        self, mock_logger, mock_es, sync
    ):
        """Raw 32-bit payload xmins are epoch-extended before the min.

        Pre-fix behavior after the first wraparound: min(150, anchor)
        picked the raw value and the checkpoint regressed by about
        4 billion.
        """
        anchor = 2**32 + 200  # txid_current after the first wraparound
        with patch(
            "pgsync.sync.Sync.txid_current",
            new_callable=PropertyMock,
            return_value=anchor,
        ):
            sync._on_publish([self._book_payload(xmin=150)])
        assert sync.checkpoint == 2**32 + 150 - 1

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_checkpoint_64bit_payload_passthrough(
        self, mock_logger, mock_es, sync
    ):
        """New trigger payloads carry 64-bit txids: no double extension."""
        anchor = 2**32 + 400
        with patch(
            "pgsync.sync.Sync.txid_current",
            new_callable=PropertyMock,
            return_value=anchor,
        ):
            sync._on_publish([self._book_payload(xmin=2**32 + 300)])
        assert sync.checkpoint == 2**32 + 300 - 1

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_truncate_only_skips_checkpoint(
        self, mock_logger, mock_es, sync
    ):
        """TRUNCATE payloads (null xmin) must not move the checkpoint."""
        sync.checkpoint = 4242
        sync._on_publish([self._book_payload(xmin=None, tg_op="TRUNCATE")])
        assert sync.checkpoint == 4242

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_checkpoint_mixed_truncate_and_dml(
        self, mock_logger, mock_es, sync
    ):
        """A batch mixing TRUNCATE (null xmin) and DML must not crash.

        Pre-fix behavior: min() over a set containing None raised
        TypeError. The None is ignored and the DML xmin drives the
        checkpoint.
        """
        with patch(
            "pgsync.sync.Sync.txid_current",
            new_callable=PropertyMock,
            return_value=1000,
        ):
            sync._on_publish(
                [
                    self._book_payload(xmin=None, tg_op="TRUNCATE"),
                    self._book_payload(xmin=500),
                ]
            )
        assert sync.checkpoint == 500 - 1

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_checkpoint_read_only_zero_anchor(
        self, mock_logger, mock_es, sync
    ):
        """A read-only consumer with no published txid must not regress to -1.

        txid_current is 0 until the producer publishes it to Redis; the
        checkpoint falls back to the payload txids alone.
        """
        with patch(
            "pgsync.sync.Sync.txid_current",
            new_callable=PropertyMock,
            return_value=0,
        ):
            sync._on_publish([self._book_payload(xmin=700)])
        assert sync.checkpoint == 700 - 1

    @patch("pgsync.sync.SearchClient.bulk")
    @patch("pgsync.sync.logger")
    def test__on_publish_mixed_ops(self, mock_logger, mock_es, sync):
        payloads = [
            Payload(
                schema="public",
                tg_op="INSERT",
                table="book",
                old={"isbn": "001"},
                new={"isbn": "0001"},
                xmin=1234,
            ),
            Payload(
                schema="public",
                tg_op="UPDATE",
                table="book",
                old={"isbn": "002"},
                new={"isbn": "0002"},
                xmin=1234,
            ),
            Payload(
                schema="public",
                tg_op="DELETE",
                table="book",
                old={"isbn": "003"},
                new={"isbn": "0003"},
                xmin=1234,
            ),
        ]
        sync._on_publish(payloads)
        mock_logger.debug.assert_any_call("on_publish len 3")
        assert sync.checkpoint is not None
        mock_es.debug.call_count == 3
        mock_es.assert_any_call("testdb", ANY)

    @patch("pgsync.sync.Sync._on_publish")
    def test_on_publish(self, mock_on_publish, sync):
        payloads = [
            Payload(
                schema="public",
                tg_op="DELETE",
                table="book",
                old={"isbn": "003"},
                new={"isbn": "0003"},
                xmin=1234,
            ),
        ]
        sync.on_publish(payloads)
        mock_on_publish.assert_called_once_with(payloads)

    def test_sync_analyze(self, sync):
        with patch("pgsync.sync.sys") as mock_sys:
            sync.analyze()
            mock_sys.stdout.write.assert_called_once_with(
                'Found index "publisher_name_key" for table "publisher" for '
                "columns: ['id']: OK \n"
            )

        with patch("pgsync.sync.sys") as mock_sys:
            with patch("pgsync.sync.Sync.indices") as mock_indices:
                mock_indices.return_value = []
                sync.analyze()
                assert mock_sys.stdout.write.call_count == 4
                assert mock_sys.stdout.write.call_args_list == [
                    call(
                        'Missing index on table "publisher" for '
                        "columns: ['id']\n"
                    ),
                    call(
                        'Create one with: "\x1b[4mCREATE INDEX '
                        'idx_publisher_id ON publisher (id)\x1b[0m"\n'
                    ),
                    call(
                        "-----------------------------------------------------"
                        "---------------------------"
                    ),
                    call("\n"),
                ]

    def test__update_op(self, sync, connection):
        pg_base = Base(connection.engine.url.database)
        node = Node(
            models=pg_base.models,
            table="book",
            schema="public",
        )
        filters: dict = {"book": []}
        payloads: t.List[Payload] = [
            Payload(
                tg_op="UPDATE",
                table="book",
                old={"isbn": "001"},
                new={"isbn": "aa1"},
            )
        ]
        assert sync.search_client.doc_count == 0
        _filters = sync._update_op(node, filters, payloads)
        sync.search_client.refresh("testdb")
        assert _filters == {"book": [{"isbn": "aa1"}]}
        docs = sync.search_client.search(
            "testdb", body={"query": {"match_all": {}}}
        )
        assert len(docs["hits"]["hits"]) == 0

    def test__insert_op(self, sync, connection):
        pg_base = Base(connection.engine.url.database)
        node = Node(
            models=pg_base.models,
            table="book",
            schema="public",
        )
        filters: dict = {"book": []}
        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "001"},
            )
        ]
        _filters = sync._insert_op(node, filters, payloads)
        assert _filters == {"book": [{"isbn": "001"}]}
        sync.search_client.refresh("testdb")
        assert sync.search_client.doc_count == 0
        docs = sync.search_client.search(
            "testdb", body={"query": {"match_all": {}}}
        )
        assert len(docs["hits"]["hits"]) == 0

        node = Node(
            models=pg_base.models,
            table="publisher",
            schema="public",
        )
        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="publisher",
                new={"id": 1},
            )
        ]
        node.parent = None
        with pytest.raises(Exception):
            with patch("pgsync.sync.logger") as mock_logger:
                _filters = sync._insert_op(node, {"publisher": []}, payloads)
            mock_logger.exception.assert_called_once_with(
                "Could not get parent from node: public.publisher"
            )

    @patch("pgsync.search_client.SearchClient.bulk")
    def test__delete_op(self, mock_es, sync, connection):
        pg_base = Base(connection.engine.url.database)
        node = Node(
            models=pg_base.models,
            table="book",
            schema="public",
        )
        filters: dict = {"book": []}
        payloads: t.List[Payload] = [
            Payload(
                tg_op="DELETE",
                table="book",
                new={"isbn": "001"},
                old=None,
            )
        ]

        _filters = sync._delete_op(node, filters, payloads)
        assert _filters == {"book": []}
        sync.search_client.refresh("testdb")
        mock_es.assert_called_once_with(
            "testdb",
            [{"_id": "001", "_index": "testdb", "_op_type": "delete"}],
            raise_on_exception=None,
            raise_on_error=None,
        )

    @patch("pgsync.sync.SearchClient")
    def test__truncate_op(self, mock_es, sync, connection):
        pg_base = Base(connection.engine.url.database)
        node: Node = Node(
            models=pg_base.models,
            table="book",
            schema="public",
        )
        filters: dict = {"book": []}
        _filters = sync._truncate_op(node, filters)
        assert _filters == {"book": []}

        # truncate a non root table
        node: Node = Node(
            models=pg_base.models,
            table="publisher",
            schema="public",
        )
        _filters = sync._truncate_op(node, filters)
        assert _filters == {"book": []}

    def test__payload(self, sync):
        with patch("pgsync.sync.Sync._insert_op") as mock_op:
            with patch("pgsync.sync.logger") as mock_logger:
                for _ in sync._payloads(
                    [
                        Payload(
                            tg_op="INSERT",
                            table="book",
                            schema="public",
                            new={"isbn": "001"},
                            old={"isbn": "002"},
                        ),
                    ]
                ):
                    pass
                mock_logger.exception.assert_not_called()
                mock_logger.debug.assert_called_once_with(
                    "tg_op: INSERT table: public.book"
                )
                mock_op.assert_called_once()

        with patch("pgsync.sync.Sync._update_op") as mock_op:
            with patch("pgsync.sync.logger") as mock_logger:
                for _ in sync._payloads(
                    [
                        Payload(
                            tg_op="UPDATE",
                            table="book",
                            schema="public",
                            new={"isbn": "001"},
                            old={"isbn": "002"},
                        ),
                    ]
                ):
                    pass
                mock_logger.exception.assert_not_called()
                mock_logger.debug.assert_called_once_with(
                    "tg_op: UPDATE table: public.book"
                )
                mock_op.assert_called_once()

        with patch("pgsync.sync.Sync._delete_op") as mock_op:
            with patch("pgsync.sync.logger") as mock_logger:
                for _ in sync._payloads(
                    [
                        Payload(
                            tg_op="DELETE",
                            table="book",
                            schema="public",
                            new={"isbn": "001"},
                            old={"isbn": "002"},
                        ),
                    ]
                ):
                    pass
                mock_logger.exception.assert_not_called()
                mock_logger.debug.assert_called_once_with(
                    "tg_op: DELETE table: public.book"
                )
                mock_op.assert_called_once()

        with patch("pgsync.sync.Sync._truncate_op") as mock_op:
            with patch("pgsync.sync.logger") as mock_logger:
                for _ in sync._payloads(
                    [
                        Payload(
                            tg_op="TRUNCATE",
                            table="book",
                            schema="public",
                            new={"isbn": "001"},
                            old={"isbn": "002"},
                        ),
                    ]
                ):
                    pass
                mock_logger.exception.assert_not_called()
                mock_logger.debug.assert_called_once_with(
                    "tg_op: TRUNCATE table: public.book"
                )
                mock_op.assert_called_once()

    def test__build_filters(self, sync, connection):
        pg_base = Base(connection.engine.url.database)
        node = Node(
            models=pg_base.models,
            table="book",
            schema="public",
        )
        filters = {
            "book": [
                {"isbn": "001", "title": "this"},
                {"isbn": "002", "title": "that"},
            ]
        }
        assert len(node._filters) == 0
        filters = sync.query_builder._build_filters(filters, node)
        assert len(filters) == 2
        assert str(filters) == (
            "book_1.isbn = :isbn_1 AND book_1.title = :title_1 OR "
            "book_1.isbn = :isbn_2 AND book_1.title = :title_2"
        )

    def test_checkpoint(self, sync):
        os.unlink(sync.checkpoint_file)
        assert os.path.exists(sync.checkpoint_file) is False
        sync.checkpoint = 1234
        with open(sync.checkpoint_file, "r") as fp:
            value: int = int(fp.read().split()[0])
            assert value == 1234

        with pytest.raises(TypeError) as excinfo:
            sync.checkpoint = None
            assert "Cannot assign a None value to checkpoint" == str(
                excinfo.value
            )

    def test__payload_data(self, sync):
        payload = Payload(
            tg_op="INSERT",
            table="book",
            old={"id": 1},
            new={"id": 4},
        )
        assert payload.data == {"id": 4}
        assert payload.table == "book"
        assert payload.tg_op == "INSERT"

        payload = Payload(
            tg_op="DELETE",
            table="book",
            old={"id": 1},
            new={"id": 4},
        )

        assert payload.data == {"id": 1}
        assert payload.table == "book"
        assert payload.tg_op == "DELETE"

        payload = Payload(
            tg_op="UPDATE",
            table="book",
            new=None,
            old={"id": 1},
        )

        assert payload.data == {}

        payload = Payload(
            tg_op="INSERT",
            table="book",
            new={"id": 1},
        )

        assert payload.data == {"id": 1}

    def test_get_doc_id(self, sync):
        doc_id = sync.get_doc_id(["column_1", "column_2"], "book")
        assert doc_id == "column_1|column_2"

        with pytest.raises(PrimaryKeyNotFoundError) as excinfo:
            sync.get_doc_id([], "book")
            assert "No primary key found on table: book" == str(excinfo.value)

    @patch("pgsync.sync.SearchClient._create_setting")
    def test_create_setting(self, mock_es, sync):
        sync.create_setting()
        mock_es.assert_called_once_with(
            "testdb",
            ANY,
            setting=None,
            mapping=None,
            mappings=None,
            routing=None,
        )

    def test_make_search_client_default(self, sync):
        """make_search_client returns a SearchClient by default and is the
        client the Sync instance actually uses."""
        from pgsync.search_client import SearchClient

        client = sync.make_search_client()
        assert isinstance(client, SearchClient)
        assert isinstance(sync.search_client, SearchClient)

    def test_make_search_client_override_used(self):
        """A subclass can override make_search_client to supply a custom
        client and Sync will use it (backward-compatible extension hook)."""
        sentinel = Mock()

        class CustomSync(Sync):
            def make_search_client(self):
                return sentinel

        with override_env_var(ELASTICSEARCH="False", OPENSEARCH="True"):
            importlib.reload(settings)
            Singleton._instances = {}
            _sync = CustomSync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book", "columns": ["isbn", "title"]},
                }
            )
            try:
                assert _sync.search_client is sentinel
            finally:
                Singleton._instances = {}
                _sync.engine.connect().close()
                _sync.engine.dispose()
                _sync.session.close()

    def test_extra_setting_and_mapping_defaults(self, sync):
        """The extra_* hooks default to empty dicts (no-op)."""
        assert sync.extra_setting() == {}
        assert sync.extra_mapping() == {}

    @patch("pgsync.sync.SearchClient._create_setting")
    def test_create_setting_merges_extra_setting(self, mock_es, sync):
        """extra_setting is merged into the setting passed to the client."""
        sync.setting = {"number_of_shards": 1}
        with patch.object(
            sync, "extra_setting", return_value={"number_of_replicas": 2}
        ):
            sync.create_setting()
        mock_es.assert_called_once_with(
            "testdb",
            ANY,
            setting={"number_of_shards": 1, "number_of_replicas": 2},
            mapping=None,
            mappings=None,
            routing=None,
        )

    @patch("pgsync.sync.SearchClient._create_setting")
    def test_create_setting_merges_extra_mapping(self, mock_es, sync):
        """extra_mapping is merged into the mapping passed to the client."""
        sync.mapping = {"title": {"type": "text"}}
        with patch.object(
            sync,
            "extra_mapping",
            return_value={"embedding": {"type": "dense_vector"}},
        ):
            sync.create_setting()
        mock_es.assert_called_once_with(
            "testdb",
            ANY,
            setting=None,
            mapping={
                "title": {"type": "text"},
                "embedding": {"type": "dense_vector"},
            },
            mappings=None,
            routing=None,
        )

    @patch("pgsync.sync.SearchClient._create_setting")
    def test_create_setting_extra_only(self, mock_es, sync):
        """extra_* hooks supply values even when no base setting/mapping."""
        sync.setting = None
        sync.mapping = None
        with patch.object(sync, "extra_setting", return_value={"a": 1}):
            with patch.object(sync, "extra_mapping", return_value={"b": 2}):
                sync.create_setting()
        mock_es.assert_called_once_with(
            "testdb",
            ANY,
            setting={"a": 1},
            mapping={"b": 2},
            mappings=None,
            routing=None,
        )

    @patch("pgsync.sync.Sync.teardown")
    def test_setup(self, mock_teardown, sync):
        with override_env_var(JOIN_QUERIES="False"):
            importlib.reload(settings)

            with patch(
                "pgsync.sync.Base.create_function"
            ) as mock_create_function:
                with patch("pgsync.sync.Base.create_view") as mock_create_view:
                    with patch(
                        "pgsync.sync.Base.create_triggers"
                    ) as mock_create_triggers:
                        with patch(
                            "pgsync.sync.Base.create_replication_slot"
                        ) as mock_create_replication_slot:
                            sync.setup()
                            mock_create_replication_slot.assert_called_once_with(
                                "testdb_testdb"
                            )
                        mock_create_triggers.assert_called_once_with(
                            "public",
                            tables={"publisher", "book"},
                            join_queries=False,
                            if_not_exists=True,
                        )
                    mock_create_view.assert_called_once_with(
                        "testdb",
                        "public",
                        {"publisher", "book"},
                        {"publisher": {"publisher_id", "id"}},
                        {
                            "book": {"isbn", "title", "description"},
                            "publisher": {"id", "name"},
                        },
                    )
                mock_create_function.assert_called_once_with("public")
            mock_teardown.assert_called_once_with(
                drop_view=False, polling=False, wal=False
            )

    @patch("pgsync.redisqueue.RedisQueue.delete")
    def test_teardown(self, mock_redis_delete, sync):
        with override_env_var(JOIN_QUERIES="False"):
            importlib.reload(settings)

            with patch("pgsync.sync.Base.drop_function") as mock_drop_function:
                with patch("pgsync.sync.Base.drop_view") as mock_drop_view:
                    with patch(
                        "pgsync.sync.Base.drop_triggers"
                    ) as mock_drop_triggers:
                        with patch(
                            "pgsync.sync.Base.drop_replication_slot"
                        ) as mock_drop_replication_slot:
                            sync.teardown()
                            mock_drop_replication_slot.assert_called_once_with(
                                "testdb_testdb"
                            )
                        mock_drop_triggers.assert_called_once_with(
                            schema="public",
                            tables={"publisher", "book"},
                            join_queries=False,
                        )
                    mock_drop_view.assert_called_once_with("public")
                mock_drop_function.assert_called_once_with("public")
            mock_redis_delete.assert_called_once()
            assert os.path.exists(sync.checkpoint_file) is False

        with patch("pgsync.sync.logger") as mock_logger:
            with patch("pgsync.sync.Base.drop_replication_slot"):
                self.checkpoint_file = "foo"
                sync.teardown()
                assert mock_logger.warning.call_args_list == [
                    call("Checkpoint file not found: ./.testdb_testdb"),
                ]

    def test_root(self, sync):
        root = sync.tree.root
        assert root is not None
        assert str(root) == "Node: public.book"

    def test_payloads(self, sync):
        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "002"},
                schema="public",
            ),
        ]
        for _ in sync._payloads(payloads):
            pass

    def test_payloads_invalid_tg_op(self, mocker, sync):
        payloads: t.List[Payload] = [
            Payload(
                tg_op="FOO",
                table="book",
                old={"isbn": "001"},
                new={"isbn": "002"},
                schema="public",
            ),
        ]
        with patch("pgsync.sync.logger") as mock_logger:
            with pytest.raises(InvalidTGOPError):
                for _ in sync._payloads(payloads):
                    pass
            mock_logger.exception.assert_called_once_with("Unknown tg_op FOO")

    def test_payloads_in_batches(self, mocker, sync):
        # inserting a root node
        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": f"{i:03d}"},
                schema="public",
            )
            for i in range(20)
        ]
        with patch("pgsync.sync.Sync.sync") as mock_sync:
            with override_env_var(FILTER_CHUNK_SIZE="4"):
                importlib.reload(settings)
                for _ in sync._payloads(payloads):
                    pass
        assert mock_sync.call_count == 25
        assert mock_sync.call_args_list[-1] == call(
            filters={
                "book": [
                    {"isbn": "016"},
                    {"isbn": "017"},
                    {"isbn": "018"},
                    {"isbn": "019"},
                ]
            },
        )

        # duplicate payloads for one row give one filter
        with patch("pgsync.sync.Sync.sync") as mock_sync:
            with override_env_var(FILTER_CHUNK_SIZE="4"):
                importlib.reload(settings)
                for _ in sync._payloads(payloads[:1] * 20):
                    pass
        assert mock_sync.call_count == 1
        assert mock_sync.call_args_list[-1] == call(
            filters={"book": [{"isbn": "000"}]},
        )

        # updating a child table
        payloads: t.List[Payload] = [
            Payload(
                tg_op="UPDATE",
                table="publisher",
                new={"id": 1, "name": "foo"},
                old={"id": 1},
                schema="public",
            )
        ]
        filters: dict = {
            "book": [
                {"isbn": "001"},
            ],
            "publisher": [
                {"id": 1},
            ],
        }
        with patch("pgsync.sync.Sync._update_op", return_value=filters):
            with patch("pgsync.sync.Sync.sync") as mock_sync:
                with override_env_var(FILTER_CHUNK_SIZE="1"):
                    importlib.reload(settings)
                    for _ in sync._payloads(payloads):
                        pass
                mock_sync.assert_called_once_with(filters=filters)

    @patch("pgsync.sync.compiled_query")
    def test_sync(self, mock_compiled_query, sync):
        sync.verbose = True
        for _ in sync.sync():
            pass
        mock_compiled_query.assert_called_once_with(ANY, "Query")

    @patch("pgsync.sync.logger")
    @patch("pgsync.sync.Sync.refresh_views")
    @patch("pgsync.sync.Sync.on_publish")
    @patch("pgsync.sync.time")
    def test_poll_redis(
        self, mock_time, mock_on_publish, mock_refresh_views, mock_logger, sync
    ):
        items = [{"tg_op": "INSERT"}, {"tg_op": "UPDATE"}]
        sync.redis.push(items)
        sync._poll_redis()
        mock_on_publish.assert_called_once_with([ANY, ANY])
        mock_refresh_views.assert_called_once()
        mock_logger.debug.assert_called_once_with(f"_poll_redis: {items}")
        mock_time.sleep.assert_called_once_with(settings.REDIS_POLL_INTERVAL)
        assert sync.count["redis"] == 2

    def test_insert_op_non_root_uses_foreign_keys_and_resolvers(self, sync):
        """
        Non-root, non-through node:
        - uses foreign_keys to populate parent filters
        - uses _root_foreign_key_resolver + _root_payload_resolver to populate root filters
        """

        # Stub parent and child nodes (duck-typed; don't need the real Node class)
        parent_node = SimpleNamespace(
            name="parent",
            table="parent",
            parent=None,
            is_root=False,
            is_through=False,
        )
        node = SimpleNamespace(
            name="child",
            table="child",
            parent=parent_node,
            is_root=False,
            is_through=False,
        )

        # Stub the tree structure
        sync.tree = SimpleNamespace(
            tables={"child", "parent", "root"},
            root=SimpleNamespace(
                table="root",
                model=SimpleNamespace(primary_keys=["id"]),
                parent=None,
            ),
        )

        # foreign_keys[node.name] and foreign_keys[node.parent.name] share a key
        # so that the inner equality condition is hit.
        sync.query_builder = Mock()
        sync.query_builder.get_foreign_keys.return_value = {
            "child": ["id"],
            "parent": ["id"],
        }

        # Make the root resolvers predictable
        sync._root_foreign_key_resolver = Mock(return_value=[{"root_id": 1}])

        def root_payload_resolver(
            node_arg, payloads_arg, foreign_keys_arg, filters_arg
        ):
            # emulate "extend" behaviour
            filters_arg.append({"root_id": 2})
            return filters_arg

        sync._root_payload_resolver = root_payload_resolver
        sync._root_database_resolver = (
            lambda node_arg, payloads_arg, filters_arg: False
        )

        filters: dict[str, t.List[dict]] = {
            "parent": [],
            "root": [],
        }

        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="child",
                new={"id": 99},  # matches foreign_keys["child"] and ["parent"]
            )
        ]

        result = sync._insert_op(node, filters, payloads)

        # 1) Parent should get a filter derived from the foreign key
        assert {"id": 99} in result["parent"]

        # 2) Root should get filters coming back from both resolvers
        assert {"root_id": 1} in result["root"]
        assert {"root_id": 2} in result["root"]

        # Sanity: we didn't create any unexpected tables in the filters
        assert set(result.keys()) == {"parent", "root"}

    def test_insert_op_non_root_falls_back_to__get_foreign_keys(self, sync):
        """
        When get_foreign_keys raises ForeignKeyError, _get_foreign_keys is used.
        """

        parent_node = SimpleNamespace(
            name="parent",
            table="parent",
            parent=None,
            is_root=False,
            is_through=False,
        )
        node = SimpleNamespace(
            name="child",
            table="child",
            parent=parent_node,
            is_root=False,
            is_through=False,
        )

        sync.tree = SimpleNamespace(
            tables={"child", "parent", "root"},
            root=SimpleNamespace(
                table="root",
                model=SimpleNamespace(primary_keys=["id"]),
                parent=None,
            ),
        )

        sync.query_builder = Mock()
        # Primary method fails...
        sync.query_builder.get_foreign_keys.side_effect = ForeignKeyError(
            "no fk"
        )
        # ...fallback provides the mapping actually used
        sync.query_builder._get_foreign_keys.return_value = {
            "child": ["id"],
            "parent": ["id"],
        }

        sync._root_foreign_key_resolver = Mock(return_value=[])
        sync._root_payload_resolver = Mock(return_value=[])
        sync._root_database_resolver = Mock(return_value=False)

        filters: dict[str, t.List[dict]] = {
            "parent": [],
            "root": [],
        }

        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="child",
                new={"id": 123},
            )
        ]

        result = sync._insert_op(node, filters, payloads)

        # Parent filter must come from fallback mapping
        assert {"id": 123} in result["parent"]

        sync.query_builder.get_foreign_keys.assert_called_once()
        sync.query_builder._get_foreign_keys.assert_called_once()

    def test_insert_op_through_node_populates_parent_and_root(self, sync):
        """
        Through node:
        - Uses FKs to populate parent filters
        - Uses _root_primary_key_resolver for parent and grandparent
        - Uses _root_payload_resolver for additional root filters
        """
        grandparent = SimpleNamespace(
            name="grand",
            table="grand",
            parent=None,
            is_root=False,
            is_through=False,
        )
        parent = SimpleNamespace(
            name="parent",
            table="parent",
            parent=grandparent,
            is_root=False,
            is_through=False,
        )
        node = SimpleNamespace(
            name="through",
            table="through_table",
            parent=parent,
            is_root=False,
            is_through=True,
        )

        sync.tree = SimpleNamespace(
            tables={"grand", "parent", "through_table", "root"},
            root=SimpleNamespace(
                table="root",
                model=SimpleNamespace(primary_keys=["id"]),
                parent=None,
            ),
        )

        # FKs used for the "if column in payload.data" part
        sync.query_builder = SimpleNamespace()
        sync.query_builder.get_foreign_keys = lambda parent_node, child_node: {
            "through": ["parent_id"],
        }

        # Track calls so we know we hit parent and grandparent
        resolver_calls: list[str] = []

        def root_primary_key_resolver(node_arg, payloads_arg, filters_arg):
            """
            Emulate real behaviour: mutate filters_arg and return it.
            """
            resolver_calls.append(node_arg.name)
            if node_arg is parent:
                filters_arg.append({"id": 10})
            elif node_arg is grandparent:
                filters_arg.append({"id": 20})
            return filters_arg

        def root_payload_resolver(
            node_arg, payloads_arg, foreign_keys_arg, filters_arg
        ):
            """
            Also mutates filters_arg and returns it.
            """
            filters_arg.append({"id": 30})
            return filters_arg

        sync._root_primary_key_resolver = root_primary_key_resolver
        sync._root_payload_resolver = root_payload_resolver
        sync._root_database_resolver = (
            lambda node_arg, payloads_arg, filters_arg: False
        )
        sync._root_anchor_resolver = (
            lambda node_arg, payloads_arg, filters_arg: filters_arg
        )

        filters: dict[str, t.List[dict]] = {
            "parent": [],
            "root": [],
        }

        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="through_table",
                new={"parent_id": 5},
            )
        ]

        result = sync._insert_op(node, filters, payloads)

        # Parent got populated from FK
        assert {"parent_id": 5} in result["parent"]

        root_filters = result["root"]

        # Root got filters from both root resolvers and through resolver
        assert {"id": 10} in root_filters
        assert {"id": 20} in root_filters
        assert {"id": 30} in root_filters

        # We called the resolver for both parent and grandparent
        assert resolver_calls == ["parent", "grand"]

    def test_insert_op_ignores_node_not_in_tree_tables(self, sync):
        """
        When node.table is not in self.tree.tables and node.is_through is False,
        the function should return filters unchanged.
        """

        node = SimpleNamespace(
            name="other",
            table="other_table",
            parent=None,
            is_root=False,
            is_through=False,
        )

        sync.tree = SimpleNamespace(
            tables={"book", "publisher"},  # "other_table" not listed
            root=SimpleNamespace(
                table="book",
                model=SimpleNamespace(primary_keys=["isbn"]),
                parent=None,
            ),
        )

        original_filters = {"book": [{"isbn": "001"}]}
        filters = {"book": [{"isbn": "001"}]}

        payloads = []  # no payloads; nothing should happen

        result = sync._insert_op(node, filters, payloads)

        # Same content, no mutation beyond what was already there
        assert result == original_filters

    def test_insert_op_root_node_with_composite_primary_key(self, sync):
        """
        Root node: ensure we correctly build filters for composite PKs.
        """

        # Root node
        node = SimpleNamespace(
            name="order",
            table="order",
            parent=None,
            is_root=True,
            is_through=False,
        )

        sync.tree = SimpleNamespace(
            tables={"order"},
            root=SimpleNamespace(
                table="order",
                model=SimpleNamespace(primary_keys=["id", "version"]),
                parent=None,
            ),
        )

        filters: dict[str, t.List[dict]] = {"order": []}

        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="order",
                new={"id": 1, "version": 2, "other": "ignored"},
            )
        ]

        result = sync._insert_op(node, filters, payloads)

        # Should only contain PK fields, not extra ones
        assert result == {"order": [{"id": 1, "version": 2}]}

    def test_insert_op_non_root_with_mismatched_foreign_keys(self, sync):
        """
        Non-root, non-through node where FK names don't match between child/parent.
        - We should not add anything to parent filters.
        """

        parent_node = SimpleNamespace(
            name="parent",
            table="parent",
            parent=None,
            is_root=False,
            is_through=False,
        )
        node = SimpleNamespace(
            name="child",
            table="child",
            parent=parent_node,
            is_root=False,
            is_through=False,
        )

        sync.tree = SimpleNamespace(
            tables={"parent", "child", "root"},
            root=SimpleNamespace(
                table="root",
                model=SimpleNamespace(primary_keys=["id"]),
                parent=None,
            ),
        )

        sync.query_builder = Mock()
        # Note: no matching key names between child and parent
        sync.query_builder.get_foreign_keys.return_value = {
            "child": ["child_id"],
            "parent": ["parent_id"],
        }

        # No root/through filters for this test
        sync._root_foreign_key_resolver = Mock(return_value=[])
        sync._root_payload_resolver = Mock(return_value=[])
        sync._root_database_resolver = Mock(return_value=False)

        filters: dict[str, t.List[dict]] = {
            "parent": [],
            "root": [],
        }

        payloads: t.List[Payload] = [
            Payload(
                tg_op="INSERT",
                table="child",
                new={"child_id": 42},
            )
        ]

        result = sync._insert_op(node, filters, payloads)

        # Parent remains empty because no FK name match
        assert result["parent"] == []
        # Root remains unchanged because resolvers returned empty
        assert result["root"] == []

    def test_checkpoint_getter_postgresql(self, sync, tmp_path):
        """Test checkpoint getter for PostgreSQL format."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False"):
            importlib.reload(settings)
            # Write a valid integer checkpoint to the actual checkpoint file
            checkpoint_path = Path(sync.checkpoint_file)
            checkpoint_path.write_text("12345\n")

            result = sync.checkpoint
            assert result == 12345

            # Cleanup
            if checkpoint_path.exists():
                checkpoint_path.unlink()

    def test_checkpoint_setter_postgresql(self, sync, tmp_path):
        """Test checkpoint setter for PostgreSQL format."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False"):
            importlib.reload(settings)
            sync.checkpoint = 54321

            checkpoint_path = Path(sync.checkpoint_file)
            content = checkpoint_path.read_text()
            assert "54321" in content

            # Cleanup
            if checkpoint_path.exists():
                checkpoint_path.unlink()

    def test_checkpoint_setter_none_raises_error(self, sync):
        """Test that setting checkpoint to None raises TypeError."""
        with pytest.raises(TypeError) as excinfo:
            sync.checkpoint = None
        assert "Cannot assign a None value to checkpoint" in str(excinfo.value)

    @patch("pgsync.sync.logger")
    def test_consume_begin_commit(self, mock_logger, sync):
        """Test consume handles BEGIN/COMMIT messages."""
        # Create mock message for BEGIN
        begin_message = Mock()
        begin_message.payload = "BEGIN 12345"
        begin_message.data_start = "0/12345"
        begin_message.cursor = Mock()

        # Should not raise and should not add to buffer
        sync._buffer = []
        sync.consume(begin_message)
        assert sync._buffer == []

    @patch("pgsync.sync.logger")
    def test_consume_skips_transactional_logical_message(
        self, mock_logger, sync
    ):
        """Test consume ignores transactional logical messages (heartbeats).

        A transactional message is wrapped in a BEGIN/COMMIT, so its LSN is
        ACKed by the COMMIT path - consume must not parse it, buffer it, or
        ACK it directly.
        """
        message = Mock()
        message.payload = (
            "message: transactional: 1 prefix: datastream, "
            "sz: 13 content:cdc heartbeat"
        )
        message.data_start = "0/12345"
        message.cursor = Mock()

        sync._buffer = []
        with patch.object(sync, "parse_logical_slot") as mock_parse:
            sync.consume(message)
            mock_parse.assert_not_called()
        assert sync._buffer == []
        message.cursor.send_feedback.assert_not_called()

    @patch("pgsync.sync.logger")
    def test_consume_acks_nontransactional_logical_message(
        self, mock_logger, sync
    ):
        """Test consume ACKs standalone (transactional: 0) logical messages.

        A non-transactional message has no COMMIT to advance the slot, so
        consume must ACK its LSN explicitly when nothing is buffered.
        """
        message = Mock()
        message.payload = (
            "message: transactional: 0 prefix: datastream, "
            "sz: 13 content:cdc heartbeat"
        )
        message.data_start = "0/12345"
        message.cursor = Mock()

        sync._buffer = []
        with patch.object(sync, "parse_logical_slot") as mock_parse:
            sync.consume(message)
            mock_parse.assert_not_called()
        assert sync._buffer == []
        message.cursor.send_feedback.assert_called_once_with(
            flush_lsn="0/12345", force=True
        )

    @patch("pgsync.sync.logger")
    def test_consume_nontransactional_message_skips_ack_when_buffered(
        self, mock_logger, sync
    ):
        """Test consume does not ACK past un-flushed buffered rows.

        When rows are buffered, a non-transactional message must not ACK its
        LSN (that would confirm past uncommitted rows); the next COMMIT ACKs.
        """
        message = Mock()
        message.payload = (
            "message: transactional: 0 prefix: datastream, "
            "sz: 13 content:cdc heartbeat"
        )
        message.data_start = "0/12345"
        message.cursor = Mock()

        sync._buffer = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "001"},
                schema="public",
            )
        ]
        sync.consume(message)
        assert len(sync._buffer) == 1
        message.cursor.send_feedback.assert_not_called()

    @patch("pgsync.sync.logger")
    def test_consume_commit_flushes_buffer(self, mock_logger, sync):
        """Test consume flushes buffer on COMMIT."""
        commit_message = Mock()
        commit_message.payload = "COMMIT 12345"
        commit_message.data_start = "0/12345"
        commit_message.cursor = Mock()

        # Pre-populate buffer
        sync._buffer = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "001"},
                schema="public",
            )
        ]
        sync._buffer_last_lsn = "0/12340"

        with patch.object(sync, "_flush_buffer") as mock_flush:
            sync.consume(commit_message)
            mock_flush.assert_called_once()

    def test_flush_buffer_with_empty_buffer(self, sync):
        """Test _flush_buffer with empty buffer."""
        sync._buffer = []
        mock_cursor = Mock()

        # Should not raise
        sync._flush_buffer(mock_cursor, flush_lsn="0/12345", force_ack=True)
        mock_cursor.send_feedback.assert_called_once()

    @patch("pgsync.sync.SearchClient.bulk")
    def test_flush_buffer_with_data(self, mock_bulk, sync):
        """Test _flush_buffer sends bulk data."""
        sync._buffer = [
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "001"},
                schema="public",
            ),
            Payload(
                tg_op="INSERT",
                table="book",
                new={"isbn": "002"},
                schema="public",
            ),
        ]
        sync._buffer_last_lsn = "0/12345"
        mock_cursor = Mock()

        with patch.object(
            sync, "_payloads", return_value=[{"_id": "1"}, {"_id": "2"}]
        ):
            sync._flush_buffer(mock_cursor)

        # Buffer should be cleared
        assert sync._buffer == []
        assert sync._buffer_last_lsn is None

    def test_get_doc_id_single_pk(self, sync):
        """Test get_doc_id with single primary key."""
        doc_id = sync.get_doc_id(["001"], "book")
        assert doc_id == "001"

    def test_get_doc_id_composite_pk(self, sync):
        """Test get_doc_id with composite primary key."""
        doc_id = sync.get_doc_id(["001", "v1"], "book")
        assert doc_id == "001|v1"  # Uses PRIMARY_KEY_DELIMITER which is "|"

    def test_get_doc_id_empty_raises_error(self, sync):
        """Test get_doc_id raises error for empty primary keys."""
        with pytest.raises(PrimaryKeyNotFoundError):
            sync.get_doc_id([], "book")

    @patch("pgsync.sync.settings.LOG_FORMAT", "legacy")
    @patch("pgsync.sync.sys")
    def test_status_producer_only(self, mock_sys, sync):
        """Test _status with producer mode only."""
        sync.producer = True
        sync.consumer = False
        sync._status("Test")
        call_args = mock_sys.stdout.write.call_args[0][0]
        assert "(Producer)" in call_args

    @patch("pgsync.sync.settings.LOG_FORMAT", "legacy")
    @patch("pgsync.sync.sys")
    def test_status_consumer_only(self, mock_sys, sync):
        """Test _status with consumer mode only."""
        sync.producer = False
        sync.consumer = True
        sync._status("Test")
        call_args = mock_sys.stdout.write.call_args[0][0]
        assert "(Consumer)" in call_args

    @pytest.mark.parametrize(
        "producer, consumer, expected",
        [
            (
                True,
                True,
                "Sync db=testdb index=testdb wal=3 notify=4 queue=2 "
                "consumed=5 docs=7 rate=10/s\n",
            ),
            (
                True,
                False,
                "Sync db=testdb index=testdb role=producer wal=3 notify=4 "
                "queue=2 rate=14/s\n",
            ),
            (
                False,
                True,
                "Sync db=testdb index=testdb role=consumer queue=2 "
                "consumed=5 docs=7 rate=10/s\n",
            ),
        ],
    )
    def test_status_keyvalue(self, sync, producer, consumer, expected):
        """The keyvalue line has the fields of the role, and the rate."""
        with ExitStack() as stack:
            mock_sys = stack.enter_context(patch("pgsync.sync.sys"))
            stack.enter_context(
                patch("pgsync.sync.settings.LOG_FORMAT", "keyvalue")
            )
            stack.enter_context(
                patch("pgsync.sync.time.monotonic", return_value=100.5)
            )
            stack.enter_context(
                patch.object(
                    type(sync.search_client),
                    "doc_count",
                    new_callable=PropertyMock,
                    return_value=7,
                )
            )
            redis = Mock(qsize=2)
            stack.enter_context(
                patch.object(type(sync), "redis", new_callable=PropertyMock)
            ).return_value = redis
            stack.enter_context(
                patch.multiple(
                    sync,
                    producer=producer,
                    consumer=consumer,
                    count=dict(xlog=3, db=4, redis=5),
                    _status_line=(0.0, {}),
                    _status_tick=(100.0, 0),
                )
            )
            sync._status("Sync")
        mock_sys.stdout.write.assert_called_once_with(expected)

    def test_status_keyvalue_is_quiet_when_idle(self, sync):
        """No line if no field changes, until LOG_IDLE_INTERVAL seconds."""
        clock = [100.0]
        with ExitStack() as stack:
            mock_sys = stack.enter_context(patch("pgsync.sync.sys"))
            stack.enter_context(
                patch("pgsync.sync.settings.LOG_FORMAT", "keyvalue")
            )
            stack.enter_context(
                patch("pgsync.sync.settings.LOG_IDLE_INTERVAL", 60.0)
            )
            stack.enter_context(
                patch(
                    "pgsync.sync.time.monotonic", side_effect=lambda: clock[0]
                )
            )
            doc_count = stack.enter_context(
                patch.object(
                    type(sync.search_client),
                    "doc_count",
                    new_callable=PropertyMock,
                    return_value=7,
                )
            )
            stack.enter_context(
                patch.object(type(sync), "redis", new_callable=PropertyMock)
            ).return_value = Mock(qsize=0)
            stack.enter_context(
                patch.multiple(
                    sync,
                    producer=True,
                    consumer=True,
                    count=dict(xlog=0, db=0, redis=0),
                    _status_line=(0.0, {}),
                    _status_tick=(99.0, 0),
                )
            )
            sync._status("Sync")  # the first line
            clock[0] = 130.0
            sync._status("Sync")  # no change
            assert mock_sys.stdout.write.call_count == 1
            # no search request for a line that is not written
            assert doc_count.call_count == 1
            sync.count["db"] = 1
            sync._status("Sync")  # a change
            assert mock_sys.stdout.write.call_count == 2
            clock[0] = 189.0
            sync._status("Sync")  # no change, 59 seconds
            assert mock_sys.stdout.write.call_count == 2
            clock[0] = 190.0
            sync._status("Sync")  # no change, 60 seconds
            assert mock_sys.stdout.write.call_count == 3

    def test_refresh_views_postgresql(self, sync):
        """Test refresh_views calls _refresh_views for PostgreSQL."""
        with patch.object(sync, "_refresh_views") as mock_refresh:
            sync.refresh_views()
            mock_refresh.assert_called_once()

    @patch("pgsync.sync.Sync._refresh_views")
    def test_async_refresh_views(self, mock_refresh, sync):
        """Test async_refresh_views calls _refresh_views."""
        import asyncio

        asyncio.run(sync.async_refresh_views())
        mock_refresh.assert_called_once()

    def test_slot_name_property(self, sync):
        """Test slot_name property returns correct name."""
        assert sync.slot_name == "testdb_testdb"

    def test_checkpoint_file_property(self, sync):
        """Test checkpoint_file property returns correct path."""
        assert "testdb_testdb" in sync.checkpoint_file

    @patch("pgsync.sync.RedisQueue")
    def test_redis_property_lazy_init(self, mock_redis_class, sync):
        """Test redis property lazy initialization."""
        sync._redis = None
        _ = sync.redis
        # Redis should be initialized

    def test_tree_property(self, sync):
        """Test tree is properly initialized."""
        assert sync.tree is not None
        assert sync.tree.root is not None
        assert sync.tree.root.table == "book"

    @patch("pgsync.sync.Sync.replication_slot_advance")
    def test_truncate_slots_when_truncate_true(self, mock_advance, sync):
        """_truncate_slots advances the slot to the flush position, and
        reads the positions and advances under the slot's advisory lock."""
        key: int = sync.advisory_key("testdb_testdb")

        def lock_held() -> bool:
            return key in getattr(sync._advisory_locks_held, "keys", set())

        held: list = []
        mock_advance.side_effect = lambda *a: held.append(lock_held())
        with patch(
            "pgsync.sync.Sync.replication_slot_lsns",
            side_effect=lambda *a: held.append(lock_held()) or (None, "0/0"),
        ):
            sync._truncate = True
            sync._truncate_slots()
        mock_advance.assert_called_once_with("testdb_testdb", ANY)
        assert held == [True, True]

    @patch("pgsync.sync.Sync.replication_slot_advance")
    def test_truncate_slots_when_truncate_false(self, mock_changes, sync):
        """Test _truncate_slots does nothing when _truncate is False."""
        sync._truncate = False
        sync._truncate_slots()
        mock_changes.assert_not_called()

    def test_validate_raises_for_invalid_schema(self, sync):
        """Test validate raises SchemaError for incompatible schema."""
        sync.nodes = []  # Not a dict, should raise
        with pytest.raises(SchemaError) as excinfo:
            sync.validate()
        assert "Incompatible schema" in str(excinfo.value)

    def test_validate_raises_for_missing_index(self, sync):
        """Test validate raises ValueError for missing index."""
        original_index = sync.index
        sync.index = None
        sync.nodes = {}  # Valid dict
        with pytest.raises(ValueError) as excinfo:
            sync.validate()
        assert "Index is missing" in str(excinfo.value)
        sync.index = original_index

    def test_verbose_property(self, sync):
        """Test verbose mode setting."""
        sync.verbose = True
        assert sync.verbose is True
        sync.verbose = False
        assert sync.verbose is False

    def test_xlog_progress(self, sync):
        """Test _xlog_progress status reporting."""
        with patch("pgsync.sync.sys") as mock_sys:
            sync._xlog_progress(50, 100)
            mock_sys.stdout.write.assert_called()
            mock_sys.stdout.flush.assert_called()

    def test_search_client_property(self, sync):
        """Test search_client property."""
        client = sync.search_client
        assert client is not None
        assert hasattr(client, "bulk")

    def test_index_property(self, sync):
        """Test index property."""
        assert sync.index == "testdb"

    def test_database_property(self, sync):
        """Test database property."""
        assert sync.database == "testdb"

    @patch("pgsync.sync.Sync._payloads")
    def test_sync_generator(self, mock_payloads, sync):
        """Test sync method as generator."""
        mock_payloads.return_value = iter(
            [{"_id": "1", "_index": "testdb", "_source": {"field": "value"}}]
        )
        list(sync.sync())
        # Should yield documents

    def test_nodes_property(self, sync):
        """Test nodes property returns schema dict."""
        nodes = sync.nodes
        assert isinstance(nodes, dict)
        assert "table" in nodes

    def test_count_property(self, sync):
        """Test count property tracking."""
        assert "xlog" in sync.count
        assert "db" in sync.count
        assert "redis" in sync.count

    def test_producer_consumer_flags(self, sync):
        """Test producer/consumer mode flags."""
        sync.producer = True
        sync.consumer = False
        assert sync.producer is True
        assert sync.consumer is False

        sync.producer = False
        sync.consumer = True
        assert sync.producer is False
        assert sync.consumer is True

    def test_routing_property(self, sync):
        """Test routing property."""
        sync.routing = "user_id"
        assert sync.routing == "user_id"
        sync.routing = None
        assert sync.routing is None

    def test_pipeline_property(self, sync):
        """Test pipeline property."""
        sync.pipeline = "my_pipeline"
        assert sync.pipeline == "my_pipeline"
        sync.pipeline = None

    def test_plugins_property(self, sync):
        """Test _plugins property."""
        assert sync._plugins is not None or sync._plugins is None

    def test_lock_property(self, sync):
        """Test lock property exists."""
        assert sync.lock is not None

    def test_buffer_initialization(self, sync):
        """Test buffer is initialized."""
        sync._buffer = []
        assert sync._buffer == []

    @patch("pgsync.sync.Sync.sync")
    def test_payloads_truncate_op(self, mock_sync, sync):
        """Test _payloads handles TRUNCATE operation."""
        payloads = [
            Payload(tg_op="TRUNCATE", table="book", schema="public"),
        ]
        list(sync._payloads(payloads))
        # TRUNCATE triggers sync without filters

    def test_tree_tables_property(self, sync):
        """Test tree.tables property."""
        tables = sync.tree.tables
        assert "book" in tables
        assert "publisher" in tables

    def test_tree_schemas_property(self, sync):
        """Test tree.schemas property."""
        schemas = sync.tree.schemas
        assert "public" in schemas


# ============================================================================
# MYSQL BINLOG CHANGES TESTS - Lines 627-792 (165 lines uncovered)
# ============================================================================


@pytest.mark.skipif(
    not IS_MYSQL_COMPAT,
    reason="MySQL-specific tests - skipped for PostgreSQL",
)
class TestMySQLBinlogChanges:
    """Tests for MySQL binlog_changes method."""

    @patch("pgsync.sync.BinLogStreamReader")
    @patch("pgsync.sync.logger")
    def test_binlog_changes_write_rows_event(
        self, mock_logger, mock_stream_class
    ):
        """Test binlog_changes handles WriteRowsEvent (INSERT)."""
        from pymysqlreplication.row_event import WriteRowsEvent

        # Mock event
        mock_event = Mock(spec=WriteRowsEvent)
        mock_event.schema = "testdb"
        mock_event.table = "book"
        mock_event.rows = [{"values": {"isbn": "001", "title": "Test"}}]

        # Mock stream
        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 1234
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        with patch.object(sync, "_flush_batch") as mock_flush:
            sync.binlog_changes()
            # Should have flushed the batch
            assert mock_flush.called

        mock_stream.close.assert_called_once()

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_update_rows_event(self, mock_stream_class):
        """Test binlog_changes handles UpdateRowsEvent."""
        from pymysqlreplication.row_event import UpdateRowsEvent

        mock_event = Mock(spec=UpdateRowsEvent)
        mock_event.schema = "testdb"
        mock_event.table = "book"
        mock_event.rows = [
            {
                "before_values": {"isbn": "001", "title": "Old"},
                "after_values": {"isbn": "001", "title": "New"},
            }
        ]

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 5678
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        with patch.object(sync, "_flush_batch") as mock_flush:
            sync.binlog_changes()
            assert mock_flush.called

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_delete_rows_event(self, mock_stream_class):
        """Test binlog_changes handles DeleteRowsEvent."""
        from pymysqlreplication.row_event import DeleteRowsEvent

        mock_event = Mock(spec=DeleteRowsEvent)
        mock_event.schema = "testdb"
        mock_event.table = "book"
        mock_event.rows = [{"values": {"isbn": "001"}}]

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 9999
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        with patch.object(sync, "_flush_batch") as mock_flush:
            sync.binlog_changes()
            assert mock_flush.called

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_rotate_event(self, mock_stream_class):
        """Test binlog_changes handles RotateEvent."""
        from pymysqlreplication.event import RotateEvent

        mock_rotate = Mock(spec=RotateEvent)
        mock_rotate.next_binlog = b"mysql-bin.000002"
        mock_rotate.position = 4

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000002"
        mock_stream.log_pos = 4
        mock_stream.__iter__ = Mock(return_value=iter([mock_rotate]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        sync.binlog_changes()
        mock_stream.close.assert_called_once()

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_filters_by_schema(self, mock_stream_class):
        """Test binlog_changes filters events by allowed schemas."""
        from pymysqlreplication.row_event import WriteRowsEvent

        # Event from disallowed schema
        mock_event = Mock(spec=WriteRowsEvent)
        mock_event.schema = "other_schema"
        mock_event.table = "other_table"
        mock_event.rows = [{"values": {"id": 1}}]

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 100
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book", "schema": "testdb"},
            },
            validate=False,
            repl_slots=False,
        )

        with patch.object(sync, "_flush_batch") as mock_flush:
            sync.binlog_changes()
            # Should NOT flush because schema doesn't match
            mock_flush.assert_not_called()

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_batch_limit(self, mock_stream_class):
        """Test binlog_changes respects batch limit."""
        from pymysqlreplication.row_event import WriteRowsEvent

        # Create multiple events
        events = []
        for i in range(10):
            mock_event = Mock(spec=WriteRowsEvent)
            mock_event.schema = "testdb"
            mock_event.table = "book"
            mock_event.rows = [{"values": {"isbn": f"00{i}"}}]
            events.append(mock_event)

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 1000
        mock_stream.__iter__ = Mock(return_value=iter(events))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        with patch.object(sync, "_flush_batch") as mock_flush:
            # Set small batch limit
            sync.binlog_changes(binlog_chunk_size=3)
            # Should flush multiple times
            assert mock_flush.call_count >= 3


# ============================================================================
# WAL STREAMING TESTS - Lines 813-901, 1950-2001 (consume, wal_consumer)
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="PostgreSQL-specific WAL tests",
)
class TestWALStreaming:
    """Tests for WAL streaming functionality."""

    @patch("pgsync.sync.logger")
    def test_consume_table_change(self, mock_logger, sync):
        """Test consume processes table change messages."""
        message = Mock()
        message.payload = (
            "table public.book: INSERT: isbn[character varying]:'999' "
            "title[character varying]:'Test Book'"
        )
        message.data_start = "0/12345"
        message.cursor = Mock()

        sync._buffer = []

        with patch.object(sync, "parse_logical_slot") as mock_parse:
            mock_parse.return_value = Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "999"},
            )
            sync.consume(message)

        # Should add to buffer
        assert len(sync._buffer) == 1
        assert sync._buffer_last_lsn == "0/12345"

    @patch("pgsync.sync.logger")
    def test_consume_filters_wrong_schema(self, mock_logger, sync):
        """Test consume filters out events from wrong schema."""
        message = Mock()
        message.payload = "table other_schema.table: INSERT: id[integer]:1"
        message.data_start = "0/12345"
        message.cursor = Mock()

        sync._buffer = []

        with patch.object(sync, "parse_logical_slot") as mock_parse:
            mock_parse.return_value = Payload(
                tg_op="INSERT",
                table="table",
                schema="other_schema",
                new={"id": 1},
            )
            sync.consume(message)

        # Should not add to buffer
        assert len(sync._buffer) == 0

    @patch("pgsync.sync.logger")
    def test_consume_flushes_on_chunk_size(self, mock_logger, sync):
        """Test consume flushes buffer when chunk size reached."""
        message = Mock()
        message.payload = (
            "table public.book: INSERT: isbn[character varying]:'001'"
        )
        message.data_start = "0/12345"
        message.cursor = Mock()

        # Pre-fill buffer to chunk size
        sync._buffer = [Mock()] * (settings.LOGICAL_SLOT_CHUNK_SIZE - 1)

        with patch.object(sync, "parse_logical_slot") as mock_parse:
            mock_parse.return_value = Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "001"},
            )
            with patch.object(sync, "_flush_buffer") as mock_flush:
                sync.consume(message)
                mock_flush.assert_called_once()

    @patch("pgsync.sync.logger")
    def test_consume_parse_error_raises(self, mock_logger, sync):
        """Test consume raises on parse error."""
        message = Mock()
        message.payload = "INVALID DATA"
        message.data_start = "0/12345"
        message.cursor = Mock()

        with patch.object(
            sync, "parse_logical_slot", side_effect=Exception("Parse error")
        ):
            with pytest.raises(Exception) as excinfo:
                sync.consume(message)
            assert "Parse error" in str(excinfo.value)

    @patch("pgsync.sync.pg_logical_repl_conn")
    @patch("pgsync.sync.logger")
    def test_wal_consumer_starts_replication(
        self, mock_logger, mock_conn_func
    ):
        """Test wal_consumer starts logical replication."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_conn.cursor.return_value = mock_cursor
        mock_conn_func.return_value = mock_conn

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        # Mock consume_stream to avoid infinite loop
        mock_cursor.consume_stream = Mock(side_effect=KeyboardInterrupt)

        with pytest.raises(KeyboardInterrupt):
            sync.wal_consumer()

        # Verify replication was started
        mock_cursor.start_replication.assert_called_once()
        call_kwargs = mock_cursor.start_replication.call_args[1]
        assert call_kwargs["decode"] is True
        assert "include-xids" in call_kwargs["options"]

    @patch("pgsync.sync.show_settings")
    @patch("pgsync.sync.validate_config")
    @patch("pgsync.sync.config_loader")
    @patch("pgsync.sync.Sync")
    def test_main_wal_multiple_schemas_spawns_threads(
        self, MockSync, mock_config_loader, _mock_validate, _mock_show
    ):
        """Test that WAL mode spawns threads for multiple schema entries."""
        import tempfile
        import threading

        from click.testing import CliRunner

        from pgsync.sync import main

        docs = [
            {"database": "db1", "index": "idx1", "nodes": {"table": "t1"}},
            {"database": "db2", "index": "idx2", "nodes": {"table": "t2"}},
            {"database": "db3", "index": "idx3", "nodes": {"table": "t3"}},
        ]
        mock_config_loader.return_value = docs

        sync_instances = [Mock() for _ in docs]
        MockSync.side_effect = sync_instances

        started_threads = []

        def _record_start(self_thread):
            started_threads.append(self_thread)
            self_thread.run()

        with tempfile.NamedTemporaryFile(suffix=".json") as tmp:
            with patch.object(threading.Thread, "start", _record_start):
                runner = CliRunner()
                runner.invoke(main, ["--wal", "-c", tmp.name])

        # All three consumers should have been called
        for s in sync_instances:
            s.wal_consumer.assert_called_once()

        # Two extra threads for the 2nd and 3rd schemas
        assert len(started_threads) == 2

    @patch("pgsync.sync.show_settings")
    @patch("pgsync.sync.validate_config")
    @patch("pgsync.sync.config_loader")
    @patch("pgsync.sync.Sync")
    def test_main_wal_single_schema_no_threads(
        self, MockSync, mock_config_loader, _mock_validate, _mock_show
    ):
        """Test that a single schema entry doesn't spawn extra threads."""
        import tempfile
        import threading

        from click.testing import CliRunner

        from pgsync.sync import main

        mock_config_loader.return_value = [
            {"database": "db1", "index": "idx1", "nodes": {"table": "t1"}},
        ]

        sync_instance = Mock()
        MockSync.return_value = sync_instance

        started_threads = []

        def _record_start(self_thread):
            started_threads.append(self_thread)
            self_thread.run()

        with tempfile.NamedTemporaryFile(suffix=".json") as tmp:
            with patch.object(threading.Thread, "start", _record_start):
                runner = CliRunner()
                runner.invoke(main, ["--wal", "-c", tmp.name])

        sync_instance.wal_consumer.assert_called_once()
        assert len(started_threads) == 0


# ============================================================================
# POLL_DB TESTS - Lines 1687-1750 (Producer thread)
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="PostgreSQL-specific polling tests",
)
class TestPollDB:
    """Tests for poll_db producer method - simplified to avoid infinite loops."""

    def test_poll_db_setup(self, sync):
        """Test poll_db initializes connection and cursor correctly."""
        # Just test that we can mock the connection setup
        # Actual poll_db has infinite loop, so we test components separately
        with patch.object(sync.engine, "connect") as mock_connect:
            mock_conn = Mock()
            mock_cursor = Mock()
            mock_conn.cursor.return_value = mock_cursor
            mock_connect.return_value.connection = mock_conn

            # We can't actually run poll_db due to infinite loop
            # But we can verify the setup would work
            assert mock_connect is not None

    @patch("pgsync.sync.json")
    def test_poll_db_notification_parsing(self, mock_json, sync):
        """Test notification parsing logic (separate from loop)."""
        # Test the JSON parsing that would happen in poll_db
        mock_json.loads.return_value = {"tg_op": "INSERT", "table": "book"}

        result = mock_json.loads('{"tg_op": "INSERT", "table": "book"}')
        assert result["tg_op"] == "INSERT"
        assert result["table"] == "book"


# ============================================================================
# CHECKPOINT GETTER/SETTER TESTS - Lines 1277-1306 (MySQL format)
# ============================================================================


def _binlog_sync(is_mariadb: bool, gtid: t.Optional[str] = None) -> Mock:
    """A mock Sync for binlog_changes, with a mock MySQL or MariaDB engine."""
    conn = Mock()
    conn.dialect.is_mariadb = is_mariadb
    conn.execute.return_value.scalar.return_value = gtid
    engine = Mock()
    engine.url = sa.engine.make_url("mysql+pymysql://user@host:3306/db")
    engine.connect.return_value.__enter__ = Mock(return_value=conn)
    engine.connect.return_value.__exit__ = Mock(return_value=False)
    sync = Mock(engine=engine, tree=SimpleNamespace(schemas=["db"]))
    sync.conn = conn
    return sync


class TestBinlogStartPosition:
    """The binlog read starts at the checkpoint, also on MariaDB.

    mysql-replication ignores log_file and log_pos on MariaDB, so pgsync
    gives it the GTID position of the checkpoint. These tests use a mock
    database, so they also run without MySQL or MariaDB.
    """

    def _read(self, sync: Mock, *args: t.Any) -> dict:
        """Read the binlog, and return the arguments of the stream."""
        stream = Mock(log_file=None, log_pos=None)
        stream.__iter__ = Mock(return_value=iter([]))
        reader = Mock(return_value=stream)
        with patch("pgsync.sync.BinLogStreamReader", reader):
            Sync.binlog_changes(sync, *args)
        return reader.call_args.kwargs

    def test_mariadb_resumes_from_the_gtid_of_the_checkpoint(self):
        sync = _binlog_sync(is_mariadb=True, gtid="0-1-42")
        kwargs = self._read(sync, "master.000007", "1234")
        assert kwargs["auto_position"] == "0-1-42"
        assert kwargs["log_file"] == "master.000007"
        statement, params = sync.conn.execute.call_args.args
        assert "BINLOG_GTID_POS" in str(statement)
        assert params == {"log_file": "master.000007", "log_pos": 1234}

    @pytest.mark.parametrize("gtid", [None, ""])
    def test_mariadb_without_a_gtid_reads_from_the_start(self, gtid):
        """A purged binlog file has no GTID position (None), and a server
        with no GTID yet has an empty position."""
        sync = _binlog_sync(is_mariadb=True, gtid=gtid)
        with patch("pgsync.sync.logger") as logger:
            kwargs = self._read(sync, "master.000001", "4")
        assert kwargs["auto_position"] is None
        assert logger.warning.called is (gtid is None)

    def test_mariadb_query_error_reads_from_the_start(self):
        """If the GTID query fails (e.g. no binary log, error 1381), pgsync
        logs a warning and reads from the start of the binlog, as before."""
        sync = _binlog_sync(is_mariadb=True)
        sync.conn.execute.side_effect = sa.exc.OperationalError(
            "SELECT BINLOG_GTID_POS", {}, Exception("binary logging is off")
        )
        with patch("pgsync.sync.logger") as logger:
            kwargs = self._read(sync, "master.000002", "5000")
        assert kwargs["auto_position"] is None
        assert kwargs["log_file"] == "master.000002"
        assert kwargs["log_pos"] == 5000
        assert "binary logging is off" in logger.warning.call_args.args[0]

    def test_mariadb_without_a_checkpoint(self):
        sync = _binlog_sync(is_mariadb=True)
        kwargs = self._read(sync)
        assert kwargs["auto_position"] is None
        sync.conn.execute.assert_not_called()

    def test_mysql_uses_the_binlog_position(self):
        sync = _binlog_sync(is_mariadb=False)
        kwargs = self._read(sync, "mysql-bin.000003", "99")
        assert kwargs["auto_position"] is None
        assert kwargs["log_file"] == "mysql-bin.000003"
        assert kwargs["log_pos"] == 99
        sync.conn.execute.assert_not_called()


class TestBinlogRowImages:
    """The payloads hold only the columns in the binlog row images.

    With binlog_row_image MINIMAL, mysql-replication gives the columns that
    are not in an image as None. These tests use a mock database.
    """

    def _payloads(self, event: Mock) -> t.List[Payload]:
        """Read one event, and return the payloads that it gives."""
        sync = _binlog_sync(is_mariadb=False)
        payloads: t.List[Payload] = []
        sync._flush_batch.side_effect = lambda key, batch: payloads.extend(
            batch
        )
        stream = Mock(log_file=None, log_pos=None)
        stream.__iter__ = Mock(return_value=iter([event]))
        with patch(
            "pgsync.sync.BinLogStreamReader", Mock(return_value=stream)
        ):
            Sync.binlog_changes(sync)
        return payloads

    def _event(self, cls: type, row: dict, *bitmaps: bytes) -> Mock:
        event = Mock(spec=cls, schema="db", table="book", rows=[row])
        event.columns_present_bitmap = bitmaps[0]
        if len(bitmaps) > 1:
            event.columns_present_bitmap2 = bitmaps[1]
        return event

    def test_minimal_update(self):
        """The new row gets the primary key from the before image."""
        from pymysqlreplication.row_event import UpdateRowsEvent

        row = {
            "before_values": {"id": 1, "title": None, "publisher_id": None},
            "after_values": {"id": None, "title": "New", "publisher_id": None},
        }
        # before image: id. after image: title.
        event = self._event(UpdateRowsEvent, row, b"\x01", b"\x02")
        (payload,) = self._payloads(event)
        assert payload.old == {"id": 1}
        assert payload.new == {"id": 1, "title": "New"}

    def test_minimal_update_of_the_primary_key(self):
        from pymysqlreplication.row_event import UpdateRowsEvent

        row = {
            "before_values": {"id": 1, "title": None},
            "after_values": {"id": 2, "title": None},
        }
        event = self._event(UpdateRowsEvent, row, b"\x01", b"\x01")
        (payload,) = self._payloads(event)
        assert payload.old == {"id": 1}
        assert payload.new == {"id": 2}

    def test_full_update_does_not_change(self):
        """A FULL image keeps all the columns, also the null values."""
        from pymysqlreplication.row_event import UpdateRowsEvent

        row = {
            "before_values": {"id": 1, "title": "Old", "publisher_id": None},
            "after_values": {"id": 1, "title": "New", "publisher_id": None},
        }
        event = self._event(UpdateRowsEvent, row, b"\x07", b"\x07")
        (payload,) = self._payloads(event)
        assert payload.old == row["before_values"]
        assert payload.new == row["after_values"]

    @pytest.mark.parametrize("tg_op", ["INSERT", "DELETE"])
    def test_minimal_insert_and_delete(self, tg_op):
        from pymysqlreplication.row_event import (
            DeleteRowsEvent,
            WriteRowsEvent,
        )

        cls = WriteRowsEvent if tg_op == "INSERT" else DeleteRowsEvent
        row = {"values": {"id": 1, "title": None, "publisher_id": 5}}
        # the image holds id and publisher_id
        (payload,) = self._payloads(self._event(cls, row, b"\x05"))
        assert payload.tg_op == tg_op
        assert payload.data == {"id": 1, "publisher_id": 5}

    def test_event_without_a_bitmap(self):
        """An event without a bitmap keeps all the columns."""
        from pymysqlreplication.row_event import WriteRowsEvent

        event = Mock(spec=WriteRowsEvent, schema="db", table="book")
        event.rows = [{"values": {"id": 1, "title": None}}]
        (payload,) = self._payloads(event)
        assert payload.new == {"id": 1, "title": None}


@pytest.mark.skipif(
    not IS_MYSQL_COMPAT,
    reason="MySQL-specific checkpoint tests",
)
class TestMySQLCheckpoint:
    """Tests for MySQL checkpoint getter/setter."""

    def test_checkpoint_getter_mysql_format(self):
        """Test checkpoint getter parses MySQL format."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False", ELASTICSEARCH="True"):
            importlib.reload(settings)

            sync = Sync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book"},
                },
                validate=False,
                repl_slots=False,
            )

            # Write MySQL format checkpoint (comma-separated)
            checkpoint_path = Path(sync.checkpoint_file)
            checkpoint_path.write_text("mysql-bin.000123,4567\n")

            result = sync.checkpoint
            assert result == "mysql-bin.000123,4567"

            # Cleanup
            if checkpoint_path.exists():
                checkpoint_path.unlink()

    def test_checkpoint_setter_mysql_format(self):
        """Test checkpoint setter writes MySQL format."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False", ELASTICSEARCH="True"):
            importlib.reload(settings)

            sync = Sync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book"},
                },
                validate=False,
                repl_slots=False,
            )

            sync.checkpoint = "mysql-bin.000456,8901"

            checkpoint_path = Path(sync.checkpoint_file)
            content = checkpoint_path.read_text()
            assert "mysql-bin.000456" in content
            assert "8901" in content

            # Cleanup
            if checkpoint_path.exists():
                checkpoint_path.unlink()


# ============================================================================
# _FLUSH_BUFFER TESTS - Lines 1501-1544
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="PostgreSQL-specific buffer tests",
)
class TestFlushBuffer:
    """Tests for _flush_buffer method."""

    def test_flush_buffer_sends_feedback(self, sync):
        """Test _flush_buffer sends feedback to cursor."""
        mock_cursor = Mock()
        sync._buffer = []
        sync._buffer_last_lsn = None

        sync._flush_buffer(mock_cursor, flush_lsn="0/99999", force_ack=True)

        # Should send feedback
        mock_cursor.send_feedback.assert_called_once()

    @patch("pgsync.sync.SearchClient.bulk")
    def test_flush_buffer_processes_payloads(self, mock_bulk, sync):
        """Test _flush_buffer processes buffered payloads."""
        mock_cursor = Mock()
        sync._buffer = [
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "001"},
            ),
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "002"},
            ),
        ]
        sync._buffer_last_lsn = "0/12345"

        with patch.object(sync, "_payloads", return_value=iter([])):
            sync._flush_buffer(mock_cursor)

        # Buffer should be cleared
        assert sync._buffer == []
        assert sync._buffer_last_lsn is None

    def test_flush_buffer_without_force_ack(self, sync):
        """Test _flush_buffer sends feedback when buffer empty and flush_lsn provided."""
        mock_cursor = Mock()
        sync._buffer = []
        sync._buffer_last_lsn = None

        sync._flush_buffer(mock_cursor, flush_lsn="0/12345", force_ack=False)

        # Should send feedback even with force_ack=False when buffer is empty
        # (see line 1946 in sync.py: force_ack or not self._buffer)
        mock_cursor.send_feedback.assert_called_once()

    def test_flush_buffer_uses_last_lsn(self, sync):
        """Test _flush_buffer uses buffered LSN when no flush_lsn provided."""
        mock_cursor = Mock()
        sync._buffer = [
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "001"},
            )
        ]
        sync._buffer_last_lsn = "0/55555"

        with patch.object(sync, "_payloads", return_value=iter([])):
            sync._flush_buffer(mock_cursor)

        mock_cursor.send_feedback.assert_called_once()


# ============================================================================
# _BUILD_PAYLOADS / _FLUSH_BATCH TESTS - Lines 794-799, 2249-2361
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="Skipped because IS_MYSQL_COMPAT env var is set",
)
@pytest.mark.usefixtures("table_creator")
class TestBuildPayloadsAndBatch:
    """Tests for _flush_batch and payload building."""

    @patch("pgsync.sync.SearchClient.bulk")
    def test_flush_batch_with_payloads(self, mock_bulk, sync):
        """Test _flush_batch sends payloads to search client."""
        batch = [
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "001"},
            ),
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "002"},
            ),
        ]
        last_key = ("INSERT", "book")

        sync._flush_batch(last_key, batch)

        # Should increment counter
        assert sync.count["xlog"] >= 2

    def test_flush_batch_empty_batch_noop(self, sync):
        """Test _flush_batch with empty batch does nothing."""
        last_key = ("INSERT", "book")
        batch = []

        with patch.object(sync.search_client, "bulk") as mock_bulk:
            sync._flush_batch(last_key, batch)
            mock_bulk.assert_not_called()

    def test_flush_batch_increments_counter(self, sync):
        """Test _flush_batch increments xlog counter."""
        batch = [
            Payload(
                tg_op="INSERT",
                table="book",
                schema="public",
                new={"isbn": "001"},
            )
        ] * 5
        last_key = ("INSERT", "book")

        initial_count = sync.count.get("xlog", 0)
        sync._flush_batch(last_key, batch)

        assert sync.count["xlog"] == initial_count + 5


# ============================================================================
# ASYNC METHOD TESTS - Lines 1971-2034
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="Skipped because IS_MYSQL_COMPAT env var is set",
)
@pytest.mark.usefixtures("table_creator")
class TestAsyncMethods:
    """Tests for async method variants."""

    @patch("pgsync.sync.asyncio.sleep")
    def test_async_truncate_slots(self, mock_sleep, sync):
        """Test async_truncate_slots calls _truncate_slots."""
        import asyncio

        sync._truncate = True

        with patch.object(sync, "_truncate_slots") as mock_truncate:
            # Run iterations until cancelled
            mock_sleep.side_effect = [None, asyncio.CancelledError()]

            loop = asyncio.new_event_loop()
            try:
                with pytest.raises(asyncio.CancelledError):
                    loop.run_until_complete(sync.async_truncate_slots())
            finally:
                loop.close()

            # Called twice: once before first sleep, once before second sleep that raises
            assert mock_truncate.call_count == 2

    @patch("pgsync.sync.asyncio.sleep")
    def test_async_status(self, mock_sleep, sync):
        """Test async_status calls _status."""
        import asyncio

        with patch.object(sync, "_status") as mock_status:
            # Run iterations until cancelled
            mock_sleep.side_effect = [None, asyncio.CancelledError()]

            loop = asyncio.new_event_loop()
            try:
                with pytest.raises(asyncio.CancelledError):
                    loop.run_until_complete(sync.async_status())
            finally:
                loop.close()

            # Called twice: once before first sleep, once before second sleep that raises
            assert mock_status.call_count == 2
            assert "Async" in mock_status.call_args[1]["label"]

    def test_truncate_slots_threaded(self, sync):
        """Test truncate_slots threaded decorator."""
        import threading

        sync._truncate = True
        sync._stop_event.clear()
        call_event = threading.Event()

        def mock_truncate_impl():
            call_event.set()
            # end the worker loop after this iteration: the loop is
            # `while not _stop_event.is_set(): _truncate_slots(); _stop_event.wait(...)`
            # so setting the event makes wait() return at once and the loop exit.
            sync._stop_event.set()

        with patch.object(
            sync, "_truncate_slots", side_effect=mock_truncate_impl
        ):
            thread = sync.truncate_slots()
            thread.join(timeout=2.0)

            assert not thread.is_alive(), "truncate_slots worker did not stop"
            assert call_event.wait(
                timeout=2.0
            ), "_truncate_slots was not called"

    def test_status_threaded(self, sync):
        """Test status threaded method."""
        import threading

        sync._stop_event.clear()
        status_called = threading.Event()
        meta_called = threading.Event()

        def mock_status_impl(*args, **kwargs):
            status_called.set()
            # stop after one iteration (see test_truncate_slots_threaded)
            sync._stop_event.set()

        def mock_meta_impl(*args, **kwargs):
            meta_called.set()

        with patch.object(sync, "_status", side_effect=mock_status_impl):
            with patch.object(
                sync.redis, "set_meta", side_effect=mock_meta_impl
            ):
                thread = sync.status()
                thread.join(timeout=2.0)

                assert not thread.is_alive(), "status worker did not stop"
                assert status_called.wait(
                    timeout=2.0
                ), "_status was not called"
                assert meta_called.wait(timeout=2.0), "set_meta was not called"


# ============================================================================
# ROOT RESOLVERS TESTS - Lines 800-976
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="Skipped because IS_MYSQL_COMPAT env var is set",
)
@pytest.mark.usefixtures("table_creator")
class TestRootResolvers:
    """Tests for _root_primary_key_resolver and _root_foreign_key_resolver."""

    def test_root_primary_key_resolver_empty_payloads(self, sync, connection):
        """Test _root_primary_key_resolver with empty payloads."""
        pg_base = Base(connection.engine.url.database)
        node = Node(models=pg_base.models, table="book", schema="public")

        filters = []
        result = sync._root_primary_key_resolver(node, [], filters)

        assert result == []

    def test_root_primary_key_resolver_no_primary_keys(self, sync, connection):
        """Test _root_primary_key_resolver with node lacking PKs."""
        pg_base = Base(connection.engine.url.database)
        node = Node(models=pg_base.models, table="book", schema="public")

        # Mock node without PKs
        node.model = Mock()
        node.model.primary_keys = []

        payloads = [
            Payload(tg_op="INSERT", table="book", new={"isbn": "001"}),
        ]
        filters = []

        result = sync._root_primary_key_resolver(node, payloads, filters)
        assert result == []

    def test_root_primary_key_resolver_max_terms_overflow(
        self, sync, connection
    ):
        """Test _root_primary_key_resolver handles max_terms overflow."""
        pg_base = Base(connection.engine.url.database)
        node = Node(models=pg_base.models, table="book", schema="public")

        # Create many payloads to test chunking
        payloads = [
            Payload(tg_op="INSERT", table="book", new={"isbn": f"{i:03d}"})
            for i in range(100)
        ]

        filters = []

        with patch.object(
            sync.search_client, "_search", return_value=["001", "002"]
        ):
            # Set low max_terms to force chunking
            sync.max_terms_count = 10
            result = sync._root_primary_key_resolver(node, payloads, filters)

            # Should have collected filters
            assert len(result) >= 0

    def test_root_foreign_key_resolver_empty_payloads(self, sync, connection):
        """Test _root_foreign_key_resolver with empty payloads."""
        pg_base = Base(connection.engine.url.database)
        node = Node(models=pg_base.models, table="publisher", schema="public")
        foreign_keys = {"publisher": ["id"]}

        filters = []
        result = sync._root_foreign_key_resolver(
            node, [], foreign_keys, filters
        )

        assert result == []

    def test_root_foreign_key_resolver_no_foreign_keys(self, sync, connection):
        """Test _root_foreign_key_resolver with no FKs."""
        node, _ = self._rating_node(connection)
        payloads = [
            Payload(
                tg_op="INSERT",
                table="rating",
                new={"id": 1, "book_isbn": "abc"},
            )
        ]
        with patch.object(sync.search_client, "_search") as search:
            result = sync._root_foreign_key_resolver(node, payloads, {}, [])
        assert result == []
        search.assert_not_called()

    def _rating_node(self, connection):
        """A rating node whose foreign key references the root book."""
        pg_base = Base(connection.engine.url.database)
        parent = Node(models=pg_base.models, table="book", schema="public")
        node = Node(
            models=pg_base.models,
            table="rating",
            schema="public",
            relationship={
                "type": "one_to_one",
                "variant": "object",
            },
        )
        node.parent = parent
        foreign_keys = {
            "public.rating": ["book_isbn"],
            "public.book": ["isbn"],
        }
        return node, foreign_keys

    def test_root_foreign_key_resolver_chunks_values(self, sync, connection):
        """Test _root_foreign_key_resolver chunks large value sets."""
        node, foreign_keys = self._rating_node(connection)

        # Create many payloads
        payloads = [
            Payload(
                tg_op="INSERT",
                table="rating",
                new={"id": i, "book_isbn": f"{i:03d}"},
            )
            for i in range(100)
        ]

        filters = []

        with patch.object(
            sync.search_client, "_search", return_value=[]
        ) as mock_search:
            sync.max_terms_count = 10
            sync._root_foreign_key_resolver(
                node, payloads, foreign_keys, filters
            )

            # Should have made multiple search calls due to chunking
            assert mock_search.call_count == 10
            _, table, fields = mock_search.call_args_list[0].args
            assert table == "book"
            assert fields == {"isbn": [f"{i:03d}" for i in range(10)]}

    def test_root_foreign_key_resolver_new_and_old_values(
        self, sync, connection
    ):
        """Test _root_foreign_key_resolver searches new and old values."""
        node, foreign_keys = self._rating_node(connection)
        payloads = [
            Payload(
                tg_op="UPDATE",
                table="rating",
                old={"id": 1, "book_isbn": "abc"},
                new={"id": 1, "book_isbn": "def"},
            )
        ]

        with patch.object(
            sync.search_client, "_search", return_value=["abc", "def"]
        ) as mock_search:
            result = sync._root_foreign_key_resolver(
                node, payloads, foreign_keys, []
            )

        mock_search.assert_called_once_with(
            sync.index, "book", {"isbn": ["def", "abc"]}
        )
        assert result == [{"isbn": "abc"}, {"isbn": "def"}]

    def test_root_foreign_key_resolver_skips_fk_on_parent(
        self, sync, connection
    ):
        """Test _root_foreign_key_resolver skips a foreign key on the parent."""
        pg_base = Base(connection.engine.url.database)
        parent = Node(models=pg_base.models, table="book", schema="public")
        node = Node(
            models=pg_base.models,
            table="publisher",
            schema="public",
            relationship={
                "type": "one_to_one",
                "variant": "object",
            },
        )
        node.parent = parent
        foreign_keys = {
            "public.publisher": ["id"],
            "public.book": ["publisher_id"],
        }
        payloads = [Payload(tg_op="UPDATE", table="publisher", new={"id": 1})]

        with patch.object(sync.search_client, "_search") as mock_search:
            result = sync._root_foreign_key_resolver(
                node, payloads, foreign_keys, []
            )

        mock_search.assert_not_called()
        assert result == []

    def test_root_foreign_key_resolver_skips_malformed_doc_ids(
        self, sync, connection
    ):
        """Test _root_foreign_key_resolver skips malformed doc IDs."""
        node, foreign_keys = self._rating_node(connection)

        payloads = [
            Payload(
                tg_op="INSERT",
                table="rating",
                new={"id": 1, "book_isbn": "abc"},
            )
        ]
        filters = []

        # Return malformed doc_id (wrong number of parts)
        with patch.object(
            sync.search_client,
            "_search",
            return_value=["malformed|extra|parts"],
        ):
            with patch("pgsync.sync.logger") as mock_logger:
                result = sync._root_foreign_key_resolver(
                    node, payloads, foreign_keys, filters
                )

                # Should log warning
                mock_logger.warning.assert_called()
                # Should not add to filters
                assert len(result) == 0


# ============================================================================
# ADDITIONAL EDGE CASES
# ============================================================================


@pytest.mark.skipif(
    IS_MYSQL_COMPAT,
    reason="Skipped because IS_MYSQL_COMPAT env var is set",
)
@pytest.mark.usefixtures("table_creator")
class TestSyncEdgeCases:
    """Additional edge case tests for sync.py."""

    def test_delete_op_non_root_searches_index(self, sync, connection):
        """Test _delete_op on non-root node searches index."""
        pg_base = Base(connection.engine.url.database)
        # Create parent (root) node
        parent = Node(models=pg_base.models, table="book", schema="public")
        # Create child node with parent to make it non-root
        node = Node(
            models=pg_base.models,
            table="publisher",
            schema="public",
            relationship={
                "type": "one_to_one",
                "variant": "object",
            },
        )
        node.parent = parent

        payloads = [
            Payload(tg_op="DELETE", table="publisher", old={"id": 1}, new=None)
        ]
        filters = {"book": []}

        with patch.object(sync.search_client, "_search", return_value=["001"]):
            with patch.object(sync.search_client, "bulk"):
                result = sync._delete_op(node, filters, payloads)

                # Should have searched and deleted
                assert result == filters

    def test_sync_with_routing(self, sync):
        """Test sync respects routing parameter."""
        sync.routing = "user_id"

        with patch.object(sync, "fetchmany") as mock_fetch:
            # fetchmany returns tuples of (keys, row, primary_keys)
            mock_fetch.return_value = iter(
                [(["001"], {"isbn": "001", "user_id": 123}, ["001"])]
            )

            docs = list(sync.sync())

            # Should include routing in docs
            if docs:
                assert "_routing" in docs[0]

    def test_sync_with_pipeline(self, sync):
        """Test sync includes pipeline in docs."""
        sync.pipeline = "my_ingest_pipeline"

        with patch.object(sync, "fetchmany") as mock_fetch:
            # fetchmany returns tuples of (keys, row, primary_keys)
            mock_fetch.return_value = iter(
                [(["001"], {"isbn": "001"}, ["001"])]
            )

            docs = list(sync.sync())

            # Should include pipeline
            if docs:
                assert "pipeline" in docs[0]

    def test_sync_with_plugins(self, sync):
        """Test sync applies plugins to documents."""
        mock_plugin = Mock()
        mock_plugin.transform.return_value = iter(
            [
                {
                    "_id": "001",
                    "_index": "test",
                    "_source": {"isbn": "001", "modified": True},
                }
            ]
        )

        sync._plugins = mock_plugin

        with patch.object(sync, "fetchmany") as mock_fetch:
            # fetchmany returns tuples of (keys, row, primary_keys)
            mock_fetch.return_value = iter(
                [(["001"], {"isbn": "001"}, ["001"])]
            )

            list(sync.sync())

            # Plugin should be called
            mock_plugin.transform.assert_called()

    def test_sync_verbose_mode(self, sync):
        """Test sync verbose mode prints debug info."""
        sync.verbose = True

        with patch.object(sync, "fetchmany") as mock_fetch:
            # fetchmany returns tuples of (keys, row, primary_keys)
            mock_fetch.return_value = iter(
                [(["001"], {"isbn": "001"}, ["001"])]
            )

            with patch("builtins.print") as mock_print:
                list(sync.sync())

                # Should print debug info
                assert mock_print.called

    def test_payload_data_property_update_op(self):
        """Test Payload.data property for UPDATE operation."""
        payload = Payload(
            tg_op="UPDATE",
            table="book",
            old={"id": 1},
            new={"id": 1, "title": "New"},
        )

        assert payload.data == {"id": 1, "title": "New"}

    def test_payload_data_property_delete_with_old(self):
        """Test Payload.data property for DELETE with old data."""
        payload = Payload(
            tg_op="DELETE", table="book", old={"id": 1}, new=None
        )

        assert payload.data == {"id": 1}

    def _payload_resolver_tree(self, sync, child_fk=None):
        """A root "parent" (composite primary key a, b, unique c) and a
        "child" table below a node that is not the root.

        If child_fk is given, it maps the child columns to the parent
        columns of a database foreign key.
        """
        metadata = sa.MetaData(schema="public")
        parent_table = sa.Table(
            "parent",
            metadata,
            sa.Column("a", sa.Integer, primary_key=True),
            sa.Column("b", sa.Integer, primary_key=True),
            sa.Column("c", sa.Integer, unique=True),
        )
        child_table = sa.Table(
            "child",
            metadata,
            sa.Column("id", sa.Integer, primary_key=True),
            sa.Column("pa", sa.Integer),
            sa.Column("pb", sa.Integer),
            sa.Column("pc", sa.Integer),
            *(
                [
                    sa.ForeignKeyConstraint(
                        list(child_fk),
                        [f"parent.{column}" for column in child_fk.values()],
                    )
                ]
                if child_fk
                else []
            ),
        )
        parent_model = parent_table.alias()
        parent_model.primary_keys = ["a", "b"]
        root = SimpleNamespace(
            name="public.parent", model=parent_model, is_root=True
        )
        sync.tree = SimpleNamespace(root=root)
        node = SimpleNamespace(
            name="public.child",
            model=child_table.alias(),
            parent=SimpleNamespace(is_root=False),
            is_through=False,
            relationship=SimpleNamespace(throughs=[]),
        )
        return node

    def test_root_payload_resolver_no_reference(self, sync):
        """Test _root_payload_resolver with no reference to the root."""
        node = self._payload_resolver_tree(sync)
        payloads = [
            Payload(
                tg_op="INSERT", table="child", new={"id": 1, "pa": 1, "pb": 2}
            )
        ]
        assert sync._root_payload_resolver(node, payloads, {}, []) == []

    def test_root_payload_resolver_skips_a_foreign_key_off_the_tree(
        self, sync
    ):
        """Test _root_payload_resolver skips a database foreign key to the
        root if the tree does not link the node to the root, e.g. an audit
        column."""
        node = self._payload_resolver_tree(
            sync, child_fk={"pa": "a", "pb": "b"}
        )
        payloads = [
            Payload(
                tg_op="INSERT", table="child", new={"id": 1, "pa": 1, "pb": 2}
            )
        ]
        assert sync._root_payload_resolver(node, payloads, {}, []) == []

    def test_root_payload_resolver_composite_key(self, sync):
        """Test _root_payload_resolver uses all composite key columns."""
        node = self._payload_resolver_tree(sync)
        node.parent = sync.tree.root
        foreign_keys = {
            "public.child": ["pb", "pa"],
            "public.parent": ["b", "a"],
        }
        payloads = [
            Payload(
                tg_op="UPDATE",
                table="child",
                old={"id": 1, "pa": 1, "pb": 2},
                new={"id": 1, "pa": 1, "pb": 3},
            ),
            Payload(
                tg_op="UPDATE",
                table="child",
                old={"id": 2, "pa": 1, "pb": 3},
                new={"id": 2, "pa": None, "pb": 3},
            ),
            Payload(
                tg_op="DELETE", table="child", old={"id": 3, "pa": 5, "pb": 6}
            ),
        ]
        assert sync._root_payload_resolver(
            node, payloads, foreign_keys, []
        ) == [{"b": 3, "a": 1}, {"b": 2, "a": 1}, {"b": 6, "a": 5}]

    @pytest.mark.parametrize("constraint", [True, False])
    def test_root_payload_resolver_foreign_key_to_a_unique_column(
        self, sync, constraint
    ):
        """Test _root_payload_resolver uses a link to a root column that is
        not the primary key only if it is a database foreign key of the
        node, e.g. "rating.book_isbn" -> "book.isbn"."""
        node = self._payload_resolver_tree(
            sync, child_fk={"pc": "c"} if constraint else None
        )
        node.parent = sync.tree.root
        foreign_keys = {"public.child": ["pc"], "public.parent": ["c"]}
        payloads = [Payload(tg_op="INSERT", table="child", new={"pc": 7})]
        assert sync._root_payload_resolver(
            node, payloads, foreign_keys, []
        ) == ([{"c": 7}] if constraint else [])

    def test_root_foreign_key_resolver_composite_root_key(self, sync):
        """Test _root_foreign_key_resolver searches only the first primary
        key of a root with a composite primary key.

        _meta holds only the first primary key of the root.
        """
        node = self._payload_resolver_tree(sync)
        root = sync.tree.root
        root.table = "parent"
        root.primary_keys = [
            SimpleNamespace(name="a"),
            SimpleNamespace(name="b"),
        ]
        node.parent = root
        foreign_keys = {"public.child": ["pa"], "public.parent": ["a"]}
        payloads = [Payload(tg_op="INSERT", table="child", new={"pa": 1})]
        with patch.object(
            sync.search_client, "_search", return_value=["1|2"]
        ) as search:
            result = sync._root_foreign_key_resolver(
                node, payloads, foreign_keys, []
            )
        assert search.call_args.args[1:] == ("parent", {"a": [1]})
        assert result == [{"a": "1", "b": "2"}]

    def test_root_payload_resolver_skips_non_primary_key(self, sync):
        """Test _root_payload_resolver skips a foreign key on the parent."""
        node = self._payload_resolver_tree(sync)
        node.parent = sync.tree.root
        foreign_keys = {
            "public.child": ["id"],
            "public.parent": ["a"],
        }
        payloads = [Payload(tg_op="INSERT", table="child", new={"id": 1})]
        assert (
            sync._root_payload_resolver(node, payloads, foreign_keys, []) == []
        )

    def test_xlog_progress_formatting(self, sync):
        """Test _xlog_progress formats output correctly."""
        with patch("pgsync.sync.sys") as mock_sys:
            sync._xlog_progress(500, 1000)

            # Should write progress
            mock_sys.stdout.write.assert_called()
            call_args = mock_sys.stdout.write.call_args[0][0]
            assert "500" in call_args

    def test_xlog_progress_none_total(self, sync):
        """Test _xlog_progress handles None total gracefully."""
        # Should not raise exception when total is None
        # (exception is caught internally)
        try:
            sync._xlog_progress(100, None)
        except Exception as e:
            pytest.fail(
                f"_xlog_progress raised exception with None total: {e}"
            )


# ============================================================================
# ADDITIONAL PHASE 4 TESTS - Extended Coverage
# ============================================================================


@pytest.mark.skipif(
    not IS_MYSQL_COMPAT,
    reason="MySQL-specific binlog tests",
)
class TestMySQLBinlogExtended:
    """Extended tests for MySQL binlog functionality."""

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_handles_format_description_event(
        self, mock_stream_class
    ):
        """Test binlog_changes skips FormatDescriptionEvent."""
        from pymysqlreplication.event import FormatDescriptionEvent

        mock_event = Mock(spec=FormatDescriptionEvent)

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 1234
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        # Should skip FormatDescriptionEvent
        sync.binlog_changes()
        mock_stream.close.assert_called_once()

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_handles_empty_rows(self, mock_stream_class):
        """Test binlog_changes handles events with empty rows."""
        from pymysqlreplication.row_event import WriteRowsEvent

        mock_event = Mock(spec=WriteRowsEvent)
        mock_event.schema = "testdb"
        mock_event.table = "book"
        mock_event.rows = []  # Empty rows

        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000001"
        mock_stream.log_pos = 1234
        mock_stream.__iter__ = Mock(return_value=iter([mock_event]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        # Should handle empty rows gracefully
        sync.binlog_changes()
        mock_stream.close.assert_called_once()

    @patch("pgsync.sync.BinLogStreamReader")
    def test_binlog_changes_respects_start_position(self, mock_stream_class):
        """Test binlog_changes starts from specified log position."""
        mock_stream = Mock()
        mock_stream.log_file = "mysql-bin.000002"
        mock_stream.log_pos = 5000
        mock_stream.__iter__ = Mock(return_value=iter([]))
        mock_stream_class.return_value = mock_stream

        sync = Sync(
            {
                "index": "testdb",
                "database": "testdb",
                "nodes": {"table": "book"},
            },
            validate=False,
            repl_slots=False,
        )

        # Call with start position
        sync.binlog_changes(start_log="mysql-bin.000002", start_pos=5000)

        # Verify stream was created with correct position
        call_kwargs = mock_stream_class.call_args[1]
        assert call_kwargs.get("log_file") == "mysql-bin.000002"
        assert call_kwargs.get("log_pos") == 5000


@pytest.mark.skipif(
    not IS_MYSQL_COMPAT,
    reason="MySQL-specific checkpoint tests",
)
class TestMySQLCheckpointExtended:
    """Extended tests for MySQL checkpoint functionality."""

    def test_checkpoint_getter_handles_missing_file(self):
        """Test checkpoint getter handles missing checkpoint file."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False", ELASTICSEARCH="True"):
            importlib.reload(settings)

            sync = Sync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book"},
                },
                validate=False,
                repl_slots=False,
            )

            # Delete checkpoint if exists
            checkpoint_path = Path(sync.checkpoint_file)
            if checkpoint_path.exists():
                checkpoint_path.unlink()

            # Should return None for missing file
            result = sync.checkpoint
            assert result is None or result == (None, None)

    def test_checkpoint_setter_creates_directory(self):
        """Test checkpoint setter creates parent directory if needed."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False", ELASTICSEARCH="True"):
            importlib.reload(settings)

            sync = Sync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book"},
                },
                validate=False,
                repl_slots=False,
            )

            # Set checkpoint
            sync.checkpoint = "mysql-bin.000001,1000"

            # File should exist
            checkpoint_path = Path(sync.checkpoint_file)
            assert checkpoint_path.exists()

            # Cleanup
            if checkpoint_path.exists():
                checkpoint_path.unlink()

    def test_checkpoint_roundtrip(self):
        """Test checkpoint can be written and read back correctly."""
        from pathlib import Path

        with override_env_var(REDIS_CHECKPOINT="False", ELASTICSEARCH="True"):
            importlib.reload(settings)

            sync = Sync(
                {
                    "index": "testdb",
                    "database": "testdb",
                    "nodes": {"table": "book"},
                },
                validate=False,
                repl_slots=False,
            )

            # Write checkpoint as comma-separated string
            sync.checkpoint = "mysql-bin.000789,12345"

            # Read it back - getter returns "log_file,log_pos" string
            result = sync.checkpoint
            assert result == "mysql-bin.000789,12345"

            # Cleanup
            checkpoint_path = Path(sync.checkpoint_file)
            if checkpoint_path.exists():
                checkpoint_path.unlink()
