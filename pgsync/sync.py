"""Sync module."""

import asyncio
import contextlib
import json
import logging
import os
import pprint
import re
import select
import sys
import threading
import time
import typing as t
from collections import defaultdict
from itertools import groupby
from pathlib import Path

import click
import pymysql
import sqlalchemy as sa
import sqlparse
from psycopg2 import OperationalError
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.bitmap import BitGet
from pymysqlreplication.event import FormatDescriptionEvent, RotateEvent
from pymysqlreplication.row_event import (
    DeleteRowsEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)
from redis.exceptions import ConnectionError

from pgsync.base import pg_logical_repl_conn
from pgsync.settings import IS_MYSQL_COMPAT

from . import __version__
from . import monitor as monitor_view
from . import settings
from .base import (
    Base,
    epoch_extended_xid,
    int_to_lsn,
    interruptible_queries,
    lsn_to_int,
    Payload,
)
from .constants import (
    DELETE,
    INSERT,
    JSONB_OPERATORS,
    MATERIALIZED_VIEW,
    MATERIALIZED_VIEW_COLUMNS,
    META,
    PRIMARY_KEY_DELIMITER,
    TG_OPS,
    TRUNCATE,
    UPDATE,
)
from .exc import (
    ForeignKeyError,
    InvalidSchemaError,
    InvalidTGOPError,
    PrimaryKeyNotFoundError,
    RDSError,
    ReplicationSlotError,
    SchemaError,
)
from .node import Node, Tree
from .plugin import Plugins
from .querybuilder import QueryBuilder
from .redisqueue import RedisQueue
from .search_client import SearchClient
from .singleton import Singleton
from .transform import Transform
from .utils import (
    chunks,
    compiled_query,
    config_loader,
    exception,
    format_number,
    MutuallyExclusiveOption,
    remap_unknown,
    show_settings,
    threaded,
    Timer,
    unique_filters,
    validate_config,
)

TX_BOUNDARY_RE = re.compile(r"^(BEGIN|COMMIT)\s+(\d+)", re.IGNORECASE)
# Logical decoding messages emitted via pg_logical_emit_message (e.g. CDC
# heartbeats from tools like Datastream). These are non-DML records and must
# be ignored rather than parsed as row changes. The transactional flag tells
# us whether the message is wrapped in a BEGIN/COMMIT (transactional: 1) or
# emitted standalone (transactional: 0); standalone messages have no COMMIT to
# ACK their LSN, so we must acknowledge them explicitly.
LOGICAL_MSG_RE = re.compile(
    r"^message:(?:\s+transactional:\s+(?P<transactional>[01]))?\s",
    re.IGNORECASE,
)


logger = logging.getLogger(__name__)


class Sync(Base, metaclass=Singleton):
    """Main application class for Sync."""

    def __init__(
        self,
        doc: dict,
        *,
        verbose: bool = False,
        validate: bool = True,
        repl_slots: bool = True,
        polling: bool = False,
        num_workers: int = 1,
        producer: bool = True,
        consumer: bool = True,
        bootstrap: bool = False,
        wal: bool = False,
        **kwargs,
    ) -> None:
        """Constructor."""
        self.index: str = doc.get("index") or doc["database"]
        self.pipeline: str = doc.get("pipeline")
        self.plugins: list = doc.get("plugins", [])
        self.nodes: dict = doc.get("nodes", {})
        self.setting: dict = doc.get("setting")
        self.mapping: dict = doc.get("mapping")
        self.mappings: dict = doc.get("mappings")
        self.routing: str = doc.get("routing")
        super().__init__(
            doc.get("database", self.index), verbose=verbose, **kwargs
        )
        self.search_client: SearchClient = self.make_search_client()
        self.__name: str = re.sub(
            "[^0-9a-zA-Z_]+", "", f"{self.database.lower()}_{self.index}"
        )
        self._checkpoint: t.Optional[t.Union[str, int]] = None
        self._plugins: Plugins = None
        self._truncate: bool = False
        # tables where a root path query failed (warn one time only)
        self._root_query_errors: t.Set[str] = set()
        self.producer: bool = producer
        self.consumer: bool = consumer
        self.num_workers: int = num_workers
        # Redis not required in wal or polling mode
        self._redis: t.Optional[RedisQueue] = None
        self.tree: Tree = Tree(
            self.models, nodes=self.nodes, database=doc["database"]
        )

        if bootstrap:
            self.setup(polling=polling, wal=wal)

        if validate:
            self.validate(repl_slots=repl_slots, polling=polling)
            self.create_setting()

        if self.plugins:
            self._plugins: Plugins = Plugins("plugins", self.plugins)

        self.query_builder: QueryBuilder = QueryBuilder(verbose=verbose)
        self.count: dict = dict(xlog=0, db=0, redis=0)
        # the last keyvalue status line: (time, fields)
        self._status_line: t.Tuple[float, dict] = (0.0, {})
        # the last status tick: (time, events), for the rate
        self._status_tick: t.Tuple[float, int] = (time.monotonic(), 0)
        self.tasks: t.List[asyncio.Task] = []
        self.lock: threading.Lock = threading.Lock()
        # holds Payload objects across multiple consume() calls
        self._buffer: list["Payload"] = []
        # WAL mode: let Ctrl+C cancel a query, once the stream has started
        self._interruptible_after_start: bool = False
        # graceful shutdown: background workers loop until this is set, and
        # stop() joins them. Never set unless stop() is called, so the default
        # daemon lifecycle (workers run until the process is killed) is unchanged.
        self._stop_event: threading.Event = threading.Event()
        self._workers: t.List[threading.Thread] = []

    @property
    def slot_name(self) -> str:
        """Return the replication slot name."""
        return self.__name

    @property
    def checkpoint_file(self) -> str:
        return os.path.join(settings.CHECKPOINT_PATH, f".{self.__name}")

    @property
    def redis(self) -> t.Optional[RedisQueue]:
        """Return the Redis queue instance."""
        if self._redis is None:
            try:
                self._redis = RedisQueue(self.__name)
            except Exception:
                pass
        return self._redis

    def validate(self, repl_slots: bool = True, polling: bool = False) -> None:
        """Perform all validation right away."""

        # ensure v2 compatible schema
        if not isinstance(self.nodes, dict):
            raise SchemaError(
                "Incompatible schema. Please run v2 schema migration"
            )

        self.connect()

        if self.index is None:
            raise ValueError("Index is missing for doc")

        # replication slot not needed in polling or mysql
        if not self.is_mysql_compat and not polling:
            max_replication_slots: t.Optional[str] = self.pg_settings(
                "max_replication_slots"
            )
            try:
                if int(max_replication_slots) < 1:
                    raise TypeError
            except TypeError:
                raise RuntimeError(
                    "Ensure there is at least one replication slot defined "
                    "by setting max_replication_slots = 1"
                )

            wal_level: t.Optional[str] = self.pg_settings("wal_level")
            if not wal_level or wal_level.lower() != "logical":
                raise RuntimeError(
                    "Enable logical decoding by setting wal_level = logical"
                )

            self._can_create_replication_slot("_tmp_")

            rds_logical_replication: t.Optional[str] = self.pg_settings(
                "rds.logical_replication"
            )
            if (
                rds_logical_replication
                and rds_logical_replication.lower() == "off"
            ):
                raise RDSError("rds.logical_replication is not enabled")

            # ensure we have run bootstrap and the replication slot exists
            if repl_slots and not self.replication_slots(self.__name):
                raise RuntimeError(
                    f'Replication slot "{self.__name}" does not exist.\n'
                    f'Make sure you have run the "bootstrap" command.'
                )

        if settings.REDIS_CHECKPOINT:
            # ensure Redis is reachable
            try:
                self.redis.ping()
            except ConnectionError:
                raise

        else:
            # ensure the checkpoint dirpath is valid
            if not Path(settings.CHECKPOINT_PATH).exists():
                raise RuntimeError(
                    f"Ensure the checkpoint directory exists "
                    f'"{settings.CHECKPOINT_PATH}" and is readable.'
                )

            if not os.access(settings.CHECKPOINT_PATH, os.W_OK | os.R_OK):
                raise RuntimeError(
                    f'Ensure the checkpoint directory "{settings.CHECKPOINT_PATH}"'
                    f" is read/writable"
                )

        if settings.SHOW_TREE:
            self.tree.display(index=self.index)

        for node in self.tree.traverse_breadth_first():
            # ensure internal materialized view compatibility
            if MATERIALIZED_VIEW in self._materialized_views(node.schema):
                if set(MATERIALIZED_VIEW_COLUMNS) != set(
                    self.columns(node.schema, MATERIALIZED_VIEW)
                ):
                    raise RuntimeError(
                        f"Required materialized view columns not present on "
                        f"{MATERIALIZED_VIEW}. Please re-run bootstrap."
                    )

            if node.schema not in self.schemas:
                raise InvalidSchemaError(
                    f"Unknown schema name(s): {node.schema}"
                )

            # ensure all base tables have at least one primary_key
            for table in node.base_tables:
                model: sa.sql.Alias = self.models(table, node.schema)
                if not model.primary_keys:
                    raise PrimaryKeyNotFoundError(
                        f"No primary key(s) for base table: {table}"
                    )

    def analyze(self) -> None:
        for node in self.tree.traverse_breadth_first():
            if node.is_root:
                continue

            primary_keys: list = [
                str(primary_key.name) for primary_key in node.primary_keys
            ]

            foreign_keys: dict
            if node.relationship.throughs:
                through: Node = node.relationship.throughs[0]
                foreign_keys = self.query_builder.get_foreign_keys(
                    node,
                    through,
                )
            else:
                foreign_keys = self.query_builder.get_foreign_keys(
                    node.parent,
                    node,
                )

            columns: list
            for index in self.indices(node.table, node.schema):
                columns = foreign_keys.get(node.name, [])
                if set(columns).issubset(index.get("column_names", [])) or set(
                    columns
                ).issubset(primary_keys):
                    sys.stdout.write(
                        f'Found index "{index.get("name")}" for table '
                        f'"{node.table}" for columns: {columns}: OK \n'
                    )
                    break
            else:
                columns = foreign_keys.get(node.name, [])
                sys.stdout.write(
                    f'Missing index on table "{node.table}" for columns: '
                    f"{columns}\n"
                )
                query: str = sqlparse.format(
                    f'CREATE INDEX idx_{node.table}_{"_".join(columns)} ON '
                    f'{node.table} ({", ".join(columns)})',
                    reindent=True,
                    keyword_case="upper",
                )
                sys.stdout.write(f'Create one with: "\033[4m{query}\033[0m"\n')
                sys.stdout.write("-" * 80)
                sys.stdout.write("\n")
                sys.stdout.flush()

    def make_search_client(self) -> SearchClient:
        """Return the search-engine client.

        Override in a subclass to supply a customised client (e.g. one that
        wraps ``bulk``), instead of the default ``SearchClient``.
        """
        return SearchClient()

    def extra_setting(self) -> dict:
        """Hook: extra index settings a subclass contributes (merged in)."""
        return {}

    def extra_mapping(self) -> dict:
        """Hook: extra mapping properties a subclass contributes (merged in)."""
        return {}

    def create_setting(self) -> None:
        """Create Elasticsearch/OpenSearch setting and mapping if required."""
        setting: dict = {
            **(self.setting or {}),
            **self.extra_setting(),
        } or None
        extra_mapping: dict = self.extra_mapping()
        mapping = (
            {**(self.mapping or {}), **extra_mapping}
            if extra_mapping
            else self.mapping
        )
        self.search_client._create_setting(
            self.index,
            self.tree,
            setting=setting,
            mapping=mapping,
            mappings=self.mappings,
            routing=self.routing,
        )

    def setup(
        self, no_create: bool = False, polling: bool = False, wal: bool = False
    ) -> None:
        """Create the database triggers and replication slot.
        Generally bootstrap should not require Redis as it is optional in certain cases.
        """
        if self.is_mysql_compat:
            raise NotImplementedError(
                "Setup is not supported for MySQL-family backend (MySQL or MariaDB)"
            )

        if_not_exists: bool = not no_create

        join_queries: bool = settings.JOIN_QUERIES

        with self.advisory_lock(
            self.database, max_retries=None, retry_interval=0.1
        ):
            if if_not_exists:

                self.teardown(drop_view=False, polling=polling, wal=wal)

            if not polling and not wal:
                for schema in self.schemas:
                    if schema not in self.tree.schemas:
                        logger.warning(
                            f"Schema '{schema}' not found in node definitions. Skipping..."
                        )
                        continue

                    # TODO: move if_not_exists to the function
                    if if_not_exists or not self.function_exists(schema):

                        self.create_function(schema)

                    tables: t.Set = set()
                    # tables with user defined foreign keys
                    user_defined_fkey_tables: dict = {}
                    node_columns: dict = {}

                    for node in self.tree.traverse_breadth_first():
                        if node.schema != schema:
                            continue
                        tables |= set(
                            [
                                through.table
                                for through in node.relationship.throughs
                            ]
                        )
                        tables |= set([node.table])
                        # we also need to bootstrap the base tables
                        tables |= set(node.base_tables)
                        node_columns[node.table] = set(
                            [
                                re.split(
                                    rf"\s*({'|'.join(re.escape(op) for op in JSONB_OPERATORS)})\s*",
                                    c,
                                    maxsplit=1,
                                )[0]
                                for c in node.column_names
                            ]
                        )
                        # we want to get both the parent and the child keys here
                        # even though only one of them is the foreign_key.
                        # this is because we define both in the schema but
                        # do not specify which table is the foreign key.
                        columns: list = []
                        if node.relationship.foreign_key.parent:
                            columns.extend(
                                node.relationship.foreign_key.parent
                            )
                        if node.relationship.foreign_key.child:
                            columns.extend(node.relationship.foreign_key.child)
                        if columns:
                            user_defined_fkey_tables.setdefault(
                                node.table, set()
                            )
                            user_defined_fkey_tables[node.table] |= set(
                                columns
                            )
                    if tables:
                        if if_not_exists or not self.view_exists(
                            MATERIALIZED_VIEW, schema
                        ):
                            self.create_view(
                                self.index,
                                schema,
                                tables,
                                user_defined_fkey_tables,
                                node_columns,
                            )

                        self.create_triggers(
                            schema,
                            tables=tables,
                            join_queries=join_queries,
                            if_not_exists=if_not_exists,
                        )

            if not polling:
                if if_not_exists or not self.replication_slots(self.__name):

                    self.create_replication_slot(self.__name)

    def teardown(
        self,
        drop_view: bool = True,
        polling: bool = False,
        wal: bool = False,
    ) -> None:
        """Drop the database triggers and replication slot."""
        if self.is_mysql_compat:
            raise NotImplementedError(
                "Teardown is not supported for MySQL-family backend (MySQL or MariaDB)"
            )

        join_queries: bool = settings.JOIN_QUERIES

        with self.advisory_lock(
            self.database, max_retries=None, retry_interval=0.1
        ):
            try:
                os.unlink(self.checkpoint_file)
            except (OSError, FileNotFoundError):
                logger.warning(
                    f"Checkpoint file not found: {self.checkpoint_file}"
                )

            if not wal and not settings.REDIS_CHECKPOINT:
                try:
                    if self.redis is None:
                        raise RuntimeError("Redis is not configured.")
                    self.redis.delete()
                except Exception as e:
                    logger.warning(
                        f"Could not clear Redis checkpoint queue: {e}"
                    )

            if not polling and not wal:
                for schema in self.schemas:
                    if schema not in self.tree.schemas:
                        logger.warning(
                            f"Schema '{schema}' not found in node definitions. Skipping..."
                        )
                        continue

                    tables: t.Set = set()
                    for node in self.tree.traverse_breadth_first():
                        tables |= set(
                            [
                                through.table
                                for through in node.relationship.throughs
                            ]
                        )
                        tables |= set([node.table])
                        # we also need to teardown the base tables
                        tables |= set(node.base_tables)
                    self.drop_triggers(
                        schema=schema, tables=tables, join_queries=join_queries
                    )
                    if drop_view:
                        self.drop_view(schema)
                        self.drop_function(schema)

            if not polling:
                self.drop_replication_slot(self.__name)

    def get_doc_id(self, primary_keys: t.List[str], table: str) -> str:
        """
        Get the Elasticsearch/OpenSearch doc id from the primary keys.
        """  # noqa D200
        if not primary_keys:
            raise PrimaryKeyNotFoundError(
                f"No primary key found on table: {table}"
            )
        return f"{PRIMARY_KEY_DELIMITER}".join(map(str, primary_keys))

    def log_xlog_progress(
        self, current: int, total: int, bar_length: int = 100
    ) -> None:
        """
        Render a single-line, in-place progress update for WAL streaming.
        """
        if monitor_view.progress(self, current, total):
            return
        # prevent division by zero
        percent: float = (current / total * 100) if total else 0.0
        filled: int = int(bar_length * current // total) if total else 0
        bar: str = "=" * filled + "-" * (bar_length - filled)
        timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
        sys.stdout.write(
            f"\r{timestamp} WAL {self.database}:{self.index} "
            f"[{bar}] {format_number(current):>12}/{format_number(total):<12} ({percent:6.2f}%)"
        )
        sys.stdout.flush()

    def logical_slot_changes(
        self,
        txmin: t.Optional[int] = None,
        txmax: t.Optional[int] = None,
        upto_lsn: t.Optional[str] = None,
        logical_slot_chunk_size: t.Optional[int] = None,
        checkpoint: t.Optional[int] = None,
    ) -> None:
        """
        Index every change in the slot up to upto_lsn, in bounded WAL
        ranges, and advance the slot after each range.

        A read of the slot (PG_LOGICAL_SLOT_PEEK_CHANGES) writes its whole
        decoded result to temp files before it returns a row, so LIMIT and
        OFFSET do not limit the disk, and each page decodes everything
        again. So each read covers a WAL range instead, through one
        server side cursor in pages of logical_slot_chunk_size rows. After
        a range is indexed, the slot is advanced to its end: a crash then
        repeats at most one range (at least once), never loses a change.

        A read decodes from restart_lsn, which stays at the start of the
        oldest open transaction (and moves only about every 15 s). So a
        range is at least the WAL from restart_lsn to the slot, up to 8 times
        LOGICAL_SLOT_CHUNK_BYTES: a large bulk insert is then not decoded
        again for each range. A transaction is always decoded whole, so
        one very large transaction can need more temp disk than a range.
        Rarely, one transaction comes out in two ranges, back to back,
        which is harmless.

        txmin/txmax do not filter the slot. txmin is unused (kept for the
        callers). txmax is only a fallback for the transaction id
        checkpoint, when checkpoint is not given.

        Consecutive rows with the same (tg_op, table) are indexed as one
        bulk group, e.g. 3 INSERT, then 2 DELETE, then 2 INSERT give 3
        groups, in that order.
        """
        limit: int = (
            logical_slot_chunk_size or settings.LOGICAL_SLOT_CHUNK_SIZE
        )
        chunk_bytes: int = max(1, settings.LOGICAL_SLOT_CHUNK_BYTES)
        # hold one advisory lock across all ranges: with a lock per call a
        # competing consumer (the slot cleanup thread or another process)
        # could advance the slot past changes that are not indexed yet.
        with self.advisory_lock(
            self.__name, max_retries=None, retry_interval=0.1
        ):
            # never past the flush position: decoding stops there, but the
            # advance would not, and could discard a commit not yet read
            flush_lsn: str = self.current_wal_flush_lsn
            if upto_lsn is None or lsn_to_int(upto_lsn) > lsn_to_int(
                flush_lsn
            ):
                upto_lsn = flush_lsn
            end: int = lsn_to_int(upto_lsn)
            first: t.Optional[int] = None
            last: int = -1
            while True:
                lsns = self.replication_slot_lsns(self.__name)
                if lsns is None:
                    raise ReplicationSlotError(
                        f'Replication slot "{self.__name}" not found'
                    )
                restart: int = lsn_to_int(lsns[0] or lsns[1])
                position: int = lsn_to_int(lsns[1])
                if position >= end:
                    break
                if position <= last:
                    raise ReplicationSlotError(
                        f'Replication slot "{self.__name}" did not advance'
                    )
                last = position
                if first is None:
                    first = position
                step: int = min(
                    max(chunk_bytes, position - restart), 8 * chunk_bytes
                )
                bound_lsn: str = int_to_lsn(min(position + step, end))

                for raw in self.logical_slot_stream_changes(
                    self.__name, upto_lsn=bound_lsn, chunk_size=limit
                ):
                    # parse and filter out BEGIN/COMMIT and unwanted schemas
                    payloads: t.List[Payload] = []
                    for row in raw:
                        if TX_BOUNDARY_RE.match(
                            row.data
                        ) or LOGICAL_MSG_RE.match(row.data):
                            continue
                        try:
                            payload: Payload = self.parse_logical_slot(
                                row.data
                            )
                        except Exception:
                            logger.exception(f"Error parsing row: {row.data}")
                            raise
                        if payload.schema in self.tree.schemas:
                            payloads.append(payload)

                    # bulk index each consecutive run of (tg_op, table)
                    for (op, tbl), run in groupby(
                        payloads,
                        key=lambda payload: (payload.tg_op, payload.table),
                    ):
                        batch: list = list(run)
                        logger.debug(f"op: {op} tbl {tbl} - {len(batch)}")
                        self.search_client.bulk(
                            self.index, self._payloads(batch)
                        )
                        self.count["xlog"] += len(batch)

                # the range is indexed: discard it
                self.replication_slot_advance(self.__name, bound_lsn)
                self._xlog_progress(lsn_to_int(bound_lsn) - first, end - first)
        # prefer the snapshot xmin of the caller: checkpointing at
        # txmax would skip transactions that were still in progress
        # during this pull and commit later
        self.checkpoint = checkpoint or txmax or self.txid_current

    def _xlog_progress(self, current: int, total: t.Optional[int]) -> None:
        try:
            self.log_xlog_progress(current, total, bar_length=30)
        except Exception:
            pass

    def binlog_changes(
        self,
        start_log: t.Optional[str] = None,
        start_pos: t.Optional[int] = None,
        server_id: int = 9991,
        binlog_chunk_size: t.Optional[int] = None,
        blocking: bool = False,
    ) -> None:
        """Stream MySQL/MariaDB row events and process."""
        limit: int = binlog_chunk_size or settings.LOGICAL_SLOT_CHUNK_SIZE
        allowed_schemas: t.Set = {
            s.lower() for s in (getattr(self.tree, "schemas", []) or [])
        }

        # Detect MariaDB from SQLAlchemy engine
        auto_position: t.Optional[str] = None
        with self.engine.connect() as conn:
            is_mariadb: bool = getattr(conn.dialect, "is_mariadb", False)
            if is_mariadb and start_log:
                # mysql-replication ignores log_file and log_pos on MariaDB
                # and reads from the start of the binlog. Resume from the
                # GTID position of the checkpoint instead.
                try:
                    auto_position = conn.execute(
                        sa.text("SELECT BINLOG_GTID_POS(:log_file, :log_pos)"),
                        {
                            "log_file": start_log,
                            "log_pos": int(start_pos or 4),
                        },
                    ).scalar()
                except sa.exc.DBAPIError as e:
                    # e.g. no binary log, or no privilege. Keep the old
                    # behavior and read from the start of the binlog.
                    logger.warning(
                        f"Cannot get the GTID position for binlog "
                        f"{start_log}, position {start_pos}: {e.orig}. "
                        f"Reading from the start of the binlog."
                    )
                else:
                    if auto_position is None:
                        # e.g. a purged binlog file
                        logger.warning(
                            f"No GTID position for binlog {start_log}, "
                            f"position {start_pos}. Reading from the start "
                            f"of the binlog."
                        )
                # an empty position (no GTID yet) also reads from the start
                auto_position = auto_position or None

        def _conn_settings_from_engine(engine: sa.Engine) -> dict:
            url: sa.engine.URL = engine.url
            return {
                "host": url.host,
                "port": int(url.port),
                "user": url.username,
                "passwd": url.password or "",
                "charset": "utf8mb4",
                "autocommit": True,
            }

        def _in_image(
            values: t.Optional[dict], bitmap: t.Any
        ) -> t.Optional[dict]:
            """
            Remove the columns that are not in the row image.

            With binlog_row_image MINIMAL or NOBLOB, an image holds only
            some columns, and mysql-replication gives the others as None.
            A FULL image holds all the columns. The values are in column
            order, the same as the bits of the bitmap.
            """
            if not values or bitmap is None:
                return values
            return {
                key: value
                for i, (key, value) in enumerate(values.items())
                if BitGet(bitmap, i)
            }

        base: dict = _conn_settings_from_engine(self.engine)
        connection_settings: dict = dict(base)  # replication socket
        ctl_connection_settings: dict = dict(base)
        ctl_connection_settings["cursorclass"] = (
            pymysql.cursors.Cursor
        )  # tuple rows

        stream: BinLogStreamReader = BinLogStreamReader(
            connection_settings=connection_settings,
            ctl_connection_settings=ctl_connection_settings,  # separate control socket w/ tuple cursor
            server_id=server_id,
            is_mariadb=is_mariadb,
            auto_position=auto_position,  # MariaDB only, see above
            log_file=start_log,  # None => server current file
            log_pos=int(start_pos or 4),  # must be the "next event" position
            resume_stream=True,
            blocking=blocking,
            only_events=[
                FormatDescriptionEvent,
                RotateEvent,
                WriteRowsEvent,
                UpdateRowsEvent,
                DeleteRowsEvent,
            ],
            freeze_schema=False,
        )

        current: int = 0
        total: t.Optional[int] = None
        batch: list = []
        last_key: t.Optional[tuple[str, str]] = None
        batch_limit: int = limit

        # Single-save checkpoint snapshot
        save_file: t.Optional[str] = start_log
        save_pos: int = int(start_pos or 4)

        try:
            for event in stream:
                # Snapshot the stream cursor FIRST so skips still advance checkpoint
                if getattr(stream, "log_file", None):
                    save_file = stream.log_file
                if getattr(stream, "log_pos", None):
                    save_pos = int(stream.log_pos)

                # Handle rotation immediately
                if isinstance(event, RotateEvent):
                    next_binlog = event.next_binlog
                    save_file = (
                        next_binlog.decode()
                        if isinstance(next_binlog, (bytes, bytearray))
                        else next_binlog
                    )
                    save_pos = int(getattr(event, "position", 4) or 4)
                    continue

                schema: str = (getattr(event, "schema", "") or "").lower()
                table: str = (getattr(event, "table", "") or "").lower()
                if allowed_schemas and schema not in allowed_schemas:
                    continue

                # Build payloads
                # the columns in the row images: the before image (or the
                # only image), and the after image of an update
                bitmap: t.Any = getattr(event, "columns_present_bitmap", None)
                bitmap2: t.Any = getattr(
                    event, "columns_present_bitmap2", None
                )
                if isinstance(event, WriteRowsEvent):
                    for row in event.rows:
                        payload = Payload(
                            schema=schema,
                            table=table,
                            tg_op="INSERT",
                            new=remap_unknown(
                                self.engine,
                                schema,
                                table,
                                _in_image(row.get("values"), bitmap),
                            ),
                        )
                        key: tuple[str, str] = (payload.tg_op, payload.table)
                        if last_key is None or key == last_key:
                            batch.append(payload)
                        else:
                            self._flush_batch(last_key, batch)
                            batch = [payload]
                        last_key = key
                        current += 1
                        self._xlog_progress(current, total)

                elif isinstance(event, UpdateRowsEvent):
                    for row in event.rows:
                        before: t.Optional[dict] = _in_image(
                            row.get("before_values"), bitmap
                        )
                        after: t.Optional[dict] = _in_image(
                            row.get("after_values"), bitmap2
                        )
                        if after:
                            # a column that is not in the after image did
                            # not change, e.g. the primary key with MINIMAL
                            after = {**(before or {}), **after}
                        payload = Payload(
                            schema=schema,
                            table=table,
                            tg_op="UPDATE",
                            old=remap_unknown(
                                self.engine, schema, table, before
                            ),
                            new=remap_unknown(
                                self.engine, schema, table, after
                            ),
                        )
                        key = (payload.tg_op, payload.table)
                        if last_key is None or key == last_key:
                            batch.append(payload)
                        else:
                            self._flush_batch(last_key, batch)
                            batch = [payload]
                        last_key = key
                        current += 1
                        self._xlog_progress(current, total)

                elif isinstance(event, DeleteRowsEvent):
                    for row in event.rows:
                        payload = Payload(
                            schema=schema,
                            table=table,
                            tg_op="DELETE",
                            old=remap_unknown(
                                self.engine,
                                schema,
                                table,
                                _in_image(row.get("values"), bitmap),
                            ),
                        )
                        key = (payload.tg_op, payload.table)
                        if last_key is None or key == last_key:
                            batch.append(payload)
                        else:
                            self._flush_batch(last_key, batch)
                            batch = [payload]
                        last_key = key
                        current += 1
                        self._xlog_progress(current, total)

                if batch_limit and last_key and len(batch) >= batch_limit:
                    self._flush_batch(last_key, batch)
                    batch = []
                    last_key = None

        finally:
            if last_key and batch:
                self._flush_batch(last_key, batch)
            # Single checkpoint save using the stream’s authoritative cursor
            if getattr(stream, "log_file", None):
                save_file = stream.log_file
            if getattr(stream, "log_pos", None):
                save_pos = int(stream.log_pos)
            stream.close()
            if save_file:
                self.checkpoint = f"{save_file},{save_pos}"

    def _flush_batch(self, last_key: tuple[str, str], batch: list) -> None:
        if not batch:
            return
        self.search_client.bulk(self.index, self._payloads(batch))
        self.count["xlog"] = self.count.get("xlog", 0) + len(batch)

    def _root_primary_key_resolver(
        self,
        node: Node,
        payloads: t.Sequence[Payload],
        filters: list,
    ) -> list:
        """
        Batched resolver for rows identifiable by the node's primary key(s).

        - Accumulates distinct PK values across payloads
        - Greedily chunks so no per-field 'terms' list exceeds max_terms_count
        - Issues one search per chunk and de-dupes doc_ids
        """
        if not payloads:
            return filters

        pk_names = list(getattr(node.model, "primary_keys", []) or [])
        if not pk_names:
            return filters

        # Respect index.max_terms_count; allow override at self or search_client level
        max_terms = int(
            getattr(
                self,
                "max_terms_count",
                getattr(self.search_client, "max_terms_count", 65536),
            )
        )
        if max_terms <= 0:
            max_terms = 65536

        # Current chunk state: ordered unique values per PK
        current_vals = {pk: [] for pk in pk_names}
        current_seen = {pk: set() for pk in pk_names}
        seen_docs = set()

        def flush_chunk():
            """Execute search for the current chunk and reset buffers."""
            # Build fields only for PKs that have values in this chunk
            fields = {pk: vals for pk, vals in current_vals.items() if vals}
            if not fields:
                return

            for doc_id in self.search_client._search(
                self.index, node.table, fields
            ):
                if doc_id in seen_docs:
                    continue
                seen_docs.add(doc_id)

                parts = doc_id.split(PRIMARY_KEY_DELIMITER)
                # Map root PKs in order
                where = {}
                if len(parts) == len(self.tree.root.model.primary_keys):
                    for i, key in enumerate(self.tree.root.model.primary_keys):
                        where[key] = parts[i]
                    filters.append(where)
                else:
                    logger.warning(
                        f"Skipping malformed doc_id: {doc_id}. "
                        f"Expected {len(self.tree.root.model.primary_keys)} parts, got {len(parts)}"
                    )

            # reset chunk
            for pk in pk_names:
                current_vals[pk].clear()
                current_seen[pk].clear()

        for payload in payloads:
            data = getattr(payload, "data", {}) or {}
            if not isinstance(data, dict):
                continue

            # Collect PK values present in this payload
            pv = {}
            for pk in pk_names:
                if pk in data:
                    v = data[pk]
                    pv[pk] = v

            if not pv:
                continue

            # If adding this payload's PK values would overflow any terms list, flush first
            overflow = any(
                (v not in current_seen[pk])
                and (len(current_vals[pk]) + 1 > max_terms)
                for pk, v in pv.items()
            )
            if overflow:
                flush_chunk()

            # Add this payload's PK values to the current chunk (deduped per field)
            for pk, v in pv.items():
                if v not in current_seen[pk]:
                    current_seen[pk].add(v)
                    current_vals[pk].append(v)

        # Flush remaining
        flush_chunk()

        return filters

    def _root_foreign_key_resolver(
        self,
        node: Node,
        payloads: t.Sequence[Payload],
        foreign_keys: dict,
        filters: list,
    ) -> list:
        """
        Batched FK resolver with chunking to respect ES/OpenSearch terms limits.

        Applies only if the node holds the foreign key and the foreign key
        references the parent primary key(s), e.g. "rating.book_isbn" ->
        "book.isbn". Searches "_meta.<parent>.<parent pk>" with the foreign
        key values of the new and old rows, so a child that moves to a
        different parent also finds the new root. _root_primary_key_resolver
        covers the other shapes, e.g. a foreign key on the parent.

        Splits large value sets into chunks so that each field's terms list
        is <= max_terms_count (defaults to 65536).
        """
        # foreign_keys of a node with a through table holds the columns of
        # both hops. The parent of a through node is the child that it links.
        if (
            not payloads
            or not node.parent
            or node.is_through
            or node.relationship.throughs
        ):
            return filters

        child_columns: t.List[str] = foreign_keys.get(node.name, [])
        parent_columns: t.List[str] = foreign_keys.get(node.parent.name, [])
        parent_pks: t.List[str] = [
            key.name for key in node.parent.primary_keys
        ]
        if node.parent.is_root:
            # _meta only holds the first primary key of the root
            parent_pks = parent_pks[:1]
        if (
            not child_columns
            or len(child_columns) != len(parent_columns)
            or sorted(parent_columns) != sorted(parent_pks)
        ):
            return filters

        foreign_values: t.List[tuple] = self._payload_values(
            payloads, child_columns
        )
        if not foreign_values:
            return filters

        # Determine max terms per field (allow override from instance/search client).
        max_terms = int(
            getattr(
                self,
                "max_terms_count",
                getattr(self.search_client, "max_terms_count", 65536),
            )
        )
        if max_terms <= 0:
            max_terms = 65536  # sane fallback

        seen_docs = set()

        # map each parent key to the distinct values of its child column
        for chunk in chunks(foreign_values, max_terms):
            fields: t.Dict[str, list] = {
                column: list(dict.fromkeys(value[i] for value in chunk))
                for i, column in enumerate(parent_columns)
            }

            for doc_id in self.search_client._search(
                self.index, node.parent.table, fields
            ):
                if doc_id in seen_docs:
                    continue
                seen_docs.add(doc_id)

                parts = doc_id.split(PRIMARY_KEY_DELIMITER)
                # skip malformed doc_ids that don't match root PK arity
                if len(parts) != len(self.tree.root.model.primary_keys):
                    logger.warning(
                        f"Skipping malformed doc_id: {doc_id}. "
                        f"Expected {len(self.tree.root.model.primary_keys)} parts, got {len(parts)}"
                    )
                    continue

                where: dict = {}
                for i, key in enumerate(self.tree.root.model.primary_keys):
                    where[key] = parts[i]
                filters.append(where)

        return filters

    def _root_payload_resolver(
        self,
        node: Node,
        payloads: t.Sequence[Payload],
        foreign_keys: dict,
        filters: list,
    ) -> list:
        """
        Resolve root filters from the root key in the payload.

        The payload holds the root key if the tree links the node to the
        root directly:
        - the parent is the root, e.g. "rating.book_isbn" -> "book.isbn"
        - the node is a through table, and the child that it links is a
          child of the root, e.g. "book_author.book_isbn" -> "book.isbn"

        The link must pair the node columns with the root primary key(s),
        or be a database foreign key of the node. A different foreign key
        to the root, e.g. an audit column "created_by", is not used. The
        row that it references is not always the root of the change.

        The search resolvers see a document only after an index refresh.
        The root key in the payload needs no search. A composite key uses
        all of its columns. The new and old rows are read, so a row that
        moves to a different root finds the two roots.
        """
        # foreign_keys of a node with a through table holds the columns of
        # both hops
        if not payloads or not node.parent or node.relationship.throughs:
            return filters

        root: Node = self.tree.root
        if node.is_through:
            # the parent of a through node is the child that it links, so
            # use the foreign keys between the root and the through node
            if not (node.parent.parent and node.parent.parent.is_root):
                return filters
            try:
                foreign_keys = self.query_builder.get_foreign_keys(root, node)
            except (ForeignKeyError, sa.exc.NoReferenceError):
                return filters
        elif not node.parent.is_root:
            return filters

        columns: t.List[str] = foreign_keys.get(node.name, [])
        root_columns: t.List[str] = foreign_keys.get(root.name, [])
        if not columns or len(columns) != len(root_columns):
            return filters
        to_primary_key: bool = sorted(root_columns) == sorted(
            root.model.primary_keys
        )
        if not to_primary_key and (
            frozenset(zip(columns, root_columns))
            not in self._root_constraints(node)
        ):
            return filters

        for value in self._payload_values(payloads, columns):
            filters.append(dict(zip(root_columns, value)))

        return filters

    def _root_constraints(
        self, node: Node
    ) -> t.Set[t.FrozenSet[t.Tuple[str, str]]]:
        """
        Return the database foreign keys from the node to the root, each as
        a set of (node column, root column) pairs.
        """
        root_name: str = self.tree.root.name
        pairs: t.Set[t.FrozenSet[t.Tuple[str, str]]] = set()
        for constraint in {fk.constraint for fk in node.model.foreign_keys}:
            try:
                if str(constraint.referred_table) != root_name:
                    continue
                root_columns: t.List[str] = [
                    element.column.name for element in constraint.elements
                ]
            except sa.exc.NoReferenceError:
                # the referenced table is not in the reflected metadata,
                # e.g. a table in a different schema, so it is not the root
                continue
            pairs.add(frozenset(zip(constraint.column_keys, root_columns)))
        return pairs

    def _root_path_query(self, node: Node) -> t.Optional[sa.sql.Select]:
        """
        Select the root primary keys with a join from the node up to the root.

        Each hop joins on the foreign key columns between the two tables, so
        the join works on the two sides of a foreign key. A through table is
        a hop between the node and its parent.

        Returns None if the path cannot join:
        - a hop has no single set of paired foreign key columns
        - a table occurs two times in the path (Base.models keeps one alias
          for each table)
        - the joined columns of a hop have no index, e.g. a foreign key on
          the parent. Such a join scans the table for each change.
        """
        from_obj: sa.sql.FromClause = node.model
        tables: t.Set[str] = {node.name}
        child: Node = node
        while not child.is_root:
            previous: Node = child
            for hop in [*child.relationship.throughs, child.parent]:
                if hop.name in tables:
                    return None
                try:
                    foreign_keys: t.Dict[str, t.List[str]] = (
                        self.query_builder.get_foreign_keys(hop, previous)
                    )
                except (ForeignKeyError, sa.exc.NoReferenceError):
                    return None
                left: t.List[str] = foreign_keys.get(previous.name, [])
                right: t.List[str] = foreign_keys.get(hop.name, [])
                if not left or len(left) != len(right):
                    return None
                if not self._is_indexed(hop.model.original, right):
                    return None
                from_obj = from_obj.join(
                    hop.model,
                    sa.and_(
                        *[
                            previous.model.c[a] == hop.model.c[b]
                            for a, b in zip(left, right)
                        ]
                    ),
                )
                tables.add(hop.name)
                previous = hop
            child = child.parent

        root: Node = self.tree.root
        return (
            sa.select(*[root.model.c[key] for key in root.model.primary_keys])
            .select_from(from_obj)
            .distinct()
        )

    @staticmethod
    def _is_indexed(table: sa.Table, columns: t.List[str]) -> bool:
        """
        Return True if the columns are the first columns of the primary key,
        of a unique constraint, or of an index of the table, in any order.

        Only a btree or hash index counts. A partial index, an index with an
        expression, and a MySQL FULLTEXT or SPATIAL index do not count. The
        join cannot always use them.
        """
        candidates: t.List[t.List[sa.Column]] = [
            list(table.primary_key.columns)
        ]
        candidates.extend(
            list(constraint.columns)
            for constraint in table.constraints
            if isinstance(constraint, sa.UniqueConstraint)
        )
        candidates.extend(
            list(index.columns)
            for index in table.indexes
            if (index.dialect_kwargs.get("postgresql_using") or "btree")
            in ("btree", "hash")
            and index.dialect_kwargs.get("postgresql_where") is None
            and not index.dialect_kwargs.get("mysql_prefix")
            and not index.dialect_kwargs.get("mariadb_prefix")
            and len(index.expressions) == len(index.columns)
        )
        return any(
            {column.name for column in candidate[: len(columns)]}
            == set(columns)
            for candidate in candidates
            if len(candidate) >= len(columns)
        )

    def _root_database_resolver(
        self,
        node: Node,
        payloads: t.Sequence[Payload],
        filters: list,
    ) -> bool:
        """
        Add root filters from a database query of the changed rows.

        The search resolvers see a document only after an index refresh, so
        a change soon after its root is indexed finds no root. This query
        reads the database. The changed rows must exist, so a delete uses
        _root_anchor_resolver.

        Add the root filters to filters in place. Return True if the query
        ran and no chunk failed. A row without a value for each primary key
        is not in the query.
        """
        if not payloads or node.is_root or node.is_through:
            return False

        statement: t.Optional[sa.sql.Select] = self._root_path_query(node)
        if statement is None:
            return False

        pk_names: t.List[str] = list(node.model.primary_keys)
        values: t.List[tuple] = self._payload_values(payloads, pk_names)
        if not values:
            return False
        return self._query_root_filters(
            node,
            statement,
            [node.model.c[key] for key in pk_names],
            values,
            filters,
        )

    def _root_anchor_resolver(
        self,
        node: Node,
        payloads: t.Sequence[Payload],
        filters: list,
        moved: bool = False,
    ) -> list:
        """
        Resolve root filters with a database query from the anchor, the row
        that the changed row links to.

        The anchor is the parent. For a through table, the anchor is the node
        above the child that it links, because the parent of a through node
        is that child. The query starts at the anchor and filters on the
        linked values of the new and old rows. Thus the changed row does not
        have to exist or have a primary key.

        If moved is True, only the old values that differ from the new values
        are used. This finds the old root of a row that moves to a different
        anchor.
        """
        if not payloads or not node.parent or node.relationship.throughs:
            return filters

        anchor: t.Optional[Node] = (
            node.parent.parent if node.is_through else node.parent
        )
        if anchor is None:
            return filters
        try:
            foreign_keys: t.Dict[str, t.List[str]] = (
                self.query_builder.get_foreign_keys(anchor, node)
            )
        except (ForeignKeyError, sa.exc.NoReferenceError):
            return filters
        node_columns: t.List[str] = foreign_keys.get(node.name, [])
        anchor_columns: t.List[str] = foreign_keys.get(anchor.name, [])
        if (
            not node_columns
            or len(node_columns) != len(anchor_columns)
            or not self._is_indexed(anchor.model.original, anchor_columns)
        ):
            return filters

        values: t.List[tuple] = self._payload_values(
            payloads, node_columns, moved
        )
        if not values:
            return filters
        statement: t.Optional[sa.sql.Select] = self._root_path_query(anchor)
        if statement is None:
            return filters

        self._query_root_filters(
            anchor,
            statement,
            [anchor.model.c[key] for key in anchor_columns],
            values,
            filters,
        )
        return filters

    @staticmethod
    def _payload_values(
        payloads: t.Sequence[Payload],
        columns: t.List[str],
        moved: bool = False,
    ) -> t.List[tuple]:
        """
        Return the distinct value tuples of the columns in the new and old
        rows, in order. A row without a value for each column is skipped.

        If moved is True, return only the old values that differ from the
        new values.
        """
        # a dict keeps the order and removes duplicates
        values: t.Dict[tuple, None] = {}
        for payload in payloads:
            new, old = (
                tuple((row or {}).get(column) for column in columns)
                for row in (payload.new, payload.old)
            )
            for value in [old] if moved else [new, old]:
                if None not in value and not (moved and value == new):
                    values[value] = None
        return list(values)

    def _query_root_filters(
        self,
        node: Node,
        statement: sa.sql.Select,
        columns: t.List[sa.Column],
        values: t.List[tuple],
        filters: list,
    ) -> bool:
        """
        Run the root path query from the node for the values of the
        columns, in chunks, and add a root filter for each result row.

        The database can reject a value, e.g. a WAL value of an enum column
        keeps its quotes. Then skip that chunk, and log a warning one time
        for each table. Other database errors, e.g. a lost connection or a
        timeout, propagate, so the change is not lost.

        Return True if no chunk failed.
        """
        key: sa.sql.elements.Tuple = sa.tuple_(*columns)
        root_pks: t.List[str] = self.tree.root.model.primary_keys
        succeeded: bool = True
        for chunk in chunks(values, settings.FILTER_CHUNK_SIZE):
            try:
                rows: t.List[sa.engine.Row] = self.fetchall(
                    statement.where(key.in_(chunk))
                )
            except sa.exc.DataError as e:
                succeeded = False
                if node.name not in self._root_query_errors:
                    self._root_query_errors.add(node.name)
                    # the error message holds the row values, so log only
                    # the error type
                    logger.warning(
                        f"Root query from table: {node.name} failed with "
                        f"{type(e.orig).__name__}. The search can miss the "
                        f"root of these changes."
                    )
                continue
            for row in rows:
                filters.append(dict(zip(root_pks, row)))
        return succeeded

    def _insert_op(
        self, node: Node, filters: dict, payloads: t.List[Payload]
    ) -> dict:
        if node.is_through:

            # handle case where we insert into a through table
            # set the parent as the new entity that has changed
            foreign_keys = self.query_builder.get_foreign_keys(
                node.parent,
                node,
            )

            # if the node is directly related to parent and share a common field name
            for payload in payloads:
                columns = foreign_keys.get(node.name, [])
                for column in columns:
                    if column in payload.data:
                        filters[node.parent.table].append(
                            {column: payload.data[column]}
                        )

            # find all Elasticsearch/OpenSearch docs with fields
            # that match the filters and add their root to the query filter
            """
            +------+
            | Root |
            |------|
            | id   |
            | ...  |
            +------+
                |
                | 1..*
                v
            +---------+        +---------------+        +---------+
            |  NodeA  | 1    * |  ThroughTable | *    1 |  NodeB  |
            |---------|--------|---------------|--------|---------|
            | id      |        | nodeA_id      |        | id      |
            | ...     |        | nodeB_id      |        | ...     |
            +---------+        +---------------+        +---------+
            NodeA represents the grandparent from through table
            NodeB represents the parent from through table
            ThroughTable represents the relationship between NodeA and NodeB

            """
            _filters: list = []
            _filters = self._root_primary_key_resolver(
                node.parent, payloads, _filters
            )
            if node.parent.parent:
                _filters = self._root_primary_key_resolver(
                    node.parent.parent, payloads, _filters
                )
            if _filters:
                filters[self.tree.root.table].extend(_filters)

            # the root key in the payload, and the root of the linked node
            _filters = self._root_payload_resolver(
                node, payloads, foreign_keys, _filters
            )
            _filters = self._root_anchor_resolver(node, payloads, _filters)
            if _filters:
                filters[self.tree.root.table].extend(_filters)

        elif node.table in self.tree.tables:
            if node.is_root:
                for payload in payloads:
                    primary_values = [
                        payload.data[key]
                        for key in self.tree.root.model.primary_keys
                    ]
                    primary_fields = dict(
                        zip(self.tree.root.model.primary_keys, primary_values)
                    )
                    filters[node.table].append(
                        {key: value for key, value in primary_fields.items()}
                    )

            else:
                if not node.parent:
                    logger.exception(
                        f"Could not get parent from node: {node.name}"
                    )
                    raise

                foreign_keys = self._parent_foreign_keys(node)

                for payload in payloads:
                    for node_key in foreign_keys[node.name]:
                        for parent_key in foreign_keys[node.parent.name]:
                            if node_key == parent_key:
                                filters[node.parent.table].append(
                                    {parent_key: payload.data[node_key]}
                                )

                _filters: list = []
                _filters = self._root_foreign_key_resolver(
                    node, payloads, foreign_keys, _filters
                )

                # the root key in the payload, and the database
                _filters = self._root_payload_resolver(
                    node, payloads, foreign_keys, _filters
                )
                self._root_database_resolver(node, payloads, _filters)

                if _filters:
                    filters[self.tree.root.table].extend(_filters)

        return filters

    def _queue_root_delete(
        self,
        payload: Payload,
        doc: dict,
        docs: list,
        unrouted_delete_ids: list,
    ) -> None:
        """Queue a routed delete or an id-only cross-shard fallback."""
        if self.routing:
            # CDC normally includes only old primary-key values. When the old
            # routing value is unavailable, delete by id across all shards to
            # avoid leaving a stale document behind.
            if self.routing not in payload.old:
                unrouted_delete_ids.append(doc["_id"])
                return
            doc["_routing"] = payload.old[self.routing]
        docs.append(self.search_client.prepare_action(doc))

    def _update_op(
        self,
        node: Node,
        filters: dict,
        payloads: t.List[dict],
    ) -> dict:
        if node.is_root:
            # Here, we are performing two operations:
            # 1) Build a filter to sync the updated record(s)
            # 2) Delete the old record(s) in Elasticsearch/OpenSearch if the
            #    primary key has changed
            #   2.1) This is crucial otherwise we can have the old and new
            #        doc in Elasticsearch/OpenSearch at the same time
            docs: list = []
            unrouted_delete_ids: list = []
            for payload in payloads:
                primary_values: list = [
                    payload.data[key] for key in node.model.primary_keys
                ]
                primary_fields: dict = dict(
                    zip(node.model.primary_keys, primary_values)
                )
                filters[node.table].append(
                    {key: value for key, value in primary_fields.items()}
                )

                old_values: list = []
                for key in self.tree.root.model.primary_keys:
                    if key in payload.old.keys():
                        old_values.append(payload.old[key])

                new_values = [
                    payload.new[key]
                    for key in self.tree.root.model.primary_keys
                ]

                if (
                    len(old_values) == len(new_values)
                    and old_values != new_values
                ):
                    doc: dict = {
                        "_id": self.get_doc_id(
                            old_values, self.tree.root.table
                        ),
                        "_index": self.index,
                        "_op_type": "delete",
                    }
                    self._queue_root_delete(
                        payload, doc, docs, unrouted_delete_ids
                    )

            if docs:
                self.search_client.bulk(self.index, docs)
            if unrouted_delete_ids:
                self.search_client.delete_by_query(
                    self.index, unrouted_delete_ids
                )

        else:
            # update the child tables
            _filters: list = []
            _filters = self._root_primary_key_resolver(
                node, payloads, _filters
            )
            foreign_keys = self._parent_foreign_keys(node)

            _filters = self._root_foreign_key_resolver(
                node, payloads, foreign_keys, _filters
            )
            _filters = self._root_payload_resolver(
                node, payloads, foreign_keys, _filters
            )
            resolved: bool = self._root_database_resolver(
                node, payloads, _filters
            )
            # the database has only the new row, so the old root of a row
            # that moves comes from the old row's anchor. If the query of the
            # changed rows did not run, the anchor also finds the new root.
            _filters = self._root_anchor_resolver(
                node, payloads, _filters, moved=resolved
            )
            if _filters:
                filters[self.tree.root.table].extend(_filters)
            else:
                self._unresolved(node, payloads)

        return filters

    def _unresolved(self, node: Node, payloads: t.Sequence[Payload]) -> None:
        """Record child changes that found no root document.

        No root can be correct, e.g. a child row with a null foreign key.
        Thus this is a debug log and a counter, not a warning. The update
        and delete operations call this only if no payload of the batch
        found a root. Then the counter adds each payload of the batch.
        """
        logger.debug(
            f"No root document found for {len(payloads)} "
            f"{payloads[0].tg_op} change(s) on table: {node.name}"
        )
        monitor_view.unresolved_changes(len(payloads))

    def _parent_foreign_keys(self, node: Node) -> t.Dict[str, t.List[str]]:
        """Return the foreign keys between the node and its parent."""
        if not node.parent:
            return {}
        try:
            return self.query_builder.get_foreign_keys(node.parent, node)
        except ForeignKeyError:
            return self.query_builder._get_foreign_keys(node.parent, node)

    def _delete_op(
        self, node: Node, filters: dict, payloads: t.List[dict]
    ) -> dict:
        # when deleting a root node, just delete the doc in
        # Elasticsearch/OpenSearch
        if node.is_root:
            docs: list = []
            unrouted_delete_ids: list = []
            for payload in payloads:
                primary_values: list = [
                    payload.data[key]
                    for key in self.tree.root.model.primary_keys
                ]
                doc: dict = {
                    "_id": self.get_doc_id(
                        primary_values, self.tree.root.table
                    ),
                    "_index": self.index,
                    "_op_type": "delete",
                }
                self._queue_root_delete(
                    payload, doc, docs, unrouted_delete_ids
                )
            if docs:
                raise_on_exception: t.Optional[bool] = (
                    False if settings.USE_ASYNC else None
                )
                raise_on_error: t.Optional[bool] = (
                    False if settings.USE_ASYNC else None
                )
                self.search_client.bulk(
                    self.index,
                    docs,
                    raise_on_exception=raise_on_exception,
                    raise_on_error=raise_on_error,
                )
            if unrouted_delete_ids:
                self.search_client.delete_by_query(
                    self.index, unrouted_delete_ids
                )

        else:
            # when deleting the child node, find the doc _id where
            # the child keys match in private, then get the root doc_id and
            # re-sync the child tables
            _filters: list = []
            _filters = self._root_primary_key_resolver(
                node, payloads, _filters
            )
            # the foreign keys in the payload also give the root. Trigger rows,
            # binlog rows and WAL rows with REPLICA IDENTITY FULL have them.
            foreign_keys = self._parent_foreign_keys(node)
            _filters = self._root_foreign_key_resolver(
                node, payloads, foreign_keys, _filters
            )
            _filters = self._root_payload_resolver(
                node, payloads, foreign_keys, _filters
            )
            # the deleted row does not exist, so start at the linked row
            _filters = self._root_anchor_resolver(node, payloads, _filters)
            if _filters:
                filters[self.tree.root.table].extend(_filters)
            else:
                self._unresolved(node, payloads)

        return filters

    def _truncate_op(self, node: Node, filters: dict) -> dict:
        if node.is_root:
            docs: list = []
            for doc_id in self.search_client._search(self.index, node.table):
                doc: dict = {
                    "_id": doc_id,
                    "_index": self.index,
                    "_op_type": "delete",
                }
                doc = self.search_client.prepare_action(doc)
                docs.append(doc)
            if docs:
                self.search_client.bulk(self.index, docs)

        else:
            _filters: list = []
            for doc_id in self.search_client._search(self.index, node.table):
                where: dict = {}
                params = doc_id.split(PRIMARY_KEY_DELIMITER)
                if len(params) == len(self.tree.root.model.primary_keys):
                    for i, key in enumerate(self.tree.root.model.primary_keys):
                        where[key] = params[i]
                    _filters.append(where)
                else:
                    logger.warning(
                        f"Skipping malformed doc_id: {doc_id}. "
                        f"Expected {len(self.tree.root.model.primary_keys)} parts, got {len(params)}"
                    )
            if _filters:
                filters[self.tree.root.table].extend(_filters)

        return filters

    def _payloads(self, payloads: t.List[Payload]) -> t.Generator:
        """
        The "payloads" is a list of payload operations to process together.

        The basic assumption is that all payloads in the list have the
        same tg_op and table name.

        e.g:
        [
            Payload(
                tg_op='INSERT',
                table='book',
                old={'id': 1},
                new={'id': 4},
            ),
            Payload(
                tg_op='INSERT',
                table='book',
                old={'id': 2},
                new={'id': 5},
            ),
            Payload(
                tg_op='INSERT',
                table='book',
                old={'id': 3},
                new={'id': 6},
            ),
            ...
        ]

        """
        payload: Payload = payloads[0]
        if payload.tg_op not in TG_OPS:
            logger.exception(f"Unknown tg_op {payload.tg_op}")
            raise InvalidTGOPError(f"Unknown tg_op {payload.tg_op}")

        # we might receive an event triggered for a table
        # that is not in the tree node.
        # e.g a through table which we need to react to.
        # in this case, we find the parent of the through
        # table and force a re-sync.
        skipped: bool = (
            payload.table not in self.tree.tables
            or payload.schema not in self.tree.schemas
        )
        monitor_view.record(self, payloads, skipped=skipped)
        if skipped:
            return

        node: Node = self.tree.get_node(payload.table, payload.schema)

        for payload in payloads:
            # this is only required for the non truncate tg_ops
            if payload.data:
                if not set(node.model.primary_keys).issubset(
                    set(payload.data.keys())
                ):
                    logger.exception(
                        f"Primary keys {node.model.primary_keys} not subset "
                        f"of payload data {payload.data.keys()} for table "
                        f"{payload.schema}.{payload.table}"
                    )
                    raise

        logger.debug(f"tg_op: {payload.tg_op} table: {node.name}")

        filters: dict = {
            node.table: [],
            self.tree.root.table: [],
        }
        if not node.is_root:
            filters[node.parent.table] = []

        if payload.tg_op == INSERT:
            filters = self._insert_op(
                node,
                filters,
                payloads,
            )

        if payload.tg_op == UPDATE:
            filters = self._update_op(
                node,
                filters,
                payloads,
            )

        if payload.tg_op == DELETE:
            filters = self._delete_op(
                node,
                filters,
                payloads,
            )

        if payload.tg_op == TRUNCATE:
            filters = self._truncate_op(node, filters)

        # The resolvers can find one row more than one time, e.g. from many
        # payloads of one child row, or from different resolvers. The sync
        # below runs for each combination of chunks, so remove duplicates.
        for table, wheres in filters.items():
            filters[table] = unique_filters(wheres)

        # If there are no filters, then don't execute the sync query
        # otherwise we would end up performing a full query
        # and sync the entire db!
        if any(filters.values()):
            """
            Filters are applied when an insert, update or delete operation
            occurs. For a large table update, this normally results
            in a large SQL query with multiple OR clauses.

            Filters is a dict of tables where each key is a list of id's
            {
                'city': [
                    {'id': '1'},
                    {'id': '4'},
                    {'id': '5'},
                ],
                'book': [
                    {'id': '1'},
                    {'id': '2'},
                    {'id': '7'},
                    ...
                ]
            }
            """
            for l1 in chunks(
                filters.get(self.tree.root.table), settings.FILTER_CHUNK_SIZE
            ):
                if filters.get(node.table):
                    for l2 in chunks(
                        filters.get(node.table), settings.FILTER_CHUNK_SIZE
                    ):
                        if not node.is_root and filters.get(node.parent.table):
                            for l3 in chunks(
                                filters.get(node.parent.table),
                                settings.FILTER_CHUNK_SIZE,
                            ):
                                yield from self.sync(
                                    filters={
                                        self.tree.root.table: l1,
                                        node.table: l2,
                                        node.parent.table: l3,
                                    },
                                )
                        else:
                            yield from self.sync(
                                filters={
                                    self.tree.root.table: l1,
                                    node.table: l2,
                                },
                            )
                else:
                    yield from self.sync(
                        filters={self.tree.root.table: l1},
                    )

    def sync(
        self,
        filters: t.Optional[dict] = None,
        txmin: t.Optional[int] = None,
        txmax: t.Optional[int] = None,
        ctid: t.Optional[dict] = None,
    ) -> t.Generator:
        """
        Synchronizes data from PostgreSQL/MySQL/MariaDB to Elasticsearch/OpenSearch.

        Args:
            filters (Optional[dict]): A dictionary of filters to apply to the data.
            txmin (Optional[int]): The minimum transaction ID to include in the synchronization.
            txmax (Optional[int]): The maximum transaction ID to include in the synchronization.
            ctid (Optional[dict]): A dictionary of ctid values to include in the synchronization.

        Yields:
            dict: A dictionary representing a doc to be indexed in Elasticsearch/OpenSearch.
        """
        self.query_builder.isouter = True
        self.query_builder.from_obj = None

        # epoch anchor for the xmin filters: txmax is the current txid
        # when both bounds are given; with only txmin we must fetch it
        # or the comparison degrades to raw 32-bit xids after wraparound
        txid_anchor: t.Optional[int] = txmax
        if txid_anchor is None and txmin is not None:
            txid_anchor = self.txid_current

        for node in self.tree.traverse_post_order():
            node._subquery = None
            node._filters = []
            node.setup()

            try:
                self.query_builder.build_queries(
                    node,
                    filters=filters,
                    txmin=txmin,
                    txmax=txmax,
                    ctid=ctid,
                    txid_anchor=txid_anchor,
                )
            except Exception as e:
                logger.exception(f"Exception {e}")
                raise

        if self.verbose:
            compiled_query(node._subquery, "Query")

        for i, (keys, row, primary_keys) in enumerate(
            self.fetchmany(node._subquery)
        ):
            row: dict = Transform.transform(row, self.nodes)

            row[META] = Transform.get_primary_keys(keys)

            if node.is_root:
                primary_key_values: t.List[str] = list(map(str, primary_keys))
                primary_key_names: t.List[str] = [
                    primary_key.name for primary_key in node.primary_keys
                ]
                # TODO: add support for composite pkeys
                row[META][node.table] = {
                    primary_key_names[0]: [primary_key_values[0]],
                }

            if self.verbose:
                print(f"{(i + 1)})")
                print(f"pkeys: {primary_keys}")
                pprint.pprint(row)
                print("-" * 10)

            doc: dict = {
                "_id": self.get_doc_id(primary_keys, node.table),
                "_index": self.index,
                "_source": row,
            }

            if self.routing:
                doc["_routing"] = row[self.routing]

            doc = self.search_client.prepare_action(doc)

            if self._plugins:
                doc = next(self._plugins.transform([doc]))
                if not doc:
                    continue

            if self.pipeline:
                doc["pipeline"] = self.pipeline

            yield doc

    @property
    def checkpoint(self) -> t.Union[str, int]:
        """
        Gets the current checkpoint value from file or Redis/Valkey.

        :return: The current checkpoint value.
        :rtype: int or str
        """
        raw: t.Optional[str]
        if settings.REDIS_CHECKPOINT:
            raw = self.redis.get_meta(default={}).get("checkpoint")
        else:
            path: Path = Path(self.checkpoint_file)
            raw = (
                path.read_text(encoding="utf-8").split()[0]
                if path.exists()
                else None
            )

        if raw is None:
            return None

        if self.is_mysql_compat:
            parts: list[str] = [p.strip() for p in raw.split(",")]
            if len(parts) != 2:
                raise ValueError(
                    f"Corrupt checkpoint value (expected 'log_file,log_pos'): {raw!r}"
                )

            log_file, pos = parts
            if not log_file:
                raise ValueError("Corrupt checkpoint value: empty log file.")

            try:
                log_pos = int(pos)
            except ValueError as exc:
                raise ValueError(
                    f"Corrupt checkpoint value: non-integer log position {pos!r}"
                ) from exc

            if log_pos < 0:
                raise ValueError(
                    f"Corrupt checkpoint value: negative log position {log_pos}"
                )

            self._checkpoint = f"{log_file},{log_pos}"

        else:
            try:
                self._checkpoint = int(raw)
            except ValueError as exc:
                raise ValueError(f"Corrupt checkpoint value: {raw!r}") from exc

        return self._checkpoint

    @checkpoint.setter
    def checkpoint(self, value: t.Union[str, int]) -> None:
        """
        Sets the checkpoint value.

        :param value: The new checkpoint value.
        :type value: Optional[str]
        :raises TypeError: If the value is None.
        """
        if value is None:
            raise TypeError("Cannot assign a None value to checkpoint")

        if settings.REDIS_CHECKPOINT:
            self.redis.set_meta({"checkpoint": value})
        else:
            Path(self.checkpoint_file).write_text(
                f"{value}\n", encoding="utf-8"
            )

        # Update in-memory cache last
        self._checkpoint = value

    @property
    def txid_current(self) -> int:
        """
        Get last committed transaction id from the database or redis/valkey.
        """
        # If we are in read-only mode, we can only get the txid from Redis/Valkey
        if getattr(self._thread_local, "read_only", False):
            return self.redis.get_meta(default={}).get("txid_current", 0)
        # If we are not in read-only mode, we can get the txid from the database
        return super().txid_current

    def _poll_redis(self) -> None:
        """
        NB: this is only called by consumer thread
        """
        payloads: list
        if getattr(self._thread_local, "read_only", False):
            # pg_visible_in_snapshot() to get the closure
            payloads = self.redis.pop_visible_in_snapshot(
                self.pg_visible_in_snapshot
            )
        else:
            payloads = self.redis.pop()

        if payloads:
            logger.debug(f"_poll_redis: {payloads}")
            with self.lock:
                self.count["redis"] += len(payloads)
            self.refresh_views()
            self.on_publish(
                list(map(lambda payload: Payload(**payload), payloads))
            )
        time.sleep(settings.REDIS_POLL_INTERVAL)

    @threaded
    @exception
    def poll_redis(self) -> None:
        """Consumer which polls Redis/Valkey continuously."""
        if settings.PG_HOST_RO or settings.PG_PORT_RO:
            logger.info("Setting read only consumer")
            self._thread_local.read_only = True

        while not self._stop_event.is_set():
            self._poll_redis()

    async def _async_poll_redis(self) -> None:
        payloads: list = self.redis.pop()
        if payloads:
            logger.debug(f"_async_poll_redis: {payloads}")
            self.count["redis"] += len(payloads)
            await self.async_refresh_views()
            await self.async_on_publish(
                list(map(lambda payload: Payload(**payload), payloads))
            )
        await asyncio.sleep(settings.REDIS_POLL_INTERVAL)

    @exception
    async def async_poll_redis(self) -> None:
        """Consumer which polls Redis/Valkey continuously."""
        while True:
            await self._async_poll_redis()

    @threaded
    @exception
    def poll_db(self) -> None:
        """
        Producer which polls Postgres continuously.

        Receive a notification message from the channel we are listening on
        """
        conn = self.engine.connect().connection
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        cursor = conn.cursor()
        cursor.execute(f'LISTEN "{self.database}"')
        logger.debug(
            f'Listening to notifications on channel "{self.database}"'
        )
        payloads: list = []

        while not self._stop_event.is_set():
            payloads = self._poll_db_once(conn, payloads)

    def _poll_db_once(self, conn: t.Any, payloads: list) -> list:
        """One iteration of the producer loop: wait briefly for notifications on
        ``conn``, buffer those addressed to this index, and flush to Redis/Valkey.

        Returns the (possibly reset) ``payloads`` buffer for the next iteration.
        Factored out of :meth:`poll_db` so the short ``POLL_TIMEOUT`` wait also
        serves as the stop-flag poll interval, and so alternative runners (e.g. a
        stoppable daemon) can reuse the exact producer semantics.
        """
        # NB: consider reducing POLL_TIMEOUT to increase throughput
        if select.select([conn], [], [], settings.POLL_TIMEOUT) == (
            [],
            [],
            [],
        ):
            # Catch any hanging items from the last poll
            if payloads:
                self.redis.push(payloads)
                payloads = []
            return payloads

        try:
            conn.poll()
        except OperationalError as e:
            logger.fatal(f"OperationalError: {e}")
            os._exit(-1)

        while conn.notifies:
            if len(payloads) >= settings.REDIS_WRITE_CHUNK_SIZE:
                self.redis.push(payloads)
                payloads = []
            notification: t.AnyStr = conn.notifies.pop(0)
            if notification.channel == self.database:

                try:
                    payload = json.loads(notification.payload)
                except json.JSONDecodeError as e:
                    logger.exception(
                        f"Error decoding JSON payload: {e}\n"
                        f"Payload: {notification.payload}"
                    )
                    continue
                if (
                    payload.get("indices")
                    and self.index in payload.get("indices", [])
                    and payload.get("schema") in self.tree.schemas
                ):
                    payloads.append(payload)
                    logger.debug(f"poll_db: {payload}")
                    with self.lock:
                        self.count["db"] += 1
        return payloads

    @exception
    def async_poll_db(self) -> None:
        """
        Producer which polls Postgres continuously.

        Receive a notification message from the channel we are listening on
        """
        try:
            self.conn.poll()
        except OperationalError as e:
            logger.fatal(f"OperationalError: {e}")
            os._exit(-1)

        while self.conn.notifies:
            notification: t.AnyStr = self.conn.notifies.pop(0)
            if notification.channel == self.database:
                try:
                    payload = json.loads(notification.payload)
                except json.JSONDecodeError as e:
                    logger.exception(
                        f"Error decoding JSON payload: {e}\n"
                        f"Payload: {notification.payload}"
                    )
                    continue
                if (
                    payload.get("indices")
                    and self.index in payload.get("indices", [])
                    and payload.get("schema") in self.tree.schemas
                ):
                    self.redis.push([payload])
                    logger.debug(f"async_poll: {payload}")
                    self.count["db"] += 1

    def refresh_views(self) -> None:
        if not self.is_mysql_compat:
            self._refresh_views()

    async def async_refresh_views(self) -> None:
        if not self.is_mysql_compat:
            self._refresh_views()

    def _refresh_views(self) -> None:
        for node in self.tree.traverse_breadth_first():
            if node.table in self.views(node.schema):
                if node.table in self._materialized_views(node.schema):
                    self.refresh_view(node.table, node.schema)

    def on_publish(self, payloads: t.List[Payload]) -> None:
        self._on_publish(payloads)

    async def async_on_publish(self, payloads: t.List[Payload]) -> None:
        self._on_publish(payloads)

    def _on_publish(self, payloads: t.List[Payload]) -> None:
        """
        Redis/Valkey publish event handler.

        This is triggered by poll_redis.
        It is called when an event is received from Redis/Valkey.
        Deserialize the payload from Redis/Valkey and sync to Elasticsearch/OpenSearch
        """
        # this is used for the views.
        # we substitute the views for the base table here
        # Build lookup table once for O(1) access instead of O(n²) nested loops
        base_table_to_node: dict = {}
        for node in self.tree.traverse_breadth_first():
            for base_table in node.base_tables:
                base_table_to_node[base_table] = node

        for i, payload in enumerate(payloads):
            if payload.table in base_table_to_node:
                payloads[i].table = base_table_to_node[payload.table].table

        logger.debug(f"on_publish len {len(payloads)}")
        # Safe inserts are insert operations that can be performed in any order
        # Optimize the safe INSERTS
        # TODO repeat this for the other place too
        # if all payload operations are INSERTS
        if set(map(lambda x: x.tg_op, payloads)) == set([INSERT]):
            _payloads: dict = defaultdict(list)

            for payload in payloads:
                _payloads[payload.table].append(payload)

            for _payload in _payloads.values():
                self.search_client.bulk(self.index, self._payloads(_payload))

        else:
            _payloads: t.List[Payload] = []
            for i, payload in enumerate(payloads):
                _payloads.append(payload)
                j: int = i + 1
                if j < len(payloads):
                    payload2 = payloads[j]
                    if (
                        payload.tg_op != payload2.tg_op
                        or payload.table != payload2.table
                    ):
                        self.search_client.bulk(
                            self.index,
                            self._payloads(_payloads),
                        )
                        _payloads = []
                elif j == len(payloads):
                    self.search_client.bulk(
                        self.index, self._payloads(_payloads)
                    )
                    _payloads: list = []

        txids: t.Set = set(map(lambda x: x.xmin, payloads))
        # for truncate, tg_op txids is None so skip setting the checkpoint
        if txids != set([None]):
            # payloads from triggers deployed before the TXID_CURRENT()
            # change carry raw 32-bit xmins while txid_current is
            # 64-bit: normalize to 64-bit before taking the min or the
            # checkpoint regresses by about 4 billion after the first
            # wraparound
            txid_anchor: int = self.txid_current
            txids64: t.List[int] = [
                epoch_extended_xid(txid, txid_anchor)
                for txid in txids
                if txid is not None
            ]
            # a read-only consumer sees txid_current as 0 until the
            # producer publishes it: fall back to the payload txids
            # alone instead of computing a checkpoint of -1
            if txid_anchor:
                txids64.append(txid_anchor)
            self.checkpoint: int = min(txids64) - 1

    def pull(self, polling: bool = False) -> None:
        """Pull data from db."""
        txmin: t.Optional[int] = None
        txmax: t.Optional[int] = None
        chunk_size: int = settings.LOGICAL_SLOT_CHUNK_SIZE

        if self.is_mysql_compat:
            start_log: t.Optional[str] = None
            start_pos: t.Optional[int] = None
            if self.checkpoint:
                start_log, start_pos = [
                    p.strip() for p in self.checkpoint.split(",")
                ]
            logger.debug(
                f"pull start_log: {start_log} - start_pos: {start_pos}"
            )
        else:
            txmin = self.checkpoint
            # capture the snapshot xmin BEFORE txmax: transactions that
            # already have an xid but have not committed must stay below
            # the next checkpoint or their changes would be skipped
            if polling:
                # A hot standby cannot assign transaction IDs. Both bounds
                # come from one read-only snapshot, avoiding txid_current().
                snapshot_xmin, txmax = self.txid_snapshot_bounds
            else:
                snapshot_xmin = self.txid_snapshot_xmin
                txmax = self.txid_current
            if txmin is not None and snapshot_xmin <= txmin:
                # operational tradeoff of snapshot-xmin checkpointing:
                # correctness is preserved but the re-scanned window
                # grows until the pinning transaction commits or aborts
                logger.warning(
                    f"Checkpoint pinned at {snapshot_xmin} by a "
                    f"long running transaction (current txid: {txmax}): "
                    f"rows changed since then are re-scanned every pull "
                    f"until it completes"
                )
            logger.debug(f"pull txmin: {txmin} - txmax: {txmax}")

        # forward pass sync
        if polling and not self.is_mysql_compat:
            before: int = self.search_client.doc_count
            self.search_client.bulk(
                self.index, self.sync(txmin=txmin, txmax=txmax)
            )
            indexed: int = self.search_client.doc_count - before
            if indexed:
                logger.info(
                    "Polling indexed %d document(s) into %s",
                    indexed,
                    self.index,
                )
        else:
            docs: t.Generator = self.sync(txmin=txmin, txmax=txmax)
            if txmin is None:
                # a full table scan: the monitor shows its progress
                docs = monitor_view.track_scan(self, docs)
            self.search_client.bulk(self.index, docs)

        if self.is_mysql_compat:
            self.binlog_changes(
                start_log=start_log,
                start_pos=start_pos,
                binlog_chunk_size=chunk_size,
            )
        elif polling:
            # Polling is intentionally independent of logical replication:
            # advance the xmin checkpoint after the table scan so the next
            # pass only indexes rows committed since this snapshot. Calling
            # logical_slot_changes here would fail on read only databases and
            # previously returned before saving a checkpoint, causing every
            # interval to rescan from the beginning.
            self.checkpoint = snapshot_xmin
        else:
            # this is the max lsn we should go upto: the flush position,
            # because decoding never reads past it
            upto_lsn: str = self.current_wal_flush_lsn
            try:
                # now sync up to txmax to capture everything we may have missed
                self.logical_slot_changes(
                    txmin=txmin,
                    txmax=txmax,
                    logical_slot_chunk_size=chunk_size,
                    upto_lsn=upto_lsn,
                    checkpoint=snapshot_xmin,
                )
            except Exception:
                # if we are polling, we can just continue
                if polling:
                    return
                else:
                    raise

        self._truncate = True

    def _flush_buffer(
        self,
        cursor: t.Any,
        flush_lsn: t.Optional[str] = None,
        force_ack: bool = False,
    ) -> None:
        # If we have buffered docs, send them
        if self._buffer:
            logger.info(f"flushing buffer with {len(self._buffer)} docs")
            docs: list = []
            for (op, tbl), run in groupby(
                self._buffer,
                key=lambda payload: (payload.tg_op, payload.table),
            ):
                batch: list = list(run)
                logger.info(f"bulk group op={op} tbl={tbl} size={len(batch)}")
                docs.extend(self._payloads(batch))

            if docs:
                processed: int = len(self._buffer)
                logger.info(f"sending bulk of {len(docs)} docs")
                self.search_client.bulk(self.index, docs)
                self.count["xlog"] += processed
                logger.info(f"sent bulk of {len(docs)} docs")

            # if caller didn't provide a flush_lsn, then fall back to last buffered row
            if flush_lsn is None:
                flush_lsn = self._buffer_last_lsn

            # clear buffer after successful bulk
            self._buffer.clear()
            self._buffer_last_lsn = None

        # Even if buffer was empty, we may want to ACK a COMMIT LSN
        if flush_lsn is not None and (force_ack or not self._buffer):
            cursor.send_feedback(flush_lsn=flush_lsn, force=True)
            logger.info(f"sent feedback flush_lsn=P{flush_lsn}")

    def consume(self, message: t.Any) -> None:
        if self._interruptible_after_start:
            # the stream has started, so the wait callback is now safe
            interruptible_queries()
            self._interruptible_after_start = False
        raw: t.Any = message.payload
        lsn: t.Optional[str] = message.data_start
        chunk_size: int = settings.LOGICAL_SLOT_CHUNK_SIZE

        logger.debug(f"[LSN {lsn}] {raw}")

        # Handle empty payloads gracefully
        if not raw or not raw.strip():
            logger.debug(f"[LSN {lsn}] Empty payload, skipping")
            return

        match = TX_BOUNDARY_RE.match(raw)
        if match:
            kind: str = match.group(1).upper()
            if kind == "COMMIT":
                # Flush any buffered docs, and ACK this COMMIT LSN
                self._flush_buffer(
                    cursor=message.cursor,
                    flush_lsn=lsn,
                    force_ack=True,  # ACK even if buffer empty
                )
            # BEGIN/COMMIT don't include rows by themselves
            return

        logical_msg: t.Optional[re.Match] = LOGICAL_MSG_RE.match(raw)
        if logical_msg:
            # Logical decoding message (e.g. CDC heartbeat); not a row change.
            # A transactional message (transactional: 1) is wrapped in a
            # BEGIN/COMMIT, so the COMMIT path will ACK its LSN. A standalone
            # message (transactional: 0) has no COMMIT, so ACK it explicitly -
            # but only when nothing is buffered, to avoid confirming past
            # un-flushed rows. This keeps confirmed_flush_lsn advancing during
            # heartbeat-only periods so the slot does not replay them.
            if (
                lsn
                and logical_msg.group("transactional") == "0"
                and not self._buffer
            ):
                message.cursor.send_feedback(flush_lsn=lsn, force=True)
                logger.debug(
                    f"[LSN {lsn}] ACKed non-transactional logical message"
                )
            else:
                logger.debug(f"[LSN {lsn}] Logical message, skipping")
            return

        # Not BEGIN/COMMIT -> row change
        try:
            payload: Payload = self.parse_logical_slot(raw)
        except Exception:
            logger.exception(f"Error parsing row: {raw}")
            raise

        # Filter by schema
        if payload.schema not in self.tree.schemas:
            # we still saw this LSN; it will be ACKed at COMMIT
            return

        # Buffer across transactions
        self._buffer.append(payload)
        self._buffer_last_lsn = lsn

        # Flush when big enough
        if len(self._buffer) >= chunk_size:
            self._flush_buffer(message.cursor)

    def wal_consumer(self) -> None:
        # open a replication‐mode connection
        conn = pg_logical_repl_conn(database=self.database)
        cursor = conn.cursor()
        # start streaming; include XIDs so you see BEGIN/COMMIT markers
        cursor.start_replication(
            slot_name=self.__name,
            options={"include-xids": "1", "skip-empty-xacts": "1"},
            decode=True,  # gets you str instead of bytes
        )
        logger.info("Starting logical replication stream (test_decoding)...")
        cursor.consume_stream(self.consume)

    @threaded
    @exception
    def truncate_slots(self) -> None:
        """Truncate the logical replication slot."""
        while not self._stop_event.is_set():
            self._truncate_slots()
            # wait() (not sleep) so stop() returns promptly during a long interval
            self._stop_event.wait(settings.REPLICATION_SLOT_CLEANUP_INTERVAL)

    @exception
    async def async_truncate_slots(self) -> None:
        while True:
            self._truncate_slots()
            await asyncio.sleep(settings.REPLICATION_SLOT_CLEANUP_INTERVAL)

    def _truncate_slots(self) -> None:
        if self._truncate:
            logger.debug(f"Truncating replication slot: {self.__name}")
            # under the lock, so that the positions cannot change between
            # the read and the advance (an advance below confirmed_flush_lsn
            # is an error). The advance writes no temp files, unlike
            # get_changes.
            with self.advisory_lock(
                self.__name, max_retries=None, retry_interval=0.1
            ):
                lsns = self.replication_slot_lsns(self.__name)
                flush_lsn: str = self.current_wal_flush_lsn
                if lsns and lsn_to_int(flush_lsn) > lsn_to_int(lsns[1]):
                    self.replication_slot_advance(self.__name, flush_lsn)

    @threaded
    @exception
    def status(self) -> None:
        while not self._stop_event.is_set():
            self._status(label="Sync")
            self.redis.set_meta({"txid_current": self.txid_current})
            self._stop_event.wait(settings.LOG_INTERVAL)

    @exception
    async def async_status(self) -> None:
        while True:
            self._status(label="Async")
            await asyncio.sleep(settings.LOG_INTERVAL)

    def _status(self, label: str) -> None:
        # the monitor reads the counters itself
        if monitor_view.active():
            return
        # TODO: indicate if we are processing logical logs or not
        if settings.LOG_FORMAT != "legacy":
            self._status_keyvalue(label)
            return
        if self.producer and not self.consumer:
            label = f"{label} (Producer)"
        elif self.consumer and not self.producer:
            label = f"{label} (Consumer)"
        sys.stdout.write(
            f"{label} {self.database}:{self.index} "
            f"Xlog: [{format_number(self.count['xlog'])}] => "
            f"Db: [{format_number(self.count['db'])}] => "
            f"Redis: [{format_number(self.redis.qsize)}] => "
            f"{self.search_client.name}: [{format_number(self.search_client.doc_count)}]"
            f"...\n"
        )
        sys.stdout.flush()

    def _status_keyvalue(self, label: str) -> None:
        """
        Write the status line as key=value fields, e.g.

        Sync db=book index=book wal=1204 notify=3410 queue=12 consumed=3398
        docs=60118 rate=8/s

        - wal: changes read from the replication slot
        - notify: trigger notifications from the database
        - queue: items in the Redis queue now
        - consumed: items read from the Redis queue
        - docs: documents in the index
        - rate: items for each second since the last tick. The consumer
          counts consumed items, a producer only counts wal and notify.

        A producer only has no consumed and docs fields. A consumer only has
        no wal and notify fields. The line is written only if a field other
        than docs changes, or after LOG_IDLE_INTERVAL seconds. The docs
        field needs a search request, so it is read only for a written line.
        """
        now: float = time.monotonic()
        fields: dict = {}
        if self.producer:
            fields["wal"] = self.count["xlog"]
            fields["notify"] = self.count["db"]
        fields["queue"] = self.redis.qsize
        if self.consumer:
            fields["consumed"] = self.count["redis"]
            events: int = self.count["redis"]
        else:
            events = self.count["xlog"] + self.count["db"]

        last_time, last_events = self._status_tick
        self._status_tick = (now, events)
        line_time, line_fields = self._status_line
        if (
            fields == line_fields
            and now - line_time < settings.LOG_IDLE_INTERVAL
        ):
            return
        self._status_line = (now, fields)

        rate: float = (events - last_events) / max(now - last_time, 1e-6)
        if self.consumer:
            fields = {**fields, "docs": self.search_client.doc_count}
        role: str = ""
        if self.producer and not self.consumer:
            role = " role=producer"
        elif self.consumer and not self.producer:
            role = " role=consumer"
        values: str = " ".join(
            f"{key}={value}" for key, value in fields.items()
        )
        sys.stdout.write(
            f"{label} db={self.database} index={self.index}{role} "
            f"{values} rate={rate:.0f}/s\n"
        )
        sys.stdout.flush()

    def receive(self) -> None:
        """
        Receive events from db.

        NB: pulls as well as receives in order to avoid missing data.

        1. Buffer all ongoing changes from db to Redis/Valkey
        2. Pull everything so far and also replay replication logs.
        3. Consume all changes from Redis/Valkey.
        """
        if settings.USE_ASYNC:
            self._conn = self.engine.connect().connection
            self._conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cursor = self.conn.cursor()
            cursor.execute(f'LISTEN "{self.database}"')
            event_loop = asyncio.get_event_loop()
            event_loop.add_reader(self.conn, self.async_poll_db)
            self.tasks: t.List[asyncio.Task] = [
                event_loop.create_task(self.async_poll_redis()),
                event_loop.create_task(self.async_truncate_slots()),
                event_loop.create_task(self.async_status()),
            ]

        else:
            # sync up to and produce items in the Redis/Valkey cache
            if self.producer:
                self._workers.append(self.poll_db())
                # sync up to current transaction_id
                self.pull()

            # start a background worker consumer thread to
            # poll Redis/Valkey and populate Elasticsearch/OpenSearch
            if self.consumer:
                for _ in range(self.num_workers):
                    self._workers.append(self.poll_redis())

            # start a background worker thread to cleanup the replication slot
            self._workers.append(self.truncate_slots())
            # start a background worker thread to show status
            self._workers.append(self.status())

    def stop(self, timeout: t.Optional[float] = 10.0) -> None:
        """Signal all background workers to finish and join them.

        Idempotent and safe to call from a signal handler. Workers started by
        :meth:`receive` (``poll_db``/``poll_redis``/``truncate_slots``/
        ``status``) loop until ``_stop_event`` is set; after :meth:`stop` returns
        they have exited, so the process can terminate cleanly instead of relying
        on the interpreter killing the non-daemon threads on ``KeyboardInterrupt``.
        """
        self._stop_event.set()
        for thread in self._workers:
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=timeout)
        self._workers = []


@click.command()
@click.option(
    "--config",
    "-c",
    help="Schema config",
    type=click.Path(exists=True),
    default=settings.SCHEMA,
    show_default=True,
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["s3_schema_url", "schema_url"],
)
@click.option(
    "--schema_url",
    help="URL for schema config",
    type=click.STRING,
    default=settings.SCHEMA_URL,
    show_default=True,
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["config", "s3_schema_url"],
)
@click.option(
    "--s3_schema_url",
    help="S3 URL for schema config",
    type=click.STRING,
    default=settings.S3_SCHEMA_URL,
    show_default=True,
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["config", "schema_url"],
)
@click.option(
    "--daemon",
    "-d",
    is_flag=True,
    help="Run as a daemon (Incompatible with --polling)",
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["polling", "wal"],
)
@click.option(
    "--producer",
    is_flag=True,
    default=None,
    help="Run as a producer only",
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["consumer"],
)
@click.option(
    "--consumer",
    is_flag=True,
    help="Run as a consumer only",
    default=None,
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["producer"],
)
@click.option(
    "--polling",
    is_flag=True,
    default=settings.POLLING,
    help="Polling mode (Incompatible with -d)",
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["daemon", "wal"],
)
@click.option(
    "--wal",
    "-w",
    is_flag=True,
    default=settings.WAL,
    help="Use WAL for replication",
    cls=MutuallyExclusiveOption,
    mutually_exclusive=[
        "daemon",
        "polling",
    ],
)
@click.option("--host", "-h", help="PG_HOST override")
@click.option("--password", is_flag=True, help="Prompt for database password")
@click.option("--port", "-p", help="PG_PORT override", type=int)
@click.option(
    "--sslmode",
    help="PG_SSLMODE override",
    type=click.Choice(
        [
            "allow",
            "disable",
            "prefer",
            "require",
            "verify-ca",
            "verify-full",
        ],
        case_sensitive=False,
    ),
)
@click.option(
    "--sslrootcert",
    help="PG_SSLROOTCERT override",
    type=click.Path(exists=True),
)
@click.option("--user", "-u", help="PG_USER override")
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Turn on verbosity",
)
@click.option(
    "--version",
    is_flag=True,
    default=False,
    help="Show version info",
)
@click.option(
    "--analyze",
    "-a",
    is_flag=True,
    default=False,
    help="Analyse database",
    cls=MutuallyExclusiveOption,
    mutually_exclusive=["daemon", "polling"],
)
@click.option(
    "--num_workers",
    "-n",
    help="Number of workers to spawn for handling events",
    type=int,
    default=settings.NUM_WORKERS,
)
@click.option(
    "--bootstrap",
    "-b",
    is_flag=True,
    default=False,
    help="Bootstrap the database",
)
@click.option(
    "--monitor",
    "-m",
    is_flag=True,
    default=False,
    help="Show a terminal monitor of sync events (needs -d or --wal)",
)
def main(
    config: str,
    schema_url: str,
    s3_schema_url: str,
    daemon: bool,
    host: str,
    password: bool,
    port: int,
    sslmode: str,
    sslrootcert: str,
    user: str,
    verbose: bool,
    version: bool,
    analyze: bool,
    num_workers: int,
    polling: bool,
    producer: bool,
    consumer: bool,
    bootstrap: bool,
    wal: bool,
    monitor: bool,
) -> None:
    """Main application syncer."""
    if version:
        sys.stdout.write(f"Version: {__version__}\n")
        return

    # Click's mutually-exclusive option handler only sees options supplied on
    # the command line. The defaults for these flags can also come from
    # POLLING and WAL environment variables, so validate their final values
    # here as well.
    if polling and wal:
        raise click.UsageError(
            "POLLING and WAL cannot both be enabled. "
            "Set only one of them to true."
        )

    kwargs: dict = {
        "user": user,
        "host": host,
        "port": port,
        "sslmode": sslmode,
        "sslrootcert": sslrootcert,
    }
    if password:
        kwargs["password"] = click.prompt(
            "Password",
            type=str,
            hide_input=True,
        )
    kwargs: dict = {
        key: value for key, value in kwargs.items() if value is not None
    }

    if not config and not schema_url and not s3_schema_url:
        raise click.UsageError(
            "You must provide either --config (or SCHEMA env var) or "
            "--schema-url (or SCHEMA_URL env var) or "
            "--s3-schema-url (or S3_SCHEMA_URL env var)."
        )

    validate_config(
        config=config, schema_url=schema_url, s3_schema_url=s3_schema_url
    )

    show_settings(
        config=config, schema_url=schema_url, s3_schema_url=s3_schema_url
    )

    # MySQL and MariaDB are only supported in polling mode
    if daemon and IS_MYSQL_COMPAT:
        polling = True

    if producer:
        consumer = False
    elif consumer:
        producer = False
    else:
        consumer = producer = True

    if monitor:
        if polling:
            raise click.UsageError(
                "--monitor does not support polling mode "
                "(MySQL and MariaDB always use polling mode)."
            )
        if analyze or not (daemon or wal):
            raise click.UsageError("--monitor needs --daemon or --wal.")
        if not monitor_view.available():
            raise click.UsageError(
                "--monitor needs the rich package: "
                "pip install 'pgsync[monitor]'"
            )
        if not monitor_view.interactive():
            raise click.UsageError("--monitor needs an interactive terminal.")
        try:
            monitor_view.set_palette(
                monitor_view.palette(
                    settings.MONITOR_THEME, settings.MONITOR_COLORS
                )
            )
        except ValueError as e:
            raise click.UsageError(str(e))
        monitor_view.start()

    try:
        _run(
            config=config,
            schema_url=schema_url,
            s3_schema_url=s3_schema_url,
            daemon=daemon,
            verbose=verbose,
            analyze=analyze,
            num_workers=num_workers,
            polling=polling,
            producer=producer,
            consumer=consumer,
            bootstrap=bootstrap,
            wal=wal,
            kwargs=kwargs,
        )
    except BaseException:
        # restore the terminal before the traceback prints
        monitor_view.stop()
        raise


def _run(
    config: str,
    schema_url: str,
    s3_schema_url: str,
    daemon: bool,
    verbose: bool,
    analyze: bool,
    num_workers: int,
    polling: bool,
    producer: bool,
    consumer: bool,
    bootstrap: bool,
    wal: bool,
    kwargs: dict,
) -> None:
    mode: str = "trigger"
    if producer and not consumer:
        mode = "trigger producer"
    elif consumer and not producer:
        mode = "trigger consumer"

    # daemon mode: wait for Ctrl+C after the initial sync (see _wait_for_exit)
    wait: bool = False

    # WAL mode sets this after its stream starts (see interruptible_queries)
    if not wal:
        interruptible_queries()

    # the monitor shows the uptime: do not print the elapsed time into it
    with contextlib.nullcontext() if monitor_view.active() else Timer():
        if analyze:
            for doc in config_loader(
                config=config,
                schema_url=schema_url,
                s3_schema_url=s3_schema_url,
            ):
                sync: Sync = Sync(doc, verbose=verbose, **kwargs)
                sync.analyze()

        elif polling:
            # In polling mode, the app can run without replication slots or triggers.
            # However, this is not the preferred mode of operation.
            # It should be considered a workaround for running on a read-only cluster.
            while True:
                for doc in config_loader(
                    config=config,
                    schema_url=schema_url,
                    s3_schema_url=s3_schema_url,
                ):
                    sync: Sync = Sync(
                        doc, verbose=verbose, polling=True, **kwargs
                    )
                    sync.pull(polling=True)
                time.sleep(settings.POLL_INTERVAL)
        elif wal:
            syncs: t.List[Sync] = []
            for doc in config_loader(
                config=config,
                schema_url=schema_url,
                s3_schema_url=s3_schema_url,
            ):
                sync: Sync = Sync(
                    doc,
                    verbose=verbose,
                    wal=wal,
                    bootstrap=bootstrap,
                    **kwargs,
                )
                monitor_view.register(sync, "WAL")
                syncs.append(sync)

            # Start additional schema consumers in daemon threads
            # so all entries in the schema config are processed
            # concurrently.
            # Each Sync instance has its own
            # replication slot and database connection.
            threads: t.List[threading.Thread] = []
            for sync in syncs[1:]:
                thread = threading.Thread(
                    target=sync.wal_consumer,
                    daemon=True,
                )
                thread.start()
                threads.append(thread)

            # with more streams, a later stream could not start
            if len(syncs) == 1:
                syncs[0]._interruptible_after_start = True

            # Run the first consumer on the main thread so that
            # KeyboardInterrupt is handled naturally.
            if syncs:
                syncs[0].wal_consumer()
        else:
            tasks: t.List[asyncio.Task] = []
            for doc in config_loader(
                config=config,
                schema_url=schema_url,
                s3_schema_url=s3_schema_url,
            ):
                sync: Sync = Sync(
                    doc,
                    verbose=verbose,
                    num_workers=num_workers,
                    producer=producer,
                    consumer=consumer,
                    bootstrap=bootstrap,
                    **kwargs,
                )
                monitor_view.register(sync, mode)
                sync.pull()
                if daemon:
                    sync.receive()
                    tasks.extend(sync.tasks)

            if settings.USE_ASYNC:
                event_loop: asyncio.AbstractEventLoop = (
                    asyncio.get_event_loop()
                )
                event_loop.run_until_complete(asyncio.gather(*tasks))
                event_loop.close()
            elif daemon:
                wait = True

    # after the Timer block, so the elapsed time of the initial sync prints
    if wait:
        _wait_for_exit()


def _wait_for_exit() -> None:
    """Wait for Ctrl+C while the workers run, then exit at once.

    Otherwise Ctrl+C lands in threading._shutdown and prints a traceback.
    """
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        # os._exit skips atexit: restore the terminal and flush the logs first
        monitor_view.stop()
        logging.shutdown()
        sys.stderr.write("\nAborted!\n")
        sys.stderr.flush()
        os._exit(1)


if __name__ == "__main__":
    main()
