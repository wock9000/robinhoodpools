"""Durable owner and position accounting for the LP market index.

The projection deliberately treats unknown history, identity, prices, traces and
transaction costs as unknown.  It never turns a missing observation into a zero.
All raw token arithmetic is performed with Python integers; floats are used only
for already-priced USD presentation values.
"""

from __future__ import annotations

from collections import OrderedDict, defaultdict, deque
from collections.abc import Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from functools import lru_cache
from itertools import chain, groupby, islice
import json
import logging
import math
import multiprocessing
from multiprocessing.synchronize import Event
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterable, Iterator, NamedTuple, Sequence

from .lp_math import principal_raw
from .lp_market_protocols import core_position_key
from .lp_market_store import _insert_rows, state_json_digest
from .lp_owner_rollup import (
    DEFAULT_RESERVE_BYTES, RollupReplica, install_journal, prune_journal, release_journal,
)


logger = logging.getLogger(__name__)


_ZERO_ADDRESS = "0x" + "0" * 40
_SCHEMA_VERSION = 3
_MAX_LIMIT = 200
_MISSING = object()
# Each retained position is only (liquidity, lower tick, upper tick). Pools
# beyond the global position budget are valued from the cursor but not cached.
_POOL_INVENTORY_CACHE_POOLS = 128
_POOL_INVENTORY_CACHE_POSITIONS = 100_000
_POOL_RESULT_CACHE_ENTRIES = 512
_IDENTITY_BOOTSTRAP_EVENTS = 4096
_IDENTITY_BOOTSTRAP_KEYS = 256
_IDENTITY_BOOTSTRAP_PAGE = 256
_PENDING_PREPARATION_SECONDS = 0.2
_PENDING_TRANSACTION_SECONDS = 2.0
_IDENTITY_PUBLICATION_SECONDS = 1.0
_POSITION_INTEREST_LIMIT = 2048
_POSITION_INTEREST_SECONDS = 180.0
_PREPARATION_SNAPSHOT_SECONDS = 15.0
_PREPARATION_PROGRESS_STEPS = 1_000
_PREPARATION_SNAPSHOT_MAX_SECONDS = 300.0
_PREPARATION_EVENTS_PER_SECOND = 2_000.0
_DEFER_RETRY_BASE_SECONDS = 60.0
_DEFER_RETRY_MAX_SECONDS = 3_600.0
_DEFER_REGISTRY_LIMIT = 4_096
# Prepare cost is dominated by random event reads: a 10k-event replay costs
# about as much as a thousand typical positions. A pass admits cheap replays
# first and spends at most this many events on the rest, so a churning whale
# cannot occupy the workers pass after pass while the backlog waits.
_PASS_EVENT_BUDGET = 4_000
_OVER_BUDGET_INTERVAL_SECONDS = 120.0
_EXPENSIVE_POSITION_EVENTS = 1_000
_REPLAY_COOLDOWN_SECONDS_PER_EVENT = 0.1
_REPLAY_COOLDOWN_MAX_SECONDS = 3_600.0
_REPLAY_COST_CACHE_LIMIT = 8_192
# Rows fetched per step while streaming a position's history.
_EVENT_FETCH_ROWS = 512
# Replay cost is the number of events a prepare re-reads. Appends only re-read
# their unprojected tail and cost-only rows re-read nothing. Counting stops one
# past the budget: a 70k-event history is over budget whether it has 5k or 70k
# events, and counting it exactly every pass cost more than the pass itself.
_REPLAY_EVENTS_SQL = (
    "CASE WHEN cost_only THEN 0 ELSE ("
    "SELECT COUNT(*) FROM (SELECT 1 FROM lp_accounting_event_keys k "
    "WHERE k.position_key=lp_accounting_pending.position_key "
    f"LIMIT {_PASS_EVENT_BUDGET + 1}))"
    "-CASE WHEN append_only THEN ("
    "SELECT COUNT(*) FROM (SELECT 1 FROM lp_accounting_effects x "
    "WHERE x.position_key=lp_accounting_pending.position_key "
    f"LIMIT {_PASS_EVENT_BUDGET + 1})) ELSE 0 END END"
)
# A queued replay whose newest mapped event orders after the published state
# supersedes that state.  SQL twin of AccountBook._projection_state: q is the
# lp_accounting_pending row and p the lp_accounting_positions row.
_QUEUED_AFTER_PUBLISHED_SQL = (
    "(q.priority_block>p.last_block OR (q.priority_block=p.last_block AND "
    "(q.priority_tx_index>p.last_tx_index OR (q.priority_tx_index=p.last_tx_index "
    "AND q.priority_log_index>p.last_log_index))))"
)
_STALE_POSITION_SQL = (
    "EXISTS(SELECT 1 FROM lp_accounting_pending q "
    "JOIN lp_accounting_positions p ON p.position_key=q.position_key "
    "WHERE q.position_key={key} AND q.cost_only=0 AND "
    + _QUEUED_AFTER_PUBLISHED_SQL + ")"
)
_STALE_POSITION_KEYS_SQL = (
    "SELECT q.position_key FROM lp_accounting_pending q "
    "JOIN lp_accounting_positions p ON p.position_key=q.position_key "
    "WHERE q.cost_only=0 AND " + _QUEUED_AFTER_PUBLISHED_SQL
)
_OWNER_ACTIVITY_WINDOWS = ("1h", "24h", "7d", "30d", "all")
_OWNER_ACTIVITY_PROTOCOLS = ("", "v2", "v3", "v4")
_OWNER_ACTIVITY_INTERVAL_SECONDS = 600.0
_OWNER_ACTIVITY_SNAPSHOT_SECONDS = 1_800.0
# Each finished view holds one row dict per identity; six is every window
# for the default protocol plus one.
_OWNER_ACTIVITY_VIEW_LIMIT = 6
# Component sums per (identity, protocol, tier). Nullable sums stay None when
# no episode contributed, matching SQL SUM over an all-NULL group.
_OWNER_ACTIVITY_FIELDS = (
    "episodes", "closed", "gross_null", "gross_sum", "gas_sum", "gas_null",
    "fee_incomplete", "fees_null", "fees_sum", "observed_fees",
    "observed_fee_episodes", "complete_fee_episodes", "pricing_incomplete",
    "deposit_null", "proceeds_null", "volume_sum", "closed_gross_null", "wins",
    "complete_episodes", "activity_at", "retention_at", "positions",
    "open_positions",
)
_CUSTODY_ACTIVITY_FIELDS = (
    "episodes", "closed", "pricing_incomplete", "deposit_null",
    "proceeds_null", "volume_sum", "activity_at", "retention_at",
    "owner_present", "positions", "open_positions",
)
_GAS_ACTIVITY_FIELDS = ("pairs", "known", "gas_sum")
_ACTIVITY_NULLABLE_SUMS = frozenset({
    "gross_sum", "gas_sum", "fees_sum", "observed_fees", "volume_sum",
})
_ACTIVITY_FIELDS_BY_KIND = {
    "owner": _OWNER_ACTIVITY_FIELDS,
    "custody": _CUSTODY_ACTIVITY_FIELDS,
    "gas": _GAS_ACTIVITY_FIELDS,
}


class PreparationDeadlineError(RuntimeError):
    """A bounded preparation snapshot ran out of time for one position."""


def _snapshot_deadline_error(exc: BaseException) -> bool:
    message = str(exc)
    return (
        isinstance(exc, PreparationDeadlineError)
        or message == "interrupted"
        or message.endswith("exceeded its deadline")
    )


class _PoolInventory(NamedTuple):
    """Compact immutable inputs needed to revalue one pool's open positions.

    ``positions`` already excludes rows whose published state is superseded
    by queued canonical events; ``stale_positions`` counts those exclusions.
    """

    positions: tuple[tuple[int | None, int | None, int | None], ...]
    lp_count: int
    history_complete: bool
    stale_positions: int



_SCHEMA = """
CREATE TABLE IF NOT EXISTS lp_accounting_event_keys (
    event_id INTEGER PRIMARY KEY,
    position_key TEXT NOT NULL,
    token_id TEXT
);
CREATE INDEX IF NOT EXISTS lp_accounting_event_keys_position
    ON lp_accounting_event_keys(position_key, event_id);
CREATE INDEX IF NOT EXISTS lp_accounting_event_keys_token
    ON lp_accounting_event_keys(token_id, position_key);

CREATE TABLE IF NOT EXISTS lp_ownership_intervals (
    position_key TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    token_id TEXT,
    owner TEXT NOT NULL,
    custody TEXT,
    identity_basis TEXT NOT NULL,
    acquired_by TEXT NOT NULL,
    start_block INTEGER NOT NULL,
    start_tx_index INTEGER NOT NULL,
    start_log_index INTEGER NOT NULL,
    start_timestamp INTEGER NOT NULL,
    end_block INTEGER,
    end_tx_index INTEGER,
    end_log_index INTEGER,
    end_timestamp INTEGER,
    complete INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY(position_key, ordinal)
);
CREATE INDEX IF NOT EXISTS lp_ownership_intervals_owner
    ON lp_ownership_intervals(owner, start_timestamp, end_timestamp);
CREATE INDEX IF NOT EXISTS lp_ownership_intervals_custody
    ON lp_ownership_intervals(custody) WHERE custody IS NOT NULL;
CREATE INDEX IF NOT EXISTS lp_ownership_intervals_owner_end
    ON lp_ownership_intervals(owner,end_block DESC,end_tx_index DESC,end_log_index DESC)
    WHERE end_block IS NOT NULL;

CREATE TABLE IF NOT EXISTS lp_accounting_positions (
    position_key TEXT PRIMARY KEY,
    token_id TEXT,
    pool_id TEXT,
    protocol TEXT,
    owner TEXT,
    custody TEXT,
    identity_basis TEXT,
    tick_lower INTEGER,
    tick_upper INTEGER,
    liquidity TEXT,
    liquidity_known INTEGER NOT NULL,
    pending_principal0 TEXT,
    pending_principal1 TEXT,
    pending_known INTEGER NOT NULL,
    tokens_owed0 TEXT,
    tokens_owed1 TEXT,
    owed_known INTEGER NOT NULL,
    active_episode_id TEXT,
    status TEXT NOT NULL,
    history_complete INTEGER NOT NULL,
    first_block INTEGER NOT NULL,
    first_timestamp INTEGER NOT NULL,
    last_block INTEGER NOT NULL,
    last_tx_index INTEGER NOT NULL,
    last_log_index INTEGER NOT NULL,
    last_timestamp INTEGER NOT NULL,
    principal0 TEXT,
    principal1 TEXT,
    principal_usd REAL,
    uncollected_fees_usd REAL,
    equity_usd REAL,
    valuation_block INTEGER,
    valuation_timestamp INTEGER,
    valuation_basis TEXT,
    state_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS lp_accounting_positions_owner
    ON lp_accounting_positions(owner, status, last_timestamp);
CREATE INDEX IF NOT EXISTS lp_accounting_positions_custody
    ON lp_accounting_positions(custody, status, last_timestamp);
CREATE INDEX IF NOT EXISTS lp_accounting_positions_pool
    ON lp_accounting_positions(pool_id, status, last_timestamp);
CREATE INDEX IF NOT EXISTS lp_accounting_positions_active_inventory
    ON lp_accounting_positions(
        pool_id,owner,custody,protocol,liquidity,liquidity_known,
        tick_lower,tick_upper,principal_usd,history_complete
    ) WHERE active_episode_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS lp_accounting_positions_active_replay
    ON lp_accounting_positions(
        pool_id,position_key,last_block,last_tx_index,last_log_index,
        protocol,liquidity,liquidity_known,tick_lower,tick_upper
    ) WHERE active_episode_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS lp_accounting_positions_owner_active_key
    ON lp_accounting_positions(owner,position_key)
    WHERE active_episode_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS lp_accounting_episodes (
    id TEXT PRIMARY KEY,
    position_key TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    token_id TEXT,
    pool_id TEXT,
    protocol TEXT,
    owner TEXT,
    custody TEXT,
    identity_basis TEXT,
    tick_lower INTEGER,
    tick_upper INTEGER,
    opened_block INTEGER NOT NULL,
    opened_tx_index INTEGER NOT NULL,
    opened_log_index INTEGER NOT NULL,
    opened_at INTEGER NOT NULL,
    closed_block INTEGER,
    closed_tx_index INTEGER,
    closed_log_index INTEGER,
    closed_at INTEGER,
    last_timestamp INTEGER NOT NULL,
    status TEXT NOT NULL,
    history_complete INTEGER NOT NULL,
    identity_complete INTEGER NOT NULL,
    transferred_basis INTEGER NOT NULL,
    ambiguous_reentry INTEGER NOT NULL,
    trace_complete INTEGER NOT NULL,
    claims_complete INTEGER NOT NULL,
    cashflow_complete INTEGER NOT NULL,
    pricing_complete INTEGER NOT NULL,
    fees_complete INTEGER NOT NULL,
    deposit0 TEXT NOT NULL,
    deposit1 TEXT NOT NULL,
    proceeds0 TEXT NOT NULL,
    proceeds1 TEXT NOT NULL,
    principal_withdrawal0 TEXT NOT NULL,
    principal_withdrawal1 TEXT NOT NULL,
    fees0 TEXT NOT NULL,
    fees1 TEXT NOT NULL,
    deposit_usd REAL,
    proceeds_usd REAL,
    withdrawal_usd REAL,
    fees_usd REAL,
    close_price0_usd REAL,
    close_price1_usd REAL,
    current_equity_usd REAL,
    lp_value_usd REAL,
    hold_value_usd REAL,
    lp_vs_hold_usd REAL,
    gross_pnl_usd REAL,
    gas_usd REAL,
    net_pnl_usd REAL,
    return_pct REAL,
    accounting_basis TEXT NOT NULL,
    qualifiers TEXT NOT NULL,
    UNIQUE(position_key, ordinal)
);
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_owner
    ON lp_accounting_episodes(owner, closed_at, opened_at);
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_custody
    ON lp_accounting_episodes(custody, closed_at, opened_at);
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_pool
    ON lp_accounting_episodes(pool_id, closed_at, opened_at);
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_last_timestamp
    ON lp_accounting_episodes(last_timestamp);
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_owner_window_cover
    ON lp_accounting_episodes(
        last_timestamp,owner,custody,protocol,pool_id,position_key,closed_at,status,
        id,gross_pnl_usd,gas_usd,history_complete,fees_complete,pricing_complete,
        fees_usd,deposit_usd,proceeds_usd
    );
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_closed_order
    ON lp_accounting_episodes(
        closed_at DESC, opened_block DESC,
        opened_tx_index DESC, opened_log_index DESC
    ) WHERE closed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS lp_accounting_episodes_owner_position
    ON lp_accounting_episodes(owner,position_key);

CREATE TABLE IF NOT EXISTS lp_accounting_replay_identities (
    position_key TEXT PRIMARY KEY,
    episode_ordinal INTEGER NOT NULL,
    episodes TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lp_accounting_effects (
    event_id INTEGER PRIMARY KEY,
    position_key TEXT NOT NULL,
    episode_id TEXT,
    owner TEXT,
    custody TEXT,
    tx_hash TEXT NOT NULL,
    block_number INTEGER NOT NULL,
    tx_index INTEGER NOT NULL,
    log_index INTEGER NOT NULL,
    timestamp INTEGER NOT NULL,
    kind TEXT NOT NULL,
    deposit0 TEXT,
    deposit1 TEXT,
    proceeds0 TEXT,
    proceeds1 TEXT,
    principal_withdrawal0 TEXT,
    principal_withdrawal1 TEXT,
    fees0 TEXT,
    fees1 TEXT,
    deposit_usd REAL,
    proceeds_usd REAL,
    withdrawal_usd REAL,
    fees_usd REAL,
    exact INTEGER NOT NULL,
    basis TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS lp_accounting_effects_position
    ON lp_accounting_effects(position_key, block_number, tx_index, log_index);
CREATE INDEX IF NOT EXISTS lp_accounting_effects_episode
    ON lp_accounting_effects(episode_id, tx_hash);
CREATE INDEX IF NOT EXISTS lp_accounting_effects_tx
    ON lp_accounting_effects(tx_hash, episode_id);
CREATE TABLE IF NOT EXISTS lp_accounting_claims (
    position_key TEXT PRIMARY KEY,
    epoch INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    position_last_block INTEGER NOT NULL,
    position_last_tx_index INTEGER NOT NULL,
    position_last_log_index INTEGER NOT NULL,
    liquidity TEXT NOT NULL,
    sqrt_price_x96 TEXT NOT NULL,
    tick INTEGER NOT NULL,
    price0_usd REAL,
    price1_usd REAL,
    claim0 TEXT NOT NULL,
    claim1 TEXT NOT NULL,
    position_state_digest TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS lp_accounting_claims_block
    ON lp_accounting_claims(block_number);


CREATE TABLE IF NOT EXISTS lp_accounting_tx_costs (
    tx_hash TEXT PRIMARY KEY,
    payer TEXT,
    owner TEXT,
    position_key TEXT,
    episode_id TEXT,
    gas_usd REAL,
    attribution TEXT NOT NULL,
    block_number INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS lp_accounting_tx_costs_owner
    ON lp_accounting_tx_costs(owner, block_number);
-- Owner-first: the owners gas probe walks scoped (owner,tx_hash) pairs in
-- sorted order, so a tx_hash-first key degenerates into random probes.
CREATE INDEX IF NOT EXISTS lp_accounting_tx_costs_owner_gas_cover
    ON lp_accounting_tx_costs(owner, tx_hash, gas_usd);
DROP INDEX IF EXISTS lp_accounting_tx_costs_gas_cover;

CREATE TABLE IF NOT EXISTS lp_accounting_pending (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    position_key TEXT NOT NULL UNIQUE,
    generation INTEGER NOT NULL,
    append_only INTEGER NOT NULL DEFAULT 0,
    cost_only INTEGER NOT NULL DEFAULT 0,
    requested_revision INTEGER NOT NULL,
    requested_epoch INTEGER NOT NULL,
    priority_block INTEGER NOT NULL,
    priority_tx_index INTEGER NOT NULL,
    priority_log_index INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS lp_accounting_pending_recent
    ON lp_accounting_pending(
        priority_block DESC,priority_tx_index DESC,priority_log_index DESC,id DESC
    );
CREATE TABLE IF NOT EXISTS lp_accounting_pending_costs (
    position_key TEXT NOT NULL
        REFERENCES lp_accounting_pending(position_key) ON DELETE CASCADE,
    tx_hash TEXT NOT NULL,
    PRIMARY KEY(position_key,tx_hash)
) WITHOUT ROWID;


CREATE TABLE IF NOT EXISTS lp_accounting_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Owner aggregates rolled up off the writer. One row per identity, episode
-- protocol and recency tier; a window sums the tiers inside it. Gas rows
-- count (owner, transaction) pairs of episodes still awaiting attribution.
CREATE TABLE IF NOT EXISTS lp_accounting_owner_activity (
    kind TEXT NOT NULL,
    identity TEXT NOT NULL,
    protocol TEXT NOT NULL,
    tier INTEGER NOT NULL,
    values_json TEXT NOT NULL,
    PRIMARY KEY(kind,identity,protocol,tier)
) WITHOUT ROWID;

"""

_EVENT_COLUMNS = (
    "id", "block_number", "tx_hash", "tx_index", "log_index", "timestamp",
    "pool_id", "protocol", "kind", "owner", "custody", "token_id",
    "tick_lower", "tick_upper", "liquidity_delta", "amount0", "amount1",
    "fee_amount0", "fee_amount1", "cashflow0", "cashflow1", "price0_usd",
    "price1_usd", "fees_usd", "deposit_usd", "withdrawal_usd",
    "accounting_basis", "identity_basis", "data",
)
_EVENT_SELECT = ",".join(f"e.{name}" for name in _EVENT_COLUMNS)
_EFFECT_COLUMNS = (
    "event_id", "position_key", "episode_id", "owner", "custody", "tx_hash",
    "block_number", "tx_index", "log_index", "timestamp", "kind", "deposit0",
    "deposit1", "proceeds0", "proceeds1", "principal_withdrawal0",
    "principal_withdrawal1", "fees0", "fees1", "deposit_usd", "proceeds_usd",
    "withdrawal_usd", "fees_usd", "exact", "basis",
)
_EFFECT_MUTABLE_COLUMNS = _EFFECT_COLUMNS[1:]
_EFFECT_WRITE_PREFIX = f"INSERT INTO lp_accounting_effects({','.join(_EFFECT_COLUMNS)})"
_EFFECT_WRITE_SUFFIX = (
    " ON CONFLICT(event_id) DO UPDATE SET "
    + ",".join(
        f"{column}=excluded.{column}" for column in _EFFECT_MUTABLE_COLUMNS
    )
    + " WHERE ("
    + " OR ".join(
        f"{column} IS NOT excluded.{column}"
        for column in _EFFECT_MUTABLE_COLUMNS
    )
    + ") AND (lp_accounting_effects.position_key=excluded.position_key "
    "OR EXISTS (SELECT 1 FROM lp_accounting_event_keys k "
    "WHERE k.event_id=excluded.event_id "
    "AND k.position_key=excluded.position_key))"
)


def _dict_rows(cursor: sqlite3.Cursor) -> list[dict[str, Any]]:
    names = [item[0] for item in cursor.description or ()]
    return [dict(zip(names, row)) for row in cursor]


class _ReplayWrites:
    """Coalesce and pre-diff a full replay or a proven append."""

    _GROUPS = {
        "ownership": (
            "lp_ownership_intervals",
            lambda row: (str(row[0]), int(row[1])),
            "DELETE FROM lp_ownership_intervals WHERE position_key=? AND ordinal=?",
        ),
        "episodes": (
            "lp_accounting_episodes",
            lambda row: str(row[0]),
            "DELETE FROM lp_accounting_episodes WHERE id=?",
        ),
        "effects": (
            "lp_accounting_effects",
            lambda row: int(row[0]),
            "DELETE FROM lp_accounting_effects WHERE event_id=? AND position_key=?",
        ),
        "positions": (
            "lp_accounting_positions",
            lambda row: str(row[0]),
            "DELETE FROM lp_accounting_positions WHERE position_key=?",
        ),
    }

    def __init__(self, position_key: str, *, append_only: bool = False) -> None:
        self.position_key = position_key
        self._append_only = bool(append_only)
        self._statements: dict[str, tuple[str, str]] = {}
        self._rows: dict[str, dict[Any, tuple[Any, ...]]] = {
            group: {} for group in self._GROUPS
        }
        self._prepared_deletes: dict[str, list[tuple[Any, ...]]] | None = None
        self._prepared_rows: dict[str, list[tuple[Any, ...]]] | None = None
        self._affected_txs: set[str] = set()
        self._changed_episodes: set[str] = set()
        self._gas_changed_episodes: set[str] = set()
        self.episode_ids: dict[tuple[int, int, int], tuple[str, int]] = {}

    def restore_episode_identity(
        self, conn: sqlite3.Connection, state: dict[str, Any],
    ) -> None:
        """Keep persisted episode IDs when backfill adds earlier boundaries."""
        if self._append_only:
            return
        ordinal = int(state.get("episode_ordinal") or 0)
        prior = conn.execute(
            "SELECT json_extract(state_json,'$.episode_ordinal') "
            "FROM lp_accounting_positions WHERE position_key=?", (self.position_key,),
        ).fetchone()
        if prior is not None:
            ordinal = max(ordinal, int(prior[0] or 0))
        saved = conn.execute(
            "SELECT episode_ordinal,episodes FROM lp_accounting_replay_identities "
            "WHERE position_key=?", (self.position_key,),
        ).fetchone()
        if saved is not None:
            ordinal = max(ordinal, int(saved[0]))
            for row in json.loads(saved[1]):
                self.episode_ids[(int(row[2]), int(row[3]), int(row[4]))] = (
                    str(row[0]), int(row[1]),
                )
        for row in conn.execute(
            "SELECT id,ordinal,opened_block,opened_tx_index,opened_log_index "
            "FROM lp_accounting_episodes WHERE position_key=?", (self.position_key,),
        ):
            self.episode_ids[(int(row[2]), int(row[3]), int(row[4]))] = (
                str(row[0]), int(row[1]),
            )
            ordinal = max(ordinal, int(row[1]))
        state["episode_ordinal"] = ordinal

    def add(
        self, group: str, key: Any, prefix: str, row: tuple[Any, ...],
        *, suffix: str = "",
    ) -> None:
        if self._prepared_rows is not None:
            raise RuntimeError("cannot append to a prepared replay")
        prior = self._statements.get(group)
        if prior is None:
            self._statements[group] = (prefix, suffix)
        elif prior[0] != prefix or prior[1] != suffix:
            raise RuntimeError(f"conflicting replay statement for {group}")
        self._rows[group][key] = row

    def prepare(self, conn: sqlite3.Connection) -> None:
        """Load and diff existing rows on the caller's consistent snapshot."""
        if self._prepared_rows is not None:
            return
        deletes: dict[str, list[tuple[Any, ...]]] = {
            group: [] for group in self._GROUPS
        }
        changed: dict[str, list[tuple[Any, ...]]] = {
            group: [] for group in self._GROUPS
        }
        owner_changed_episodes: set[str] = set()
        for group in ("ownership", "episodes", "positions"):
            table, row_key, _delete_sql = self._GROUPS[group]
            desired = self._rows[group]
            if self._append_only and group == "ownership":
                existing = {}
                ordinals = sorted(int(key[1]) for key in desired)
                for batch in _batches(ordinals):
                    marks = ",".join("?" for _ in batch)
                    existing.update({
                        row_key(row): tuple(row)
                        for row in conn.execute(
                            f"SELECT * FROM {table} WHERE position_key=? "
                            f"AND ordinal IN ({marks})",
                            (self.position_key, *batch),
                        ).fetchall()
                    })
            elif self._append_only and group == "episodes":
                existing = {}
                for batch in _batches(sorted(desired)):
                    marks = ",".join("?" for _ in batch)
                    existing.update({
                        row_key(row): tuple(row)
                        for row in conn.execute(
                            f"SELECT * FROM {table} WHERE id IN ({marks})",
                            batch,
                        ).fetchall()
                    })
            else:
                existing = {
                    row_key(row): tuple(row)
                    for row in conn.execute(
                        f"SELECT * FROM {table} WHERE position_key=?",
                        (self.position_key,),
                    ).fetchall()
                }
            stale = [] if self._append_only else sorted(
                existing.keys() - desired.keys()
            )
            deletes[group] = [
                key if isinstance(key, tuple) else (key,) for key in stale
            ]
            if group == "episodes":
                # Valuation and costs (columns 44:52) are derived after
                # publication. Cleared replay placeholders must not dirty
                # otherwise unchanged episodes.
                changed_keys = [
                    key for key, row in desired.items()
                    if (prior := existing.get(key)) is None
                    or prior[:44] != row[:44] or prior[52:] != row[52:]
                ]
            else:
                changed_keys = [
                    key for key, row in desired.items()
                    if existing.get(key) != row
                ]
            changed[group] = [
                (
                    desired[key][:44] + existing[key][44:52] + desired[key][52:]
                    if group == "episodes" and key in existing
                    else desired[key]
                )
                for key in changed_keys
            ]
            if group == "episodes":
                self._changed_episodes.update(
                    str(key) for key in changed_keys
                )
                owner_changed_episodes.update(
                    str(key) for key in changed_keys
                    if key not in existing
                    or existing[key][6] != desired[key][6]
                )

        desired_effects = self._rows["effects"]
        desired_pairs = {
            (str(row[2]), str(row[5]))
            for row in desired_effects.values()
            if row[2] is not None
        }
        existing_pairs: set[tuple[str, str]] = set()
        remaining_ids = set(desired_effects)
        changed_effects: list[int] = []
        stale_effects: list[int] = []
        columns = ",".join(_EFFECT_COLUMNS)
        if self._append_only:
            for batch in _batches(sorted(desired_effects)):
                marks = ",".join("?" for _ in batch)
                existing = {
                    int(row[0]): tuple(row) for row in conn.execute(
                        f"SELECT {columns} FROM lp_accounting_effects "
                        f"WHERE event_id IN ({marks})", batch,
                    )
                }
                existing_pairs.update(
                    (str(row[2]), str(row[5]))
                    for row in existing.values()
                    if row[2] is not None
                )
                for event_id, prior in existing.items():
                    desired = desired_effects[event_id]
                    remaining_ids.discard(event_id)
                    if prior == desired:
                        continue
                    changed_effects.append(event_id)
                    if prior[5]:
                        self._affected_txs.add(str(prior[5]))
                    if prior[2] and prior[2] != desired[2]:
                        self._changed_episodes.add(str(prior[2]))
                    if desired[5]:
                        self._affected_txs.add(str(desired[5]))
            for event_id in sorted(remaining_ids):
                changed_effects.append(event_id)
                desired = desired_effects[event_id]
                if desired[5]:
                    self._affected_txs.add(str(desired[5]))
            # A new event can share a transaction with an earlier effect in
            # the same episode. Gas is per transaction, so only a genuinely
            # new episode/transaction membership changes its total.
            for episode_id, tx_hash in desired_pairs:
                if conn.execute(
                    "SELECT 1 FROM lp_accounting_effects "
                    "WHERE episode_id=? AND tx_hash=? LIMIT 1",
                    (episode_id, tx_hash),
                ).fetchone() is not None:
                    existing_pairs.add((episode_id, tx_hash))
        else:
            # Stream the position range instead of retaining a second full
            # history of Python rows and probing every effect by primary key.
            for row in conn.execute(
                f"SELECT {columns} FROM lp_accounting_effects WHERE position_key=?",
                (self.position_key,),
            ):
                event_id = int(row[0])
                desired = desired_effects.get(event_id)
                if row[2] is not None:
                    existing_pairs.add((str(row[2]), str(row[5])))
                if desired is None:
                    stale_effects.append(event_id)
                    if row[5]:
                        self._affected_txs.add(str(row[5]))
                    if row[2]:
                        self._changed_episodes.add(str(row[2]))
                    continue
                remaining_ids.discard(event_id)
                if tuple(row) != desired:
                    changed_effects.append(event_id)
                    if row[5]:
                        self._affected_txs.add(str(row[5]))
                    if row[2] and row[2] != desired[2]:
                        self._changed_episodes.add(str(row[2]))
                    if desired[5]:
                        self._affected_txs.add(str(desired[5]))
            # A newly mapped event may still belong to another position.
            # Preserve that prior transaction's attribution when moving it.
            for batch in _batches(sorted(remaining_ids)):
                marks = ",".join("?" for _ in batch)
                existing = {
                    int(row[0]): tuple(row) for row in conn.execute(
                        f"SELECT {columns} FROM lp_accounting_effects "
                        f"WHERE event_id IN ({marks})", batch,
                    )
                }
                for event_id in batch:
                    desired = desired_effects[event_id]
                    prior = existing.get(event_id)
                    if prior == desired:
                        continue
                    changed_effects.append(event_id)
                    if prior is not None:
                        if prior[2] is not None:
                            existing_pairs.add((str(prior[2]), str(prior[5])))
                        if prior[5]:
                            self._affected_txs.add(str(prior[5]))
                        if prior[2] and prior[2] != desired[2]:
                            self._changed_episodes.add(str(prior[2]))
                    if desired[5]:
                        self._affected_txs.add(str(desired[5]))
        deletes["effects"] = [
            (event_id, self.position_key) for event_id in sorted(stale_effects)
        ]
        changed["effects"] = [
            desired_effects[event_id] for event_id in sorted(changed_effects)
        ]
        if desired_effects and not self._append_only:
            # Receipt or price enrichment can change gas without changing any
            # LP effect. Retain those dependencies instead of waiting for a
            # later liquidity action to refresh transaction attribution.
            self._affected_txs.update(str(row[0]) for row in conn.execute(
                "SELECT observed.tx_hash FROM (SELECT DISTINCT tx_hash "
                "FROM lp_accounting_effects WHERE position_key=? AND tx_hash<>'') observed "
                "LEFT JOIN transactions t ON t.tx_hash=observed.tx_hash "
                "LEFT JOIN lp_accounting_tx_costs c ON c.tx_hash=observed.tx_hash "
                "WHERE c.tx_hash IS NULL OR (t.tx_hash IS NOT NULL AND "
                "(c.payer IS NOT t.payer OR c.gas_usd IS NOT t.gas_usd))",
                (self.position_key,),
            ))
        self._gas_changed_episodes.update(
            episode_id
            for episode_id, _tx_hash in existing_pairs ^ desired_pairs
        )
        for batch in _batches(sorted(owner_changed_episodes)):
            marks = ",".join("?" for _ in batch)
            self._affected_txs.update(str(row[0]) for row in conn.execute(
                "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                f"WHERE episode_id IN ({marks}) AND tx_hash<>''",
                batch,
            ).fetchall())
        self._prepared_deletes = deletes
        self._prepared_rows = changed
        self._rows.clear()
        self.episode_ids.clear()

    @property
    def gas_changed_episode_ids(self) -> set[str]:
        return set(self._gas_changed_episodes)

    def flush(
        self, conn: sqlite3.Connection,
    ) -> tuple[set[str], set[str]]:
        if self._prepared_rows is None or self._prepared_deletes is None:
            self.prepare(conn)
        assert self._prepared_rows is not None
        assert self._prepared_deletes is not None
        for group in ("effects", "ownership", "episodes", "positions"):
            delete_rows = self._prepared_deletes[group]
            if delete_rows:
                conn.executemany(self._GROUPS[group][2], delete_rows)
            changed_rows = self._prepared_rows[group]
            statement = self._statements.get(group)
            if changed_rows and statement is not None:
                prefix, suffix = statement
                _insert_rows(
                    conn, prefix, changed_rows,
                    columns=len(changed_rows[0]), suffix=suffix,
                )
        conn.execute(
            "DELETE FROM lp_accounting_replay_identities WHERE position_key=?",
            (self.position_key,),
        )
        return set(self._affected_txs), set(self._changed_episodes)


class _PreparedProjection(NamedTuple):
    position_key: str
    generation: int
    epoch: int
    writes: _ReplayWrites | None
    tx_hashes: tuple[str, ...]

class _PublishedProjection(NamedTuple):
    position_key: str
    pool_ids: set[str]
    tx_hashes: set[str]
    episode_ids: set[str]
    gas_episode_ids: set[str]
    refresh_position: bool


# Finished owner rows paired with the moment each leaves its window.
_RollupRows = tuple[tuple[dict[str, Any], int | None], ...]


class _PreparedIdentityHints(NamedTuple):
    position_key: str
    cursor: int
    next_cursor: int
    complete: bool
    epoch: int
    hints: tuple[tuple[str, str, str, str, str, int], ...]


class _PreparationReader:
    """Worker-local reader; cannot install schema or publish ledger changes."""

    def __init__(self, path: str, stop: Event | None = None) -> None:
        self._stop = stop
        self.path = Path(path).resolve()
        self._connection = sqlite3.connect(
            self.path.as_uri() + "?mode=ro", uri=True,
            isolation_level=None, timeout=5.0,
        )
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA query_only=ON")
        self._connection.create_function(
            "state_json_digest", 1, state_json_digest, deterministic=True,
        )
        cache_mib = max(1, int(os.environ.get("LP_SQLITE_PREPARE_CACHE_MIB", "64")))
        mmap_mib = max(1, int(os.environ.get("LP_SQLITE_MMAP_MIB", "1024")))
        self._connection.execute(f"PRAGMA cache_size=-{cache_mib * 1024}")
        self._connection.execute(f"PRAGMA mmap_size={mmap_mib * 1024**2}")

    def read(self) -> sqlite3.Connection:
        return self._connection

    @contextmanager
    def reader_snapshot(self, seconds: float | None = None):
        connection = self.read()
        if self._stop is not None and self._stop.is_set():
            raise PreparationDeadlineError("accounting preparation cancelled")
        if connection.in_transaction:
            yield connection
            return
        deadline = time.monotonic() + (
            _PREPARATION_SNAPSHOT_SECONDS
            if seconds is None
            else max(_PREPARATION_SNAPSHOT_SECONDS, float(seconds))
        )
        try:
            connection.execute("BEGIN")
            connection.set_progress_handler(
                lambda: int(
                    time.monotonic() >= deadline
                    or (self._stop is not None and self._stop.is_set())
                ),
                _PREPARATION_PROGRESS_STEPS,
            )
            yield connection
            if time.monotonic() >= deadline or (
                self._stop is not None and self._stop.is_set()
            ):
                raise PreparationDeadlineError(
                    "accounting preparation snapshot exceeded its deadline"
                )
        finally:
            try:
                connection.set_progress_handler(None, 0)
            finally:
                if connection.in_transaction:
                    connection.rollback()


_preparation_book: AccountBook | None = None
_rollup_replica: RollupReplica | None = None
_worker_temp_directory: Path | None = None


def _initialize_preparation_worker(
    path: str, stop: Event, reserve_bytes: int, temp_directory: str,
) -> None:
    global _preparation_book, _worker_temp_directory
    reader = _PreparationReader(path, stop)
    reader.read().execute(
        "PRAGMA temp_store_directory='" + temp_directory.replace("'", "''") + "'"
    )
    selected = reader.read().execute("PRAGMA temp_store_directory").fetchone()
    if selected is None or selected[0] != temp_directory:
        reader.read().close()
        raise RuntimeError("SQLite could not honor the worker temporary-file directory")
    _worker_temp_directory = Path(temp_directory)
    _preparation_book = AccountBook(
        reader, deferred=True, storage_reserve_bytes=reserve_bytes,
    )


def _prepare_in_worker(
    position_key: str, budget_scale: float = 1.0,
) -> _PreparedProjection | None:
    if _preparation_book is None:
        raise RuntimeError("accounting preparation worker is not initialized")
    return _preparation_book._prepare_pending(position_key, budget_scale)


def _owner_activity_in_worker(generation: int) -> dict[str, Any]:
    global _rollup_replica
    if _preparation_book is None:
        raise RuntimeError("accounting preparation worker is not initialized")
    if _rollup_replica is None:
        # The replica is a SQLite temporary database, so it lives in the
        # worker's temp_store_directory; its reserve guards that filesystem.
        _rollup_replica = RollupReplica(
            _worker_temp_directory or _preparation_book.store.path.parent,
            _preparation_book.store._stop,
            reserve_bytes=_preparation_book._storage_reserve_bytes,
        )
    try:
        _rollup_replica.synchronize(_preparation_book)
        snapshot = _preparation_book._owner_activity_snapshot(
            _rollup_replica.built_at, replica=_rollup_replica,
        )
        snapshot["requested_generation"] = generation
        return snapshot
    except BaseException as error:
        if not _snapshot_deadline_error(error) or _preparation_book._closing or (
            _preparation_book.store._stop is not None
            and _preparation_book.store._stop.is_set()
        ):
            _rollup_replica.close()
            _rollup_replica = None
        raise


def _batches(values: Sequence[Any], size: int = 500) -> Iterable[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start:start + size]


def _one(cursor: sqlite3.Cursor) -> dict[str, Any] | None:
    row = cursor.fetchone()
    if row is None:
        return None
    names = [item[0] for item in cursor.description or ()]
    return dict(zip(names, row))


def _json(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        if not value:
            return {}
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        if isinstance(parsed, dict):
            return parsed
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    return dict(value) if isinstance(value, Mapping) else {}


@lru_cache(maxsize=4096)
def _normalized_address(value: str) -> str | None:
    normalized = value.strip().lower()
    if len(normalized) == 40 and all(
        char in "0123456789abcdef" for char in normalized
    ):
        normalized = "0x" + normalized
    if len(normalized) != 42 or not normalized.startswith("0x"):
        return None
    if not all(char in "0123456789abcdef" for char in normalized[2:]):
        return None
    return normalized


def _address(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    if len(value) not in (40, 42):
        value = value.strip()
        if len(value) not in (40, 42):
            return None
    return _normalized_address(value)


def _raw_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        value = value.strip()
        if value and (value.isdecimal() or
                      (value[0] == "-" and value[1:].isdecimal())):
            return int(value)
    return None


def _finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _flag(value: Any) -> bool:
    return value is True or value == 1 or value == "1" or value == "true"


def _order(event: Mapping[str, Any]) -> tuple[int, int, int, int]:
    return (
        int(event.get("block_number") or 0),
        int(event.get("tx_index") or 0),
        int(event.get("log_index") or 0),
        int(event.get("id") or 0),
    )


def _event_position_state(data: Mapping[str, Any], side: str) -> Mapping[str, Any] | None:
    state = data.get(f"position_{side}")
    return state if isinstance(state, Mapping) else None


def _state_number(state: Mapping[str, Any] | None, *names: str) -> int | None:
    if state is None:
        return None
    for name in names:
        if name in state:
            return _raw_int(state.get(name))
    return None


def _token_value(amount0: int, amount1: int, price0: Any, price1: Any,
                 decimals0: int | None, decimals1: int | None) -> float | None:
    if amount0 == 0 and amount1 == 0:
        return 0.0
    p0, p1 = _finite_float(price0), _finite_float(price1)
    if (amount0 and (p0 is None or decimals0 is None)) or (
            amount1 and (p1 is None or decimals1 is None)):
        return None
    value = 0.0
    if amount0:
        value += amount0 * p0 / (10 ** decimals0)  # type: ignore[operator]
    if amount1:
        value += amount1 * p1 / (10 ** decimals1)  # type: ignore[operator]
    return value if math.isfinite(value) else None


def _sql_sum(left: float | None, right: float | None) -> float | None:
    """Add like SQL SUM: NULL contributes nothing and an all-NULL sum is NULL."""
    if left is None:
        return right
    if right is None:
        return left
    return left + right


def _nullable_sum(values: Iterable[float | None]) -> float | None:
    items = list(values)
    if not items:
        return 0.0
    if any(item is None for item in items):
        return None
    return float(sum(item for item in items if item is not None))


def _limit_offset(params: Mapping[str, Any] | None,
                  default: int = 50) -> tuple[int, int]:
    params = params or {}
    try:
        limit = int(params.get("limit", default))
    except (TypeError, ValueError):
        limit = default
    try:
        offset = int(params.get("offset", 0))
    except (TypeError, ValueError):
        offset = 0
    return max(1, min(_MAX_LIMIT, limit)), max(0, offset)


def _cutoff(params: Mapping[str, Any] | None) -> int | None:
    window = str((params or {}).get("window") or "all").lower()
    seconds = {"1h": 3600, "24h": 86400, "7d": 604800, "30d": 2592000}
    if window not in seconds:
        return None
    # SQLite computes against wall clock, avoiding a mutable module clock.
    return seconds[window]


def _pair(pool: Mapping[str, Any]) -> str:
    left = pool.get("symbol0") or str(pool.get("token0") or "?")[:8]
    right = pool.get("symbol1") or str(pool.get("token1") or "?")[:8]
    return f"{left}/{right}"


class AccountBook:
    """Canonical, reorg-safe LP ownership and episode projection."""

    def __init__(
        self, store: Any, *, deferred: bool = False,
        preparation_workers: int = 0,
        storage_reserve_bytes: int = DEFAULT_RESERVE_BYTES,
        rollup_replica_dir: str | Path | None = None,
        rollup_replica_reserve_bytes: int | None = None,
    ):
        self.store = store
        self.deferred = bool(deferred)
        self._installed = False
        self._preparation_workers = preparation_workers
        self._storage_reserve_bytes = storage_reserve_bytes
        if rollup_replica_dir is not None and not Path(rollup_replica_dir).is_dir():
            raise ValueError(f"rollup replica directory {rollup_replica_dir} is not a directory")
        self._rollup_replica_dir = (
            None if rollup_replica_dir is None else str(Path(rollup_replica_dir).resolve())
        )
        # Free space the replica leaves on its directory's filesystem.
        self._rollup_reserve_bytes = (
            storage_reserve_bytes
            if rollup_replica_reserve_bytes is None
            else int(rollup_replica_reserve_bytes)
        )
        if self._rollup_reserve_bytes < 0:
            raise ValueError("rollup_replica_reserve_bytes must be nonnegative")
        self._preparation_pool: ProcessPoolExecutor | None = None
        self._worker_stop: Event | None = None
        self._closing = False
        self._projection_lock = threading.Lock()
        self._pending_transaction_batch = 1
        self._cache_lock = threading.RLock()
        self._priority_lock = threading.Lock()
        self._priority_positions: OrderedDict[str, float] = OrderedDict()
        self._deferred_positions: OrderedDict[str, tuple[float, int]] = OrderedDict()
        self._cooled_positions: dict[str, float] = {}
        self._over_budget_at = -math.inf
        self._replay_cost_cache: OrderedDict[str, tuple[int, int]] = OrderedDict()
        self._pool_cache: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()
        self._pool_inventory_cache: OrderedDict[
            str, tuple[int, _PoolInventory]
        ] = OrderedDict()
        self._pool_inventory_positions = 0
        self._owners_generation = 0
        self._owners_cache: OrderedDict[
            tuple[Any, ...], tuple[int, int | None, tuple[dict[str, Any], ...], dict[str, Any]]
        ] = OrderedDict()
        self._owner_activity_cache: OrderedDict[
            tuple[Any, ...], dict[str, Any] | None
        ] = OrderedDict()
        # The rollup keeps its own single worker so a build never takes a
        # preparation slot from the backlog.
        self._rollup_pool: ProcessPoolExecutor | None = None
        self._rollup_future: Future[dict[str, Any]] | None = None
        self._rollup_started = -math.inf
        self._rollup_generation = -1
        # Whether the rollup worker may still hold a replica that has not
        # replayed the journal past ``owner_rollup_ack``. Without one, no
        # reader needs any journalled change: a new replica starts at the head.
        self._rollup_replica_live = False
        self._rollup_partials: dict[
            tuple[str, str, str, int], list[Any]
        ] | None = None
        self._rollup_meta: dict[str, Any] = {}
        self._rollup_views: OrderedDict[tuple[int, str, str], _RollupRows] = OrderedDict()

    def cancel_preparation(self) -> None:
        self._closing = True
        if self._worker_stop is not None:
            self._worker_stop.set()

    def _create_preparation_pool(
        self, workers: int, temp_directory: str | None = None,
        reserve_bytes: int | None = None,
    ) -> ProcessPoolExecutor:
        context = multiprocessing.get_context("spawn")
        if self._worker_stop is None:
            self._worker_stop = context.Event()
        if self._closing:
            self._worker_stop.set()
        return ProcessPoolExecutor(
            max_workers=workers, mp_context=context,
            initializer=_initialize_preparation_worker,
            initargs=(
                str(self.store.path), self._worker_stop,
                self._storage_reserve_bytes if reserve_bytes is None else reserve_bytes,
                temp_directory or str(self.store.path.resolve().parent),
            ),
        )

    def close(self) -> None:
        """Join preparation after the accounting coordinator has stopped."""
        self.cancel_preparation()
        with self._projection_lock:
            for name in ("_preparation_pool", "_rollup_pool"):
                pool = getattr(self, name)
                if pool is not None:
                    pool.shutdown(wait=True, cancel_futures=True)
                    setattr(self, name, None)

    def _prepare_position(self, position_key: str):
        try:
            return self._prepare_pending(
                position_key, self._position_budget_scale(position_key),
            )
        except Exception as exc:
            if not _snapshot_deadline_error(exc):
                raise
            self._defer_position(position_key)
            return None

    def _prepared_pending(
        self, pending: Sequence[Mapping[str, Any]],
    ) -> Iterable[_PreparedProjection | None]:
        if not self._preparation_workers:
            for row in pending:
                position_key = str(row["position_key"])
                prepared = self._prepare_position(position_key)
                if prepared is not None:
                    self._release_position(position_key)
                    self._cool_position(
                        position_key, int(row.get("replay_events") or 0),
                    )
                yield prepared
            return
        if not pending:
            return
        source = iter(pending)
        replay_events: dict[str, int] = {}
        waiting: deque[tuple[str, Future[_PreparedProjection | None]]] = deque()
        try:
            while True:
                while len(waiting) < self._preparation_workers * 3:
                    row = next(source, None)
                    if row is None:
                        break
                    position_key = str(row["position_key"])
                    replay_events[position_key] = int(row.get("replay_events") or 0)
                    waiting.append((
                        position_key,
                        self._submit_preparation(position_key),
                    ))
                if not waiting:
                    break
                done, _pending_futures = wait(
                    [future for _key, future in waiting], return_when=FIRST_COMPLETED,
                )
                finished = [entry for entry in waiting if entry[1] in done]
                waiting = deque(entry for entry in waiting if entry[1] not in done)
                for position_key, future in finished:
                    try:
                        prepared = future.result()
                    except Exception as exc:
                        if not _snapshot_deadline_error(exc) and not isinstance(
                            exc, BrokenProcessPool,
                        ):
                            raise
                        if isinstance(exc, BrokenProcessPool):
                            for queued_key, queued_future in waiting:
                                queued_future.cancel()
                                self._defer_position(queued_key)
                            waiting.clear()
                            if self._preparation_pool is not None:
                                self._preparation_pool.shutdown(
                                    wait=False, cancel_futures=True,
                                )
                                self._preparation_pool = None
                        self._defer_position(position_key)
                        yield None
                        continue
                    if prepared is not None:
                        self._release_position(position_key)
                        self._cool_position(
                            position_key, replay_events.get(position_key, 0),
                        )
                    yield prepared
        finally:
            for _queued_key, future in waiting:
                future.cancel()

    def _submit_preparation(
        self, position_key: str,
    ) -> Future[_PreparedProjection | None]:
        if self._preparation_pool is None:
            # Spawn never inherits the writer connection, locks or web threads.
            self._preparation_pool = self._create_preparation_pool(
                self._preparation_workers,
            )
        return self._preparation_pool.submit(
            _prepare_in_worker, position_key, self._position_budget_scale(
                position_key,
            ),
        )

    def _defer_position(self, position_key: str) -> None:
        now = time.monotonic()
        with self._priority_lock:
            _retry_at, failures = self._deferred_positions.get(
                position_key, (now, 0),
            )
            failures += 1
            self._deferred_positions[position_key] = (
                now + min(
                    _DEFER_RETRY_MAX_SECONDS,
                    _DEFER_RETRY_BASE_SECONDS * (2 ** min(failures - 1, 6)),
                ),
                failures,
            )
            self._deferred_positions.move_to_end(position_key)
            while len(self._deferred_positions) > _DEFER_REGISTRY_LIMIT:
                self._deferred_positions.popitem(last=False)

    def _release_position(self, position_key: str) -> None:
        with self._priority_lock:
            self._deferred_positions.pop(position_key, None)

    def _position_budget_scale(self, position_key: str) -> float:
        with self._priority_lock:
            _retry_at, failures = self._deferred_positions.get(
                position_key, (0.0, 0),
            )
        return 1.0 + min(failures, 15)

    def _deferred_position_keys(self) -> set[str]:
        now = time.monotonic()
        with self._priority_lock:
            return {
                key
                for key, (retry_at, _failures) in self._deferred_positions.items()
                if retry_at > now
            }

    def _cool_position(self, position_key: str, replay_events: int) -> None:
        if replay_events < _EXPENSIVE_POSITION_EVENTS:
            return
        seconds = min(
            _REPLAY_COOLDOWN_MAX_SECONDS,
            replay_events * _REPLAY_COOLDOWN_SECONDS_PER_EVENT,
        )
        with self._priority_lock:
            self._cooled_positions[position_key] = time.monotonic() + seconds

    def _cooled_position_keys(self) -> set[str]:
        now = time.monotonic()
        with self._priority_lock:
            self._cooled_positions = {
                key: until
                for key, until in self._cooled_positions.items()
                if until > now
            }
            return set(self._cooled_positions)

    @property
    def owners_revision(self) -> int:
        with self._cache_lock:
            return self._owners_generation

    @staticmethod
    def _store_metadata_int(conn: sqlite3.Connection, key: str) -> int:
        try:
            row = conn.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
        except sqlite3.OperationalError:
            return 0
        if row is None:
            return 0
        try:
            return int(json.loads(row[0]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return 0

    @staticmethod
    def _accounting_meta(
        conn: sqlite3.Connection, key: str, default: str = "",
    ) -> str:
        row = conn.execute(
            "SELECT value FROM lp_accounting_meta WHERE key=?", (key,),
        ).fetchone()
        return default if row is None else str(row[0])

    @staticmethod
    def _set_accounting_meta(
        conn: sqlite3.Connection, key: str, value: Any,
    ) -> None:
        conn.execute(
            "INSERT INTO lp_accounting_meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )

    def install(self) -> "AccountBook":
        """Create the projection and register its atomic ledger callbacks."""
        if self._installed:
            return self
        lock = getattr(self.store, "lock", threading.RLock())
        with lock:
            if self._installed:
                return self
            self.store.connection.executescript(_SCHEMA)
            claim_columns = {
                row[1] for row in self.store.connection.execute(
                    "PRAGMA table_info(lp_accounting_claims)"
                )
            }
            if "position_state_digest" not in claim_columns:
                self.store.connection.execute(
                    "ALTER TABLE lp_accounting_claims ADD COLUMN "
                    "position_state_digest TEXT NOT NULL DEFAULT ''"
                )
            with self.store.transaction() as conn:
                install_journal(conn)
                self.store._install_accounting_pending_identities(conn)
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS lp_accounting_pending_identities_pool "
                    "ON lp_accounting_pending_identities(pool_id,position_key) "
                    "WHERE kind='scope'"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS "
                    "lp_accounting_pending_identities_identity "
                    "ON lp_accounting_pending_identities("
                    "kind,identity,position_key)"
                )
                prior = {
                    str(row[0]): str(row[1])
                    for row in conn.execute(
                        "SELECT key,value FROM lp_accounting_meta").fetchall()
                }
                current_revision = self._store_metadata_int(conn, "events_revision")
                current_epoch = self._store_metadata_int(conn, "epoch")
                pending = int(conn.execute(
                    "SELECT COUNT(*) FROM lp_accounting_pending",
                ).fetchone()[0])
                clean = (
                    prior.get("schema_version") == str(_SCHEMA_VERSION)
                    and prior.get("applied_revision") == str(current_revision)
                    and prior.get("applied_epoch") == str(current_epoch)
                    and prior.get("dirty") == "0"
                    and pending == 0
                )
                if self.deferred:
                    phase = prior.get("bootstrap_phase")
                    if clean:
                        phase = "complete"
                    elif phase not in {"events", "stale", "positions", "complete"}:
                        if pending:
                            phase = "complete"
                        else:
                            ledger = conn.execute(
                                "SELECT EXISTS(SELECT 1 FROM events LIMIT 1) OR "
                                "EXISTS(SELECT 1 FROM lp_accounting_positions LIMIT 1)"
                            ).fetchone()[0]
                            phase = "events" if ledger else "complete"
                            self._set_accounting_meta(
                                conn, "bootstrap_event_cursor", 0,
                            )
                            self._set_accounting_meta(
                                conn, "bootstrap_position_cursor", "",
                            )
                    self._set_accounting_meta(conn, "bootstrap_phase", phase)
                    self._set_accounting_meta(
                        conn, "schema_version", _SCHEMA_VERSION,
                    )
                    if clean or (phase == "complete" and pending == 0):
                        self._set_accounting_meta(
                            conn, "applied_revision", current_revision,
                        )
                        self._set_accounting_meta(
                            conn, "applied_epoch", current_epoch,
                        )
                        self._set_accounting_meta(conn, "dirty", 0)
                    else:
                        self._set_accounting_meta(conn, "dirty", 1)
                else:
                    if not clean:
                        self._map_existing_events(conn)
                        keys = {str(row[0]) for row in conn.execute(
                            "SELECT DISTINCT position_key "
                            "FROM lp_accounting_event_keys"
                        ).fetchall()}
                        keys.update(str(row[0]) for row in conn.execute(
                            "SELECT position_key FROM lp_accounting_positions"
                        ).fetchall())
                        for key in sorted(keys):
                            self._rebuild_position(conn, key)
                        self._rebuild_tx_costs(conn, None)
                        self._refresh_episode_costs(conn, None)
                    conn.execute("DELETE FROM lp_accounting_pending")
                    for name, value in (
                        ("schema_version", _SCHEMA_VERSION),
                        ("applied_revision", current_revision),
                        ("applied_epoch", current_epoch),
                        ("bootstrap_phase", "complete"),
                        ("dirty", 0),
                    ):
                        self._set_accounting_meta(conn, name, value)
                    pending = 0
                self.store._set_metadata(
                    conn, "pending_accounting", pending,
                )
            self.store.register_projection(
                self._apply, self._rollback, persists_events=True,
            )
            self._installed = True
        return self

    def _map_existing_events(self, conn: sqlite3.Connection) -> None:
        # Keep recovery bounded by SQLite's page cache.  Fetching every mapped
        # event into Python previously made an unclean startup retain gigabytes
        # of allocator arenas after the rebuild had finished.
        conn.execute(
            "INSERT INTO lp_accounting_event_keys(event_id,position_key,token_id) "
            "SELECT id,CASE WHEN protocol IN ('v3','v4') AND pool_id IS NOT NULL "
            "AND TRIM(pool_id)<>'' AND LENGTH(TRIM(position_key))=66 "
            "AND LOWER(TRIM(position_key)) LIKE '0x%' "
            "THEN protocol||':'||LOWER(TRIM(pool_id))||':'||LOWER(TRIM(position_key)) "
            "ELSE LOWER(TRIM(position_key)) END,"
            "CASE WHEN token_id IS NULL THEN NULL ELSE CAST(token_id AS TEXT) END "
            "FROM events WHERE position_key IS NOT NULL AND TRIM(position_key)<>'' "
            "ON CONFLICT(event_id) DO UPDATE SET "
            "position_key=excluded.position_key,token_id=excluded.token_id "
            "WHERE lp_accounting_event_keys.position_key IS NOT excluded.position_key "
            "OR lp_accounting_event_keys.token_id IS NOT excluded.token_id"
        )

    @staticmethod
    def _event_position_key(event: Mapping[str, Any]) -> str:
        key = str(event.get("position_key") or "").strip().lower()
        if not key:
            key = str(
                _json(event.get("data")).get("position_key") or ""
            ).strip().lower()
        protocol = str(event.get("protocol") or "").lower()
        if len(key) == 66 and key.startswith("0x") and protocol in ("v3", "v4") and event.get("pool_id"):
            return core_position_key(protocol, str(event["pool_id"]), key)
        return key

    @staticmethod
    def _hint_scope(event: Mapping[str, Any]) -> tuple[str, str, int]:
        data = _json(event.get("data"))
        raw_protocol = str(event.get("protocol") or "").strip().lower()
        protocol = raw_protocol
        if raw_protocol == "nft":
            manager_protocol = str(
                data.get("manager_protocol") or ""
            ).strip().lower()
            protocol = (
                manager_protocol
                if manager_protocol in {"v2", "v3", "v4"} else "nft"
            )
        pool_id = str(event.get("pool_id") or "").strip().lower()
        return protocol, pool_id, int(event.get("timestamp") or 0)

    @staticmethod
    def _add_identity_hint(
            hints: dict[tuple[str, str, str, str, str], int],
            position_key: str, kind: str, identity: str,
            protocol: str, pool_id: str, timestamp: int,
    ) -> None:
        key = (position_key, kind, identity, protocol, pool_id)
        hints[key] = max(hints.get(key, timestamp), timestamp)

    def _add_event_identity_hints(
            self, hints: dict[tuple[str, str, str, str, str], int],
            position_key: str, event: Mapping[str, Any],
    ) -> None:
        protocol, pool_id, timestamp = self._hint_scope(event)
        self._add_identity_hint(
            hints, position_key, "scope", "", protocol, pool_id, timestamp,
        )
        owner = _address(event.get("owner"))
        custody = _address(event.get("custody"))
        if owner is not None and owner != _ZERO_ADDRESS:
            self._add_identity_hint(
                hints, position_key, "owner", owner,
                protocol, pool_id, timestamp,
            )
        if custody is not None and custody != _ZERO_ADDRESS:
            self._add_identity_hint(
                hints, position_key, "custody", custody,
                protocol, pool_id, timestamp,
            )
        if (
            str(event.get("protocol") or "").strip().lower() == "nft"
            and str(event.get("kind") or "").strip().lower() == "transfer"
        ):
            source, target = self._transfer_parties(
                event, _json(event.get("data")),
            )
            for actor in (source, target):
                if actor is not None and actor != _ZERO_ADDRESS:
                    self._add_identity_hint(
                        hints, position_key, "owner", actor,
                        protocol, pool_id, timestamp,
                    )

    def _add_ledger_identity_hints(
            self, conn: sqlite3.Connection,
            hints: dict[tuple[str, str, str, str, str], int],
            position_keys: Iterable[str],
    ) -> None:
        """Hint every identity the published ledger still attributes to a key."""
        for batch in _batches(sorted(set(position_keys))):
            marks = ",".join("?" for _ in batch)
            rows = conn.execute(
                "SELECT position_key,owner,custody,protocol,pool_id,last_timestamp "
                f"FROM lp_accounting_episodes WHERE position_key IN ({marks}) "
                "UNION ALL "
                "SELECT position_key,owner,custody,protocol,pool_id,last_timestamp "
                f"FROM lp_accounting_positions WHERE position_key IN ({marks})",
                (*batch, *batch),
            )
            for row in rows:
                position_key = str(row[0])
                protocol = str(row[3] or "").strip().lower()
                pool_id = str(row[4] or "").strip().lower()
                timestamp = int(row[5] or 0)
                self._add_identity_hint(
                    hints, position_key, "scope", "", protocol, pool_id, timestamp,
                )
                for kind, value in (("owner", row[1]), ("custody", row[2])):
                    identity = _address(value)
                    if identity is not None and identity != _ZERO_ADDRESS:
                        self._add_identity_hint(
                            hints, position_key, kind, identity,
                            protocol, pool_id, timestamp,
                        )


    @staticmethod
    def _merge_pending_identity_hints(
            conn: sqlite3.Connection,
            hints: Iterable[tuple[str, str, str, str, str, int]],
    ) -> None:
        conn.executemany(
            "INSERT INTO lp_accounting_pending_identities("
            "position_key,kind,identity,protocol,pool_id,timestamp"
            ") VALUES(?,?,?,?,?,?) ON CONFLICT("
            "position_key,kind,identity,protocol,pool_id"
            ") DO UPDATE SET timestamp=MAX("
            "lp_accounting_pending_identities.timestamp,excluded.timestamp)",
            hints,
        )

    @staticmethod
    def _merge_pending_costs(
        conn: sqlite3.Connection,
        rows: Iterable[tuple[str, str]],
    ) -> None:
        conn.executemany(
            "INSERT OR IGNORE INTO lp_accounting_pending_costs("
            "position_key,tx_hash) VALUES(?,?)",
            rows,
        )

    def _queue_position_keys(
        self,
        conn: sqlite3.Connection,
        priorities: Mapping[str, tuple[int, int, int]],
        *,
        revision: int | None = None,
        epoch: int | None = None,
        hinted: bool = False,
        append_only: Mapping[str, bool] | None = None,
        cost_only: Mapping[str, bool] | None = None,
    ) -> None:
        if not priorities:
            self._finish_if_idle(conn)
            return
        requested_revision = (
            self._store_metadata_int(conn, "events_revision")
            if revision is None else int(revision)
        )
        requested_epoch = (
            self._store_metadata_int(conn, "epoch")
            if epoch is None else int(epoch)
        )
        append_proofs = append_only or {}
        cost_proofs = cost_only or {}
        rows = [
            (
                key, 0, int(append_proofs.get(key, False)),
                int(cost_proofs.get(key, False)),
                requested_revision, requested_epoch,
                int(order[0]), int(order[1]), int(order[2]),
                int(hinted), 0,
            )
            for key, order in sorted(priorities.items())
        ]
        before = conn.total_changes
        conn.executemany(
            "INSERT OR IGNORE INTO lp_accounting_pending("
            "position_key,generation,append_only,cost_only,"
            "requested_revision,requested_epoch,"
            "priority_block,priority_tx_index,priority_log_index,"
            "identities_ready,identity_cursor"
            ") VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
        inserted = conn.total_changes - before
        # Any uncertain requeue invalidates the proof until the guarded
        # publication fulfills and deletes this pending row.
        conn.executemany(
            "UPDATE lp_accounting_pending SET generation=generation+1,"
            "append_only=append_only AND ?,cost_only=cost_only AND ?,"
            "requested_revision=MAX(requested_revision,?),requested_epoch=?,"
            "priority_block=MAX(priority_block,?),"
            "priority_tx_index=MAX(priority_tx_index,?),"
            "priority_log_index=MAX(priority_log_index,?),"
            "identities_ready=CASE WHEN ? THEN identities_ready ELSE 0 END,"
            "identity_cursor=CASE WHEN ? THEN identity_cursor ELSE 0 END "
            "WHERE position_key=?",
            (
                (
                    int(append_proofs.get(key, False)),
                    int(cost_proofs.get(key, False)),
                    requested_revision, requested_epoch,
                    int(order[0]), int(order[1]), int(order[2]),
                    int(hinted), int(hinted), key,
                )
                for key, order in sorted(priorities.items())
            ),
        )
        if not hinted:
            for batch in _batches(sorted(priorities)):
                marks = ",".join("?" for _ in batch)
                conn.execute(
                    "DELETE FROM lp_accounting_pending_identities "
                    f"WHERE position_key IN ({marks})",
                    batch,
                )
        if inserted:
            self.store._bump(conn, "pending_accounting", inserted)
        self._set_accounting_meta(conn, "dirty", 1)

    def _finish_if_idle(
        self, conn: sqlite3.Connection, *, epoch: int | None = None,
    ) -> None:
        if self._accounting_meta(conn, "bootstrap_phase") != "complete":
            return
        if conn.execute(
            "SELECT 1 FROM lp_accounting_pending LIMIT 1",
        ).fetchone() is not None:
            return
        self._set_accounting_meta(
            conn, "applied_revision",
            self._store_metadata_int(conn, "events_revision"),
        )
        self._set_accounting_meta(
            conn, "applied_epoch",
            self._store_metadata_int(conn, "epoch") if epoch is None else epoch,
        )
        self._set_accounting_meta(conn, "dirty", 0)

    def _resume_bootstrap(self, limit: int) -> bool:
        if self._accounting_meta(
            self.store.read(), "bootstrap_phase", "complete",
        ) == "complete":
            return False
        batch_size = max(64, min(2048, int(limit) * 32))
        with self.store.transaction() as conn:
            phase = self._accounting_meta(conn, "bootstrap_phase", "complete")
            if phase == "complete":
                return False
            if phase == "events":
                cursor = int(self._accounting_meta(
                    conn, "bootstrap_event_cursor", "0",
                ))
                rows = _dict_rows(conn.execute(
                    "SELECT id,position_key,token_id,data,block_number,"
                    "tx_index,log_index,revision FROM events "
                    "WHERE id>? ORDER BY id LIMIT ?",
                    (cursor, batch_size),
                ))
                ids = [int(row["id"]) for row in rows]
                old_mapping: dict[int, str] = {}
                for batch in _batches(ids):
                    marks = ",".join("?" for _ in batch)
                    old_mapping.update({
                        int(item[0]): str(item[1])
                        for item in conn.execute(
                            "SELECT event_id,position_key "
                            "FROM lp_accounting_event_keys "
                            f"WHERE event_id IN ({marks})",
                            batch,
                        ).fetchall()
                    })
                mapped_rows = []
                mapped_ids: set[int] = set()
                priorities: dict[str, tuple[int, int, int]] = {}
                for row in rows:
                    event_id = int(row["id"])
                    order = (
                        int(row["block_number"]), int(row["tx_index"]),
                        int(row["log_index"]),
                    )
                    old_key = old_mapping.get(event_id)
                    if old_key:
                        priorities[old_key] = max(
                            priorities.get(old_key, order), order,
                        )
                    key = self._event_position_key(row)
                    if not key:
                        continue
                    mapped_ids.add(event_id)
                    mapped_rows.append((
                        event_id, key,
                        None if row.get("token_id") is None
                        else str(row["token_id"]),
                    ))
                    priorities[key] = max(priorities.get(key, order), order)
                stale_ids = sorted(set(old_mapping) - mapped_ids)
                for batch in _batches(stale_ids):
                    marks = ",".join("?" for _ in batch)
                    conn.execute(
                        "DELETE FROM lp_accounting_event_keys "
                        f"WHERE event_id IN ({marks})",
                        batch,
                    )
                conn.executemany(
                    "INSERT INTO lp_accounting_event_keys("
                    "event_id,position_key,token_id) VALUES(?,?,?) "
                    "ON CONFLICT(event_id) DO UPDATE SET "
                    "position_key=excluded.position_key,"
                    "token_id=excluded.token_id",
                    mapped_rows,
                )
                self._queue_position_keys(conn, priorities)
                if rows:
                    self._set_accounting_meta(
                        conn, "bootstrap_event_cursor", int(rows[-1]["id"]),
                    )
                else:
                    self._set_accounting_meta(conn, "bootstrap_phase", "stale")
                return True
            if phase == "stale":
                rows = conn.execute(
                    "SELECT k.event_id,k.position_key "
                    "FROM lp_accounting_event_keys k "
                    "LEFT JOIN events e ON e.id=k.event_id "
                    "WHERE e.id IS NULL ORDER BY k.event_id LIMIT ?",
                    (batch_size,),
                ).fetchall()
                if rows:
                    priorities = {
                        str(row["position_key"]): (0, 0, int(row["event_id"]))
                        for row in rows
                    }
                    self._queue_position_keys(conn, priorities)
                    conn.executemany(
                        "DELETE FROM lp_accounting_event_keys WHERE event_id=?",
                        ((int(row["event_id"]),) for row in rows),
                    )
                else:
                    self._set_accounting_meta(
                        conn, "bootstrap_phase", "positions",
                    )
                return True
            cursor = self._accounting_meta(
                conn, "bootstrap_position_cursor", "",
            )
            rows = conn.execute(
                "SELECT position_key,last_block,last_tx_index,last_log_index "
                "FROM lp_accounting_positions WHERE position_key>? "
                "ORDER BY position_key LIMIT ?",
                (cursor, batch_size),
            ).fetchall()
            if rows:
                self._queue_position_keys(conn, {
                    str(row["position_key"]): (
                        int(row["last_block"]), int(row["last_tx_index"]),
                        int(row["last_log_index"]),
                    )
                    for row in rows
                })
                self._set_accounting_meta(
                    conn, "bootstrap_position_cursor",
                    str(rows[-1]["position_key"]),
                )
            else:
                self._set_accounting_meta(conn, "bootstrap_phase", "complete")
                self._finish_if_idle(conn)
            return True

    def _prepare_pending_identity_hints(
            self,
    ) -> list[_PreparedIdentityHints]:
        prepared: list[_PreparedIdentityHints] = []
        remaining = _IDENTITY_BOOTSTRAP_EVENTS
        with self.store.reader_snapshot() as conn:
            if self._accounting_meta(
                conn, "bootstrap_phase", "complete",
            ) != "complete":
                return prepared
            epoch = self._store_metadata_int(conn, "epoch")
            pending = conn.execute(
                "SELECT position_key,identity_cursor "
                "FROM lp_accounting_pending "
                "INDEXED BY lp_accounting_pending_identity_bootstrap "
                "WHERE identities_ready=0 ORDER BY id LIMIT ?",
                (_IDENTITY_BOOTSTRAP_KEYS,),
            ).fetchall()
            for row in pending:
                if remaining <= 0:
                    break
                position_key = str(row["position_key"])
                cursor = int(row["identity_cursor"])
                page_size = min(_IDENTITY_BOOTSTRAP_PAGE, remaining)
                events = _dict_rows(conn.execute(
                    "SELECT e.protocol,e.pool_id,e.timestamp,e.owner,e.custody,"
                    "e.kind,e.data,k.event_id "
                    "FROM lp_accounting_event_keys k "
                    "INDEXED BY lp_accounting_event_keys_position "
                    "JOIN events e ON e.id=k.event_id "
                    "WHERE k.position_key=? AND k.event_id>? "
                    "ORDER BY k.event_id LIMIT ?",
                    (position_key, cursor, page_size),
                ))
                hints: dict[tuple[str, str, str, str, str], int] = {}
                if cursor == 0:
                    self._add_ledger_identity_hints(
                        conn, hints, (position_key,),
                    )
                for event in events:
                    self._add_event_identity_hints(
                        hints, position_key, event,
                    )
                next_cursor = (
                    int(events[-1]["event_id"]) if events else cursor
                )
                prepared.append(_PreparedIdentityHints(
                    position_key=position_key,
                    cursor=cursor,
                    next_cursor=next_cursor,
                    complete=len(events) < page_size,
                    epoch=epoch,
                    hints=tuple(
                        (*key, timestamp)
                        for key, timestamp in hints.items()
                    ),
                ))
                remaining -= len(events)
        return prepared

    def _publish_pending_identity_hints(
            self, prepared: Sequence[_PreparedIdentityHints],
    ) -> None:
        published = 0
        while published < len(prepared):
            with self.store.transaction() as conn:
                acquired_at = time.monotonic()
                epoch = self._store_metadata_int(conn, "epoch")
                changed = False
                first = published
                while (
                    published < len(prepared)
                    and (
                        published == first
                        or time.monotonic() - acquired_at
                        < _IDENTITY_PUBLICATION_SECONDS
                    )
                ):
                    item = prepared[published]
                    published += 1
                    if epoch != item.epoch:
                        continue
                    pending = conn.execute(
                        "SELECT identity_cursor,identities_ready "
                        "FROM lp_accounting_pending WHERE position_key=?",
                        (item.position_key,),
                    ).fetchone()
                    if (
                        pending is None
                        or int(pending["identities_ready"]) != 0
                        or int(pending["identity_cursor"]) != item.cursor
                    ):
                        continue
                    self._merge_pending_identity_hints(conn, item.hints)
                    updated = conn.execute(
                        "UPDATE lp_accounting_pending SET "
                        "identity_cursor=?,identities_ready=? "
                        "WHERE position_key=? AND identities_ready=0 "
                        "AND identity_cursor=?",
                        (
                            item.next_cursor, int(item.complete),
                            item.position_key, item.cursor,
                        ),
                    ).rowcount
                    changed = bool(updated) or changed
                if changed and conn.execute(
                    "SELECT 1 FROM lp_accounting_pending "
                    "INDEXED BY lp_accounting_pending_identity_bootstrap "
                    "WHERE identities_ready=0 LIMIT 1"
                ).fetchone() is None:
                    self._invalidate_cache(conn, (), owners=True)

    def recover_pending_identities(self) -> bool:
        prepared = self._prepare_pending_identity_hints()
        if not prepared:
            return False
        self._publish_pending_identity_hints(prepared)
        return True

    def prioritize_positions(self, position_keys: Iterable[str]) -> None:
        """Temporarily reserve replay capacity for requested wallet positions."""
        keys: OrderedDict[str, None] = OrderedDict()
        for value in position_keys:
            position_key = str(value).strip().lower()
            if not position_key:
                continue
            keys[position_key] = None
            keys.move_to_end(position_key)
            if len(keys) > _POSITION_INTEREST_LIMIT:
                keys.popitem(last=False)
        if not keys:
            return
        now = time.monotonic()
        deadline = now + _POSITION_INTEREST_SECONDS
        with self._priority_lock:
            while self._priority_positions:
                _key, expires_at = next(iter(self._priority_positions.items()))
                if expires_at > now:
                    break
                self._priority_positions.popitem(last=False)
            for position_key in keys:
                self._priority_positions[position_key] = deadline
                self._priority_positions.move_to_end(position_key)
            while len(self._priority_positions) > _POSITION_INTEREST_LIMIT:
                self._priority_positions.popitem(last=False)

    def _pending_rows(self, limit: int) -> list[dict[str, Any]]:
        historical = max(1, limit // 4)
        requested_capacity = min(
            max(0, limit - historical), max(1, limit // 4),
        )
        # Raw hashes are not global identities. Source repair moves their
        # mappings into pool scopes; retire the legacy projection only after
        # those scoped projections finish, without replaying conflated history.
        eligible = (
            "(LENGTH(position_key)<>66 OR position_key NOT LIKE '0x%' OR (NOT EXISTS("
            "SELECT 1 FROM lp_accounting_event_keys k "
            "WHERE k.position_key=lp_accounting_pending.position_key) AND NOT EXISTS("
            "SELECT 1 FROM lp_accounting_pending_identities h "
            "JOIN lp_accounting_pending scoped ON scoped.position_key="
            "h.protocol||':'||h.pool_id||':'||lp_accounting_pending.position_key "
            "WHERE h.position_key=lp_accounting_pending.position_key AND h.kind='scope')))"
        )
        now = time.monotonic()
        deferred = self._deferred_position_keys()
        excluded = deferred | self._cooled_position_keys()
        with self._priority_lock:
            while self._priority_positions:
                _key, expires_at = next(iter(self._priority_positions.items()))
                if expires_at > now:
                    break
                self._priority_positions.popitem(last=False)
            interests = dict(self._priority_positions)

        conn = self.store.read()
        interested_pending: dict[str, dict[str, Any]] = {}
        for batch in _batches(list(interests)):
            marks = ",".join("?" for _ in batch)
            interested_pending.update({
                str(row["position_key"]): row
                for row in _dict_rows(conn.execute(
                    "SELECT * FROM lp_accounting_pending "
                    f"WHERE position_key IN ({marks}) AND {eligible}",
                    batch,
                ))
            })
        self._replay_costs(conn, list(interested_pending.values()))
        absent = interests.keys() - interested_pending.keys()
        if absent:
            with self._priority_lock:
                for position_key in absent:
                    if self._priority_positions.get(position_key) == interests[position_key]:
                        self._priority_positions.pop(position_key, None)

        selected = [
            interested_pending[position_key]
            for position_key in reversed(interests)
            if position_key in interested_pending
            and position_key not in deferred
        ][:requested_capacity]
        seen = {str(row["position_key"]) for row in selected}
        budget_left = _PASS_EVENT_BUDGET
        over_budget: dict[str, Any] | None = None

        def admit(candidates: list[dict[str, Any]], capacity: int) -> None:
            nonlocal budget_left, over_budget
            self._replay_costs(conn, candidates)
            candidates = sorted(
                (
                    row for row in candidates
                    if str(row["position_key"]) not in seen
                    and str(row["position_key"]) not in excluded
                ),
                key=lambda row: row["replay_events"],
            )
            for row in candidates:
                cost = row["replay_events"]
                if len(selected) >= capacity or cost > budget_left:
                    if cost > budget_left and (
                        over_budget is None
                        or cost < over_budget["replay_events"]
                    ):
                        over_budget = row
                    continue
                budget_left -= cost
                selected.append(row)
                seen.add(str(row["position_key"]))

        recent_capacity = max(0, limit - historical - len(selected))
        if recent_capacity:
            admit(_dict_rows(conn.execute(
                f"SELECT * FROM lp_accounting_pending WHERE {eligible} "
                "ORDER BY priority_block DESC,priority_tx_index DESC,"
                "priority_log_index DESC,id DESC LIMIT ?",
                ((recent_capacity + len(seen) + len(excluded)) * 4,),
            )), limit - historical)
        admit(_dict_rows(conn.execute(
            f"SELECT * FROM lp_accounting_pending WHERE {eligible} "
            "ORDER BY id LIMIT ?",
            (historical + len(seen) + len(excluded),),
        )), limit)
        # One replay beyond the budget per interval keeps the largest histories
        # converging while cheap rows drain around it. It is prepared last so
        # the rest of the pass publishes while it runs.
        if (
            over_budget is not None
            and now - self._over_budget_at >= _OVER_BUDGET_INTERVAL_SECONDS
        ):
            self._over_budget_at = now
            if not over_budget["append_only"]:
                over_budget["replay_events"] = self._position_event_count(
                    str(over_budget["position_key"]),
                )
            selected.append(over_budget)
        return selected

    def _replay_costs(
        self, conn: sqlite3.Connection, rows: list[dict[str, Any]],
    ) -> None:
        """Attach each pending row's replay cost, counted once per generation."""
        cache = self._replay_cost_cache
        missing: dict[str, dict[str, Any]] = {}
        for row in rows:
            position_key = str(row["position_key"])
            cached = cache.get(position_key)
            if cached is not None and cached[0] == int(row["generation"]):
                row["replay_events"] = cached[1]
                cache.move_to_end(position_key)
            else:
                missing[position_key] = row
        for batch in _batches(sorted(missing)):
            marks = ",".join("?" for _ in batch)
            for position_key, cost in conn.execute(
                f"SELECT position_key,{_REPLAY_EVENTS_SQL} "
                f"FROM lp_accounting_pending WHERE position_key IN ({marks})",
                batch,
            ).fetchall():
                row = missing[str(position_key)]
                row["replay_events"] = max(0, int(cost or 0))
                cache[str(position_key)] = (
                    int(row["generation"]), row["replay_events"],
                )
        while len(cache) > _REPLAY_COST_CACHE_LIMIT:
            cache.popitem(last=False)


    def _position_event_count(self, position_key: str) -> int:
        try:
            row = self.store.read().execute(
                "SELECT COUNT(*) FROM lp_accounting_event_keys "
                "WHERE position_key=?",
                (position_key,),
            ).fetchone()
        except sqlite3.OperationalError:
            return 0
        return int(row[0]) if row else 0

    def _position_snapshot_seconds(
        self, position_key: str, budget_scale: float,
    ) -> float | None:
        count = self._position_event_count(position_key)
        if not count:
            return None
        seconds = min(
            _PREPARATION_SNAPSHOT_MAX_SECONDS,
            count / _PREPARATION_EVENTS_PER_SECOND * max(1.0, budget_scale),
        )
        return seconds if seconds > _PREPARATION_SNAPSHOT_SECONDS else None

    def _prepare_pending(
        self, position_key: str, budget_scale: float = 1.0,
    ) -> _PreparedProjection | None:
        with self.store.reader_snapshot(
            self._position_snapshot_seconds(position_key, budget_scale),
        ) as conn:
            pending = conn.execute(
                "SELECT generation,append_only,cost_only "
                "FROM lp_accounting_pending WHERE position_key=?",
                (position_key,),
            ).fetchone()
            if pending is None:
                return None
            epoch = self._store_metadata_int(conn, "epoch")
            tx_hashes = tuple(
                str(row[0]) for row in conn.execute(
                    "SELECT tx_hash FROM lp_accounting_pending_costs "
                    "WHERE position_key=? ORDER BY tx_hash",
                    (position_key,),
                )
            )
            if bool(pending["cost_only"]):
                return _PreparedProjection(
                    position_key, int(pending["generation"]), epoch,
                    None, tx_hashes,
                )
            # Missing effects identify unprojected events. _append_position
            # still verifies the persisted state schema and block boundary.
            if bool(pending["append_only"]):
                event_ids = [
                    int(row[0]) for row in conn.execute(
                        "SELECT k.event_id FROM lp_accounting_event_keys k "
                        "LEFT JOIN lp_accounting_effects x "
                        "ON x.event_id=k.event_id "
                        "WHERE k.position_key=? AND x.event_id IS NULL "
                        "ORDER BY k.event_id",
                        (position_key,),
                    )
                ]
                writes = _ReplayWrites(position_key, append_only=True)
                if self._append_position(
                    conn, position_key, event_ids,
                    refresh_values=False, writes=writes, flush_writes=False,
                ):
                    writes.prepare(conn)
                    return _PreparedProjection(
                        position_key, int(pending["generation"]), epoch,
                        writes, tx_hashes,
                    )
            # Stream the history: a full replay holds one block of events,
            # not every parsed event of the position.
            events = self._iter_event_rows(conn, position_key)
            first = next(events, None)
            if self._history_truncated(conn, position_key, first):
                # Keep the stored results; publish only the gas refresh.
                return _PreparedProjection(
                    position_key, int(pending["generation"]), epoch,
                    None, tx_hashes,
                )
            writes = _ReplayWrites(position_key)
            if first is not None:
                self._derive(
                    conn, position_key, chain((first,), events), None,
                    refresh_values=False, writes=writes, flush_writes=False,
                )
            writes.prepare(conn)
            return _PreparedProjection(
                position_key, int(pending["generation"]), epoch,
                writes, tx_hashes,
            )


    def _publish_pending(
            self, conn: sqlite3.Connection,
            prepared: _PreparedProjection,
    ) -> _PublishedProjection | None:
        if self._store_metadata_int(conn, "epoch") != prepared.epoch:
            return None
        pending = conn.execute(
            "SELECT generation FROM lp_accounting_pending "
            "WHERE position_key=?",
            (prepared.position_key,),
        ).fetchone()
        if pending is None:
            return None
        # Projection publication is serialized. Same-epoch event changes
        # therefore cannot race a newer accounting publish: commit this
        # coherent older snapshot, and let the generation-guarded delete
        # retain the key for the newer snapshot. Reorgs are rejected above.
        affected_pools = {
            str(row[0]).lower()
            for row in conn.execute(
                "SELECT pool_id FROM lp_accounting_positions "
                "WHERE position_key=? AND pool_id IS NOT NULL",
                (prepared.position_key,),
            ).fetchall()
        }
        if prepared.writes is None:
            affected_txs: set[str] = set()
            changed_episodes: set[str] = set()
            gas_changed_episodes: set[str] = set()
        else:
            affected_txs, changed_episodes = prepared.writes.flush(conn)
            gas_changed_episodes = prepared.writes.gas_changed_episode_ids
            affected_pools.update(
                str(row[0]).lower()
                for row in conn.execute(
                    "SELECT pool_id FROM lp_accounting_positions "
                    "WHERE position_key=? AND pool_id IS NOT NULL",
                    (prepared.position_key,),
                ).fetchall()
            )
        affected_txs.update(prepared.tx_hashes)
        removed = conn.execute(
            "DELETE FROM lp_accounting_pending "
            "WHERE position_key=? AND generation=?",
            (prepared.position_key, prepared.generation),
        ).rowcount
        if removed:
            self.store._bump(conn, "pending_accounting", -removed)
        return _PublishedProjection(
            prepared.position_key, affected_pools,
            affected_txs, changed_episodes, gas_changed_episodes,
            prepared.writes is not None,
        )

    def project_pending(self, limit: int = 128) -> bool:
        """Prepare bounded queued histories off-writer, then publish atomically."""
        if not self.deferred:
            return False
        bounded = max(1, min(int(limit), 128))
        with self._projection_lock:
            worked = self._resume_bootstrap(bounded)
            if self._preparation_workers:
                worked = self._advance_rollup() or worked
            with self.store.transaction(blocking=False) as conn:
                if conn is not None:
                    worked = bool(prune_journal(conn)) or worked
            pending = self._pending_rows(bounded)
            if pending:
                worked = True
            prepared_rows = iter(self._prepared_pending(pending))
            cursor = 0
            transaction_batch = self._pending_transaction_batch
            while cursor < len(pending):
                prepared_batch: list[_PreparedProjection] = []
                started_at = time.monotonic()
                while (
                    cursor < len(pending)
                    and (
                        not prepared_batch
                        or time.monotonic() - started_at
                        < _PENDING_PREPARATION_SECONDS
                    )
                ):
                    prepared = next(prepared_rows)
                    cursor += 1
                    if prepared is not None:
                        prepared_batch.append(prepared)
                published = 0
                while published < len(prepared_batch):
                    with self.store.transaction() as conn:
                        prune_journal(conn)
                        acquired_at = time.monotonic()
                        batch_start = published
                        position_keys: set[str] = set()
                        affected_pools: set[str] = set()
                        published_any = False
                        published_positions = 0
                        affected_txs: set[str] = set()
                        changed_episodes: set[str] = set()
                        gas_changed_episodes: set[str] = set()
                        while (
                            published < len(prepared_batch)
                            and published - batch_start < transaction_batch
                            and (
                                published == batch_start
                                or time.monotonic() - acquired_at
                                < _PENDING_TRANSACTION_SECONDS
                            )
                        ):
                            prepared = prepared_batch[published]
                            published += 1
                            changes = self._publish_pending(conn, prepared)
                            if changes is None:
                                continue
                            published_any = True
                            published_positions += 1
                            if changes.refresh_position:
                                position_keys.add(changes.position_key)
                            affected_pools.update(changes.pool_ids)
                            affected_txs.update(changes.tx_hashes)
                            changed_episodes.update(changes.episode_ids)
                            gas_changed_episodes.update(changes.gas_episode_ids)
                        if published_any:
                            if position_keys:
                                values = self._refresh_position_values(
                                    conn, sorted(position_keys),
                                )
                                self._refresh_active_episode_values(conn, values)
                            changed_cost_txs = self._rebuild_tx_costs(
                                conn, affected_txs,
                            )
                            refreshed_cost_episodes = self._refresh_episode_costs(
                                conn, changed_cost_txs,
                                episode_ids=gas_changed_episodes,
                            )
                            self._refresh_episode_values(
                                conn,
                                changed_episodes - (
                                    refreshed_cost_episodes or set()
                                ),
                            )
                            self._finish_if_idle(conn)
                            self._invalidate_cache(conn, affected_pools)
                    # Size the next batch from the whole completed transaction,
                    # including derived refreshes and the FULL-durability commit.
                    # Those values must remain atomic with their position publish.
                    transaction_seconds = time.monotonic() - acquired_at
                    if published_positions:
                        target = max(1, min(
                            128,
                            int(
                                published_positions * _PENDING_TRANSACTION_SECONDS
                                / max(transaction_seconds, 1e-9)
                            ),
                        ))
                        if (
                            transaction_seconds < _PENDING_TRANSACTION_SECONDS
                            and published_positions >= transaction_batch
                        ):
                            target = min(128, max(
                                transaction_batch + 1,
                                min(target, transaction_batch * 2),
                            ))
                        transaction_batch = target
                        self._pending_transaction_batch = target
            return worked

    def publish_claims(self, rows: Sequence[Mapping[str, Any]]) -> bool:
        """Publish canonical pinned claims and their dependent valuations."""
        candidates: dict[str, tuple[Any, ...]] = {}
        for source in rows:
            position_key = str(source.get("position_key") or "").strip().lower()
            epoch = _raw_int(source.get("epoch"))
            block_number = _raw_int(source.get("block_number"))
            timestamp = _raw_int(source.get("timestamp"))
            position_last_block = _raw_int(source.get("position_last_block"))
            position_last_tx_index = _raw_int(source.get("position_last_tx_index"))
            position_last_log_index = _raw_int(source.get("position_last_log_index"))
            position_pending0 = _raw_int(
                source.get("position_pending_principal0"),
            )
            position_pending1 = _raw_int(
                source.get("position_pending_principal1"),
            )
            position_pending_known = _raw_int(
                source.get("position_pending_known"),
            )
            liquidity = _raw_int(source.get("liquidity"))
            sqrt_price_x96 = _raw_int(source.get("sqrt_price_x96"))
            tick = _raw_int(source.get("tick"))
            claim0 = _raw_int(source.get("claim0"))
            claim1 = _raw_int(source.get("claim1"))
            block_hash = str(source.get("block_hash") or "").strip().lower()
            price0 = _finite_float(source.get("price0_usd"))
            price1 = _finite_float(source.get("price1_usd"))
            if (
                not position_key
                or not block_hash
                or None in (
                    epoch, block_number, timestamp,
                    position_last_block, position_last_tx_index,
                    position_last_log_index, liquidity,
                    sqrt_price_x96, tick, claim0, claim1,
                )
                or position_pending_known not in (0, 1)
                or (
                    position_pending_known == 1
                    and (position_pending0 is None or position_pending1 is None)
                )
                or (
                    source.get("position_pending_principal0") is not None
                    and position_pending0 is None
                )
                or (
                    source.get("position_pending_principal1") is not None
                    and position_pending1 is None
                )
                or (position_pending0 is not None and position_pending0 < 0)
                or (position_pending1 is not None and position_pending1 < 0)
                or block_number < 0
                or timestamp < 0
                or position_last_block < 0
                or position_last_tx_index < 0
                or position_last_log_index < 0
                or liquidity < 0
                or sqrt_price_x96 <= 0
                or claim0 < 0
                or claim1 < 0
                or (
                    source.get("price0_usd") is not None
                    and price0 is None
                )
                or (
                    source.get("price1_usd") is not None
                    and price1 is None
                )
            ):
                continue
            candidate = (
                position_key, epoch, block_number, block_hash, timestamp,
                position_last_block, position_last_tx_index,
                position_last_log_index, str(liquidity),
                str(sqrt_price_x96), tick, price0, price1,
                str(claim0), str(claim1), position_pending_known,
                (
                    None if position_pending0 is None
                    else str(position_pending0)
                ),
                (
                    None if position_pending1 is None
                    else str(position_pending1)
                ),
                str(source.get("position_state_json") or ""),
            )
            prior = candidates.get(position_key)
            if prior is None or (block_number, timestamp) >= (
                int(prior[2]), int(prior[4]),
            ):
                candidates[position_key] = candidate
        if not candidates:
            return False
        with self.store.transaction() as conn:
            current_epoch = self._store_metadata_int(conn, "epoch")
            positions: dict[str, dict[str, Any]] = {}
            existing_claims: dict[str, dict[str, Any]] = {}
            for batch in _batches(sorted(candidates)):
                marks = ",".join("?" for _ in batch)
                positions.update({
                    str(row["position_key"]): row
                    for row in _dict_rows(conn.execute(
                        "SELECT p.position_key,p.pool_id,p.protocol,"
                        "p.active_episode_id,p.last_block,p.last_tx_index,"
                        "p.last_log_index,p.liquidity,p.liquidity_known,"
                        "p.pending_principal0,p.pending_principal1,p.pending_known,p.state_json,"
                        "q.position_key AS pending_position "
                        "FROM lp_accounting_positions p "
                        "LEFT JOIN lp_accounting_pending q "
                        "ON q.position_key=p.position_key "
                        f"WHERE p.position_key IN ({marks})",
                        batch,
                    ))
                })
                existing_claims.update({
                    str(row["position_key"]): row
                    for row in _dict_rows(conn.execute(
                        "SELECT * FROM lp_accounting_claims "
                        f"WHERE position_key IN ({marks})",
                        batch,
                    ))
                })
            block_numbers = sorted({
                int(candidate[2]) for candidate in candidates.values()
            })
            blocks: dict[int, dict[str, Any]] = {}
            for batch in _batches(block_numbers):
                marks = ",".join("?" for _ in batch)
                blocks.update({
                    int(row["number"]): row
                    for row in _dict_rows(conn.execute(
                        "SELECT number,hash,timestamp FROM blocks "
                        f"WHERE number IN ({marks})",
                        batch,
                    ))
                })
    
            accepted: list[tuple[Any, ...]] = []
            affected_pools: set[str] = set()
            claim_columns = (
                "position_key", "epoch", "block_number", "block_hash",
                "timestamp", "position_last_block",
                "position_last_tx_index", "position_last_log_index",
                "liquidity", "sqrt_price_x96", "tick",
                "price0_usd", "price1_usd", "claim0", "claim1",
                "position_state_digest",
            )
            for position_key, candidate in candidates.items():
                position = positions.get(position_key)
                block = blocks.get(int(candidate[2]))
                if (
                    int(candidate[1]) != current_epoch
                    or position is None
                    or position.get("pending_position") is not None
                    or position.get("active_episode_id") is None
                    or str(position.get("protocol") or "") not in ("v3", "v4")
                    or not position.get("liquidity_known")
                    or _raw_int(position.get("liquidity")) != int(candidate[8])
                    or _raw_int(position.get("last_block")) != int(candidate[5])
                    or _raw_int(position.get("last_tx_index")) != int(candidate[6])
                    or _raw_int(position.get("last_log_index")) != int(candidate[7])
                    or _raw_int(position.get("pending_known")) != int(candidate[15])
                    or (
                        _raw_int(position.get("pending_principal0"))
                        != _raw_int(candidate[16])
                    )
                    or (
                        _raw_int(position.get("pending_principal1"))
                        != _raw_int(candidate[17])
                    )
                    or position.get("state_json") != candidate[18]
                    or int(candidate[2]) < int(candidate[5])
                    or block is None
                    or str(block.get("hash") or "").lower() != candidate[3]
                    or _raw_int(block.get("timestamp")) != int(candidate[4])
                ):
                    continue
                stored = candidate[:15] + (state_json_digest(candidate[18]),)
                existing = existing_claims.get(position_key)
                if existing is not None:
                    if (
                        _raw_int(existing.get("epoch")) == current_epoch
                        and _raw_int(existing.get("block_number")) is not None
                        and _raw_int(existing.get("block_number")) > int(candidate[2])
                    ):
                        continue
                    if tuple(
                        existing.get(column) for column in claim_columns
                    ) == stored:
                        continue
                accepted.append(stored)
                pool_id = position.get("pool_id")
                if pool_id:
                    affected_pools.add(str(pool_id).lower())
            if not accepted:
                return False
            conn.executemany(
                "INSERT INTO lp_accounting_claims("
                + ",".join(claim_columns)
                + ") VALUES(" + ",".join("?" for _ in claim_columns) + ") "
                "ON CONFLICT(position_key) DO UPDATE SET "
                + ",".join(
                    f"{column}=excluded.{column}"
                    for column in claim_columns[1:]
                ),
                accepted,
            )
            accepted_keys = [str(row[0]) for row in accepted]
            values = self._refresh_position_values(conn, accepted_keys)
            self._refresh_active_episode_values(conn, values)
            self._invalidate_cache(conn, affected_pools)
            return True

    def recover_receipt_costs(
            self, tx_hashes: Iterable[str], *, epoch: int,
    ) -> None:
        """Refresh already-published histories whose receipt costs arrived later."""
        selected = sorted(set(tx_hashes))
        for offset in range(0, len(selected), 32):
            batch = selected[offset:offset + 32]
            marks = ",".join("?" for _ in batch)
            with self.store.transaction() as conn:
                if self._store_metadata_int(conn, "epoch") != epoch:
                    return
                stale = conn.execute(
                    "SELECT t.tx_hash,c.episode_id FROM transactions t "
                    "LEFT JOIN lp_accounting_tx_costs c ON c.tx_hash=t.tx_hash "
                    f"WHERE t.tx_hash IN ({marks}) AND (c.tx_hash IS NULL "
                    "OR c.payer IS NOT t.payer OR c.gas_usd IS NOT t.gas_usd)",
                    batch,
                ).fetchall()
                if not stale:
                    continue
                affected_txs = {str(row[0]) for row in stale}
                previous_episodes = {str(row[1]) for row in stale if row[1]}
                self._rebuild_tx_costs(conn, affected_txs)
                self._refresh_episode_costs(
                    conn, affected_txs, episode_ids=previous_episodes,
                )
                self._invalidate_cache(conn, ())

    @staticmethod
    def _invalidate_legacy_core_values(
            conn: sqlite3.Connection, keys: Iterable[str],
    ) -> dict[str, str | None]:
        legacy = set()
        for key in keys:
            raw = key.rsplit(":", 1)[-1] if key.startswith(("v3:", "v4:")) else key
            if len(raw) == 66 and raw.startswith("0x"):
                legacy.add(raw)
        positions: dict[str, str | None] = {}
        for batch in _batches(sorted(legacy)):
            marks = ",".join("?" for _ in batch)
            positions.update(conn.execute(
                "SELECT position_key,pool_id FROM lp_accounting_positions "
                f"WHERE position_key IN ({marks}) "
                "AND valuation_basis IS NOT 'unqualified_pool_scope'",
                batch,
            ).fetchall())
        for batch in _batches(list(positions)):
            marks = ",".join("?" for _ in batch)
            # Keep unresolved rows until retirement so pool and owner aggregates
            # cannot qualify a partial scoped copy as the complete inventory.
            conn.execute(
                "UPDATE lp_accounting_positions SET liquidity=NULL,liquidity_known=0,"
                "pending_known=0,owed_known=0,history_complete=0,principal0=NULL,"
                "principal1=NULL,principal_usd=NULL,uncollected_fees_usd=NULL,"
                "equity_usd=NULL,valuation_block=NULL,valuation_timestamp=NULL,"
                "valuation_basis='unqualified_pool_scope' "
                f"WHERE position_key IN ({marks})", batch,
            )
            conn.execute(
                "UPDATE lp_accounting_episodes SET history_complete=0,identity_complete=0,"
                "fees_complete=0,fees_usd=NULL,current_equity_usd=NULL,lp_value_usd=NULL,"
                "hold_value_usd=NULL,lp_vs_hold_usd=NULL,gross_pnl_usd=NULL,gas_usd=NULL,"
                "net_pnl_usd=NULL,return_pct=NULL,accounting_basis='unqualified_pool_scope',"
                "qualifiers=json_insert(qualifiers,'$[#]','unqualified_pool_scope') "
                f"WHERE position_key IN ({marks})", batch,
            )
        return positions

    def _apply(
        self, conn: sqlite3.Connection,
        events: Sequence[Mapping[str, Any]],
    ) -> None:
        if not events:
            return
        inventory_pools: set[str] = set()
        ids = [
            int(event["id"]) for event in events
            if event.get("id") is not None
        ]
        old_mapping: dict[int, str] = {}
        projected_ids: set[int] = set()
        affected_txs: set[str] = set()
        for batch in _batches(ids):
            marks = ",".join("?" for _ in batch)
            old_mapping.update({
                int(row[0]): str(row[1])
                for row in conn.execute(
                    "SELECT event_id,position_key "
                    "FROM lp_accounting_event_keys "
                    f"WHERE event_id IN ({marks})",
                    batch,
                ).fetchall()
            })
            if self.deferred:
                projected_ids.update(
                    int(row[0]) for row in conn.execute(
                        "SELECT event_id FROM lp_accounting_effects "
                        f"WHERE event_id IN ({marks})",
                        batch,
                    )
                )
            if not self.deferred:
                affected_txs.update(str(row[0]) for row in conn.execute(
                    "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                    f"WHERE event_id IN ({marks})",
                    batch,
                ).fetchall())
        old_keys = set(old_mapping.values())
        new_keys: set[str] = set()
        ids_by_key: dict[str, list[int]] = defaultdict(list)
        mapped_rows: list[tuple[int, str, str | None]] = []
        mapped_ids: set[int] = set()
        for event in events:
            raw_event_id = event.get("id")
            if raw_event_id is None:
                continue
            event_id = int(raw_event_id)
            key = self._event_position_key(event)
            if not key:
                # Token ids collide across managers; only a manager-qualified
                # protocol position key can safely connect a transfer.
                continue
            token_id = event.get("token_id")
            mapped_rows.append((
                event_id, key,
                None if token_id is None else str(token_id),
            ))
            mapped_ids.add(event_id)
            new_keys.add(key)
            ids_by_key[key].append(event_id)
            if not self.deferred and event.get("tx_hash"):
                affected_txs.add(str(event["tx_hash"]).lower())
        stale_ids = sorted(set(old_mapping) - mapped_ids)
        for batch in _batches(stale_ids):
            marks = ",".join("?" for _ in batch)
            conn.execute(
                "DELETE FROM lp_accounting_event_keys "
                f"WHERE event_id IN ({marks})",
                batch,
            )
        conn.executemany(
            "INSERT INTO lp_accounting_event_keys("
            "event_id,position_key,token_id) VALUES(?,?,?) "
            "ON CONFLICT(event_id) DO UPDATE SET "
            "position_key=excluded.position_key,token_id=excluded.token_id",
            mapped_rows,
        )
        keys = sorted(old_keys | new_keys)
        legacy_positions = self._invalidate_legacy_core_values(conn, keys)
        inventory_pools.update(pool for pool in legacy_positions.values() if pool)
        if self.deferred:
            priorities: dict[str, tuple[int, int, int]] = {}
            append_proofs: dict[str, bool] = {}
            cost_proofs: dict[str, bool] = {}
            cost_rows: set[tuple[str, str]] = set()
            identity_hints: dict[
                tuple[str, str, str, str, str], int
            ] = {}
            for event in events:
                if event.get("id") is None:
                    continue
                event_id = int(event["id"])
                order = _order(event)[:3]
                new_key = self._event_position_key(event)
                transaction_source = event.get("_transaction_source")
                transaction_only = (
                    isinstance(transaction_source, Mapping)
                    and transaction_source == self.store._event_row(
                        event, int(event["revision"]),
                    )
                )
                event_keys = {
                    key for key in (
                        old_mapping.get(event_id),
                        new_key,
                    )
                    if key
                }
                for key in event_keys:
                    priorities[key] = max(
                        priorities.get(key, order), order,
                    )
                    # An existing mapping or effect means same-order source
                    # facts may have changed, so only a full replay is safe.
                    append_proofs[key] = (
                        append_proofs.get(key, True)
                        and event_id not in old_mapping
                        and event_id not in projected_ids
                        and key == new_key
                    )
                    cost_proof = bool(
                        transaction_only
                        and old_mapping.get(event_id) == new_key == key
                        and event_id in projected_ids
                    )
                    cost_proofs[key] = (
                        cost_proofs.get(key, True) and cost_proof
                    )
                    if cost_proof and event.get("tx_hash"):
                        cost_rows.add((key, str(event["tx_hash"]).lower()))
                    self._add_event_identity_hints(
                        identity_hints, key, event,
                    )
                if event.get("pool_id"):
                    inventory_pools.add(str(event["pool_id"]).lower())
            for batch in _batches(keys):
                marks = ",".join("?" for _ in batch)
                inventory_pools.update(
                    str(row[0]).lower()
                    for row in conn.execute(
                        "SELECT pool_id FROM lp_accounting_positions "
                        f"WHERE position_key IN ({marks}) "
                        "AND pool_id IS NOT NULL",
                        batch,
                    ).fetchall()
                )
            # Owners recorded by the published ledger stay affected until the
            # replay lands: an event whose owner was corrected only hints the
            # new owner, while the prior owner's episode remains visible.
            self._add_ledger_identity_hints(conn, identity_hints, keys)
            for key in legacy_positions:
                if key in append_proofs:
                    append_proofs[key] = False
                if key in cost_proofs:
                    cost_proofs[key] = False
            self._queue_position_keys(
                conn, priorities, hinted=True,
                append_only=append_proofs, cost_only=cost_proofs,
            )
            if unqueued_legacy := legacy_positions.keys() - priorities.keys():
                latest = max(_order(event)[:3] for event in events)
                self._queue_position_keys(
                    conn, {key: latest for key in unqueued_legacy},
                )
            self._merge_pending_costs(conn, sorted(cost_rows))
            self._merge_pending_identity_hints(
                conn,
                (
                    (*key, timestamp)
                    for key, timestamp in identity_hints.items()
                ),
            )
            self._invalidate_cache(
                conn, inventory_pools, owners=bool(priorities),
            )
            return

        prior_positions = {}
        effect_keys: set[str] = set()
        for batch in _batches(keys):
            marks = ",".join("?" for _ in batch)
            for row in _dict_rows(conn.execute(
                "SELECT * FROM lp_accounting_positions "
                f"WHERE position_key IN ({marks})",
                batch,
            )):
                prior_positions[str(row["position_key"])] = row
                if row.get("pool_id") is not None:
                    inventory_pools.add(str(row["pool_id"]).lower())
            effect_keys.update(str(row[0]) for row in conn.execute(
                "SELECT DISTINCT position_key FROM lp_accounting_effects "
                f"WHERE position_key IN ({marks})",
                batch,
            ).fetchall())
        changed_episodes: set[str] = set()
        for key in keys:
            new_ids = ids_by_key.get(key, [])
            full_rebuild = key in old_keys
            if not full_rebuild:
                full_rebuild = not self._append_position(
                    conn, key, new_ids, refresh_values=False,
                    position=prior_positions.get(key),
                )
            if full_rebuild:
                replay_txs, replay_episodes = self._rebuild_position(
                    conn, key, refresh_values=False,
                    clear=(
                        key in old_keys or key in prior_positions
                        or key in effect_keys
                    ),
                )
                affected_txs.update(replay_txs)
                changed_episodes.update(replay_episodes)
        for batch in _batches(keys):
            marks = ",".join("?" for _ in batch)
            inventory_pools.update(str(row[0]).lower() for row in conn.execute(
                "SELECT pool_id FROM lp_accounting_positions "
                f"WHERE position_key IN ({marks}) AND pool_id IS NOT NULL",
                batch,
            ).fetchall())
        values = self._refresh_position_values(conn, keys)
        self._refresh_active_episode_values(conn, values)
        self._rebuild_tx_costs(conn, affected_txs)
        self._refresh_episode_costs(
            conn, affected_txs, episode_ids=changed_episodes,
        )
        for name, value in (
            ("applied_revision", self._store_metadata_int(conn, "events_revision")),
            ("applied_epoch", self._store_metadata_int(conn, "epoch")),
            ("dirty", 0),
        ):
            self._set_accounting_meta(conn, name, value)
        self._invalidate_cache(
            conn, inventory_pools, owners=bool(old_keys or new_keys),
        )

    def _invalidate_claims_after_rollback(
            self, conn: sqlite3.Connection, ancestor: int, next_epoch: int,
    ) -> tuple[set[str], set[str]]:
        rows = _dict_rows(conn.execute(
            "SELECT c.position_key,p.pool_id "
            "FROM lp_accounting_claims c "
            "LEFT JOIN lp_accounting_positions p "
            "ON p.position_key=c.position_key "
            "WHERE c.block_number>? OR c.epoch<>?",
            (ancestor, next_epoch),
        ))
        position_keys = {str(row["position_key"]) for row in rows}
        pool_ids = {
            str(row["pool_id"]).lower()
            for row in rows if row.get("pool_id") is not None
        }
        if not position_keys:
            return position_keys, pool_ids
        conn.execute(
            "DELETE FROM lp_accounting_claims "
            "WHERE block_number>? OR epoch<>?",
            (ancestor, next_epoch),
        )
        for batch in _batches(sorted(position_keys)):
            # PriceProjection rolls back later. Its current mark may still be
            # orphaned, so do not revalue against it inside this callback.
            marks = ",".join("?" for _ in batch)
            conn.execute(
                "UPDATE lp_accounting_positions SET principal0=NULL,principal1=NULL,"
                "principal_usd=NULL,uncollected_fees_usd=NULL,equity_usd=NULL,"
                "valuation_block=NULL,valuation_timestamp=NULL,valuation_basis='unknown' "
                f"WHERE position_key IN ({marks})", batch,
            )
            conn.execute(
                "UPDATE lp_accounting_episodes SET current_equity_usd=NULL,"
                "lp_value_usd=NULL,hold_value_usd=NULL,lp_vs_hold_usd=NULL,"
                "gross_pnl_usd=NULL,net_pnl_usd=NULL,return_pct=NULL "
                "WHERE id IN (SELECT active_episode_id FROM lp_accounting_positions "
                f"WHERE position_key IN ({marks}))", batch,
            )
        return position_keys, pool_ids

    def _rollback(self, conn: sqlite3.Connection, ancestor_number: int) -> None:
        ancestor = int(ancestor_number)
        if self.deferred:
            self._rollback_deferred(conn, ancestor)
            return
        affected_pools = {str(row[0]).lower() for row in conn.execute(
            "SELECT DISTINCT pool_id FROM lp_accounting_positions "
            "WHERE last_block>? AND pool_id IS NOT NULL", (ancestor,),
        ).fetchall()}
        keys = {str(row[0]) for row in conn.execute(
            "SELECT DISTINCT position_key FROM lp_accounting_effects "
            "WHERE block_number>?", (ancestor,)).fetchall()}
        keys.update(str(row[0]) for row in conn.execute(
            "SELECT position_key FROM lp_accounting_positions WHERE last_block>?",
            (ancestor,),).fetchall())
        txs = {str(row[0]) for row in conn.execute(
            "SELECT DISTINCT tx_hash FROM lp_accounting_effects WHERE block_number>?",
            (ancestor,),).fetchall()}
        # This is correct whether the store invokes rollback projections before or
        # after deleting raw rows: rebuilding is explicitly capped at the ancestor.
        for key in sorted(keys):
            txs.update(str(row[0]) for row in conn.execute(
                "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                "WHERE position_key=? AND tx_hash<>''", (key,),
            ).fetchall())
            self._rebuild_position(conn, key, ancestor)
            txs.update(str(row[0]) for row in conn.execute(
                "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                "WHERE position_key=? AND tx_hash<>''", (key,),
            ).fetchall())
        for batch in _batches(sorted(keys)):
            marks = ",".join("?" for _ in batch)
            affected_pools.update(str(row[0]).lower() for row in conn.execute(
                f"SELECT pool_id FROM lp_accounting_positions "
                f"WHERE position_key IN ({marks}) AND pool_id IS NOT NULL", batch,
            ).fetchall())
        conn.execute(
            "DELETE FROM lp_accounting_event_keys WHERE event_id IN "
            "(SELECT id FROM events WHERE block_number>?)", (ancestor,),
        )
        conn.execute(
            "DELETE FROM lp_accounting_event_keys WHERE event_id NOT IN (SELECT id FROM events)"
        )
        self._rebuild_tx_costs(conn, txs)
        self._refresh_episode_costs(conn, txs)
        next_epoch = self._store_metadata_int(conn, "epoch") + 1
        claim_keys, claim_pools = self._invalidate_claims_after_rollback(
            conn, ancestor, next_epoch,
        )
        affected_pools.update(claim_pools)
        self._invalidate_cache(
            conn, affected_pools, owners=bool(keys or claim_keys),
        )
        conn.execute(
            "INSERT INTO lp_accounting_meta(key,value) VALUES('dirty','1') "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
        )

    def _rollback_deferred(
        self, conn: sqlite3.Connection, ancestor: int,
    ) -> None:
        keys = {
            str(row[0]) for row in conn.execute(
                "SELECT DISTINCT k.position_key "
                "FROM lp_accounting_event_keys k "
                "JOIN events e ON e.id=k.event_id "
                "WHERE e.block_number>?",
                (ancestor,),
            ).fetchall()
        }
        keys.update(str(row[0]) for row in conn.execute(
            "SELECT DISTINCT position_key FROM lp_accounting_effects "
            "WHERE block_number>?",
            (ancestor,),
        ).fetchall())
        keys.update(str(row[0]) for row in conn.execute(
            "SELECT position_key FROM lp_accounting_positions "
            "WHERE last_block>?",
            (ancestor,),
        ).fetchall())
        affected_pools: set[str] = set()
        affected_txs: set[str] = set()
        for batch in _batches(sorted(keys)):
            marks = ",".join("?" for _ in batch)
            affected_pools.update(
                str(row[0]).lower()
                for row in conn.execute(
                    "SELECT pool_id FROM lp_accounting_positions "
                    f"WHERE position_key IN ({marks}) "
                    "AND pool_id IS NOT NULL",
                    batch,
                ).fetchall()
            )
            affected_txs.update(
                str(row[0])
                for row in conn.execute(
                    "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                    f"WHERE position_key IN ({marks}) AND tx_hash<>''",
                    batch,
                ).fetchall()
            )
        next_epoch = self._store_metadata_int(conn, "epoch") + 1
        self._queue_position_keys(
            conn,
            {key: (ancestor + 1, 0, 0) for key in keys},
            epoch=next_epoch,
        )
        conn.execute(
            "DELETE FROM lp_accounting_event_keys WHERE event_id IN "
            "(SELECT id FROM events WHERE block_number>?)",
            (ancestor,),
        )
        conn.execute(
            "DELETE FROM lp_accounting_event_keys "
            "WHERE event_id NOT IN (SELECT id FROM events)"
        )
        for batch in _batches(sorted(keys)):
            marks = ",".join("?" for _ in batch)
            # Financial rows must disappear immediately after rollback, but
            # surviving openings must retain their published identities even
            # if the process restarts before deferred replay.
            conn.execute(
                "INSERT OR REPLACE INTO lp_accounting_replay_identities "
                "SELECT p.position_key,"
                "COALESCE(json_extract(p.state_json,'$.episode_ordinal'),0),"
                "(SELECT json_group_array(json_array("
                "e.id,e.ordinal,e.opened_block,e.opened_tx_index,e.opened_log_index)) "
                "FROM lp_accounting_episodes e WHERE e.position_key=p.position_key) "
                "FROM lp_accounting_positions p "
                f"WHERE p.position_key IN ({marks})", batch,
            )
            for table in (
                "lp_accounting_effects", "lp_ownership_intervals",
                "lp_accounting_episodes", "lp_accounting_positions",
            ):
                conn.execute(
                    f"DELETE FROM {table} WHERE position_key IN ({marks})",
                    batch,
                )
        for batch in _batches(sorted(affected_txs)):
            marks = ",".join("?" for _ in batch)
            conn.execute(
                "DELETE FROM lp_accounting_tx_costs "
                f"WHERE tx_hash IN ({marks})",
                batch,
            )
        if not keys:
            self._finish_if_idle(conn, epoch=next_epoch)
        claim_keys, claim_pools = self._invalidate_claims_after_rollback(
            conn, ancestor, next_epoch,
        )
        affected_pools.update(claim_pools)
        self._invalidate_cache(
            conn, affected_pools, owners=bool(keys or claim_keys),
        )

    def _invalidate_cache(
            self, conn: sqlite3.Connection, pool_ids: Iterable[str], *,
            owners: bool = True,
    ) -> None:
        pools = sorted({str(item).lower() for item in pool_ids})
        conn.executemany(
            "INSERT INTO lp_accounting_pool_generations(pool_id,generation) "
            "VALUES(?,1) ON CONFLICT(pool_id) DO UPDATE SET "
            "generation=lp_accounting_pool_generations.generation+1",
            ((pool_id,) for pool_id in pools),
        )
        if owners:
            with self._cache_lock:
                self._owners_generation += 1
                self._owners_cache.clear()
                self._owner_activity_cache.clear()

    def _event_rows(self, conn: sqlite3.Connection, key: str,
                    ids: Sequence[int] | None = None,
                    ancestor: int | None = None) -> list[dict[str, Any]]:
        return list(self._iter_event_rows(conn, key, ids, ancestor))

    @staticmethod
    def _iter_event_rows(conn: sqlite3.Connection, key: str,
                         ids: Sequence[int] | None = None,
                         ancestor: int | None = None) -> Iterator[dict[str, Any]]:
        clauses = ["k.position_key=?"]
        args: list[Any] = [key]
        if ids is not None:
            if not ids:
                return
            clauses.append("e.id IN (" + ",".join("?" for _ in ids) + ")")
            args.extend(ids)
        if ancestor is not None:
            clauses.append("e.block_number<=?")
            args.append(ancestor)
        cursor = conn.execute(
            f"SELECT {_EVENT_SELECT} FROM lp_accounting_event_keys k "
            "JOIN events e ON e.id=k.event_id WHERE " + " AND ".join(clauses) +
            " ORDER BY e.block_number,e.tx_index,e.log_index,e.id",
            args,
        )
        names = [item[0] for item in cursor.description or ()]
        while rows := cursor.fetchmany(_EVENT_FETCH_ROWS):
            for row in rows:
                yield dict(zip(names, row))

    def _append_position(
        self, conn: sqlite3.Connection, key: str, event_ids: Sequence[int], *,
        refresh_values: bool = True,
        position: Mapping[str, Any] | None | object = _MISSING,
        writes: _ReplayWrites | None = None,
        flush_writes: bool = True,
    ) -> bool:
        if not event_ids:
            return False
        if position is _MISSING:
            position = _one(conn.execute(
                "SELECT * FROM lp_accounting_positions WHERE position_key=?", (key,),
            ))
        if not isinstance(position, Mapping):
            return False
        events: list[dict[str, Any]] = []
        for batch in _batches(event_ids):
            marks = ",".join("?" for _ in batch)
            if conn.execute(
                "SELECT 1 FROM lp_accounting_effects "
                f"WHERE event_id IN ({marks}) LIMIT 1",
                batch,
            ).fetchone() is not None:
                return False
            events.extend(self._event_rows(conn, key, batch))
        if len(events) != len(event_ids):
            return False
        events.sort(key=_order)
        last = (int(position["last_block"]), int(position["last_tx_index"]),
                int(position["last_log_index"]), -1)
        # Pinned before/after snapshots are block-boundary reads.  A second
        # position event in the same block must replay the whole block so those
        # snapshots are applied only at the block edges.
        if any(_order(event)[:3] <= last[:3] or _order(event)[0] == last[0]
               for event in events):
            return False
        state = _json(position.get("state_json"))
        if not state or state.get("version") != _SCHEMA_VERSION:
            return False
        self._derive(
            conn, key, events, state, refresh_values=refresh_values,
            writes=writes, flush_writes=flush_writes,
        )
        return True

    def _rebuild_position(
        self, conn: sqlite3.Connection, key: str, ancestor: int | None = None, *,
        refresh_values: bool = True, clear: bool = True,
    ) -> tuple[set[str], set[str]]:
        events = self._iter_event_rows(conn, key, ancestor=ancestor)
        first = next(events, None)
        if self._history_truncated(conn, key, first):
            return set(), set()
        if first is not None:
            return self._derive(
                conn, key, chain((first,), events), None,
                refresh_values=refresh_values,
                writes=_ReplayWrites(key) if clear else None,
            )
        if clear:
            affected_txs = {
                str(row[0]) for row in conn.execute(
                    "SELECT DISTINCT tx_hash FROM lp_accounting_effects "
                    "WHERE position_key=? AND tx_hash<>''", (key,),
                ).fetchall()
            }
            conn.execute("DELETE FROM lp_accounting_effects WHERE position_key=?", (key,))
            conn.execute("DELETE FROM lp_ownership_intervals WHERE position_key=?", (key,))
            conn.execute("DELETE FROM lp_accounting_episodes WHERE position_key=?", (key,))
            conn.execute("DELETE FROM lp_accounting_positions WHERE position_key=?", (key,))
            return affected_txs, set()
        return set(), set()

    def _history_truncated(
        self, conn: sqlite3.Connection, key: str,
        first: Mapping[str, Any] | None,
    ) -> bool:
        """True when retention pruning removed events a full replay needs.

        A replay starts from an empty state, so it must see the event that
        opened the position's first stored episode. Older builds pruned closed
        positions' events; replaying what survived would replace or delete
        their stored results, so the replay is refused and the rows are kept.
        """
        floor = self._store_metadata_int(conn, "history_floor_block")
        if floor <= 0:
            return False
        opened = conn.execute(
            "SELECT opened_block,opened_tx_index,opened_log_index "
            "FROM lp_accounting_episodes WHERE position_key=? "
            "ORDER BY opened_block,opened_tx_index,opened_log_index LIMIT 1",
            (key,),
        ).fetchone()
        if opened is None or int(opened[0]) >= floor:
            return False
        # ``first`` is the earliest event a replay would see.
        if first is not None and (
            int(first["block_number"]), int(first["tx_index"]), int(first["log_index"]),
        ) <= (int(opened[0]), int(opened[1]), int(opened[2])):
            return False
        logger.warning(
            "accounting replay of %s refused: its history before block %d was pruned",
            key, floor,
        )
        return True

    @staticmethod
    def _new_state(key: str, event: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "version": _SCHEMA_VERSION,
            "position_key": key,
            "token_id": None if event.get("token_id") is None else str(event.get("token_id")),
            "pool_id": event.get("pool_id"),
            "protocol": event.get("protocol"),
            "tick_lower": event.get("tick_lower"),
            "tick_upper": event.get("tick_upper"),
            "liquidity": None,
            "liquidity_known": False,
            "pending0": None,
            "pending1": None,
            "pending_known": False,
            "owed0": None,
            "owed_block": None,
            "owed1": None,
            "owed_known": False,
            "settled": False,
            "owner": None,
            "custody": None,
            "identity_basis": "unknown",
            "minted_to_owner": False,
            "history_complete": False,
            "episode_ordinal": 0,
            "active_episode": None,
            "ownership_ordinal": 0,
            "active_ownership": None,
            "first_order": list(_order(event)),
            "first_timestamp": int(event.get("timestamp") or 0),
            "last_order": list(_order(event)),
            "last_timestamp": int(event.get("timestamp") or 0),
        }

    def _derive(
        self, conn: sqlite3.Connection, key: str,
        events: Iterable[dict[str, Any]], state: dict[str, Any] | None,
        *, refresh_values: bool = True,
        writes: _ReplayWrites | None = None,
        flush_writes: bool = True,
    ) -> tuple[set[str], set[str]]:
        pool_cache: dict[str, dict[str, Any]] = {}
        restored = False
        # Every look-ahead below is keyed by block, so an ordered history is
        # replayed one block at a time without holding the whole position.
        for _block, block_events in groupby(
            events, key=lambda event: int(event.get("block_number") or 0),
        ):
            prepared_events = list(block_events)
            state_indices: list[int] = []
            for index, event in enumerate(prepared_events):
                data = _json(event.get("data"))
                event["data"] = data
                if (_event_position_state(data, "before") is not None
                        or _event_position_state(data, "after") is not None):
                    state_indices.append(index)
            if state is None:
                state = self._new_state(key, prepared_events[0])
            if not restored:
                restored = True
                if writes is not None:
                    writes.restore_episode_identity(conn, state)
            # V3 manager transactions emit the pool event before the ERC-721
            # mint and the final Collect before the ERC-721 burn.  Those
            # verified transfers prove the missing boundary state even though
            # their logs follow the financial event.
            first_add_by_tx: dict[tuple[int, str], dict[str, Any]] = {}
            last_collect_by_tx: dict[tuple[int, str], dict[str, Any]] = {}
            for event in prepared_events:
                tx = (
                    int(event.get("tx_index") or 0),
                    str(event.get("tx_hash") or "").lower(),
                )
                kind = str(event.get("kind") or "").lower()
                if kind == "add":
                    first_add_by_tx.setdefault(tx, event)
                elif kind == "collect":
                    last_collect_by_tx[tx] = event
                elif kind == "transfer":
                    data = event["data"]
                    if _flag(data.get("mint")) and tx in first_add_by_tx:
                        first_add_by_tx[tx]["data"]["_verified_mint_after"] = True
                    if _flag(data.get("burn")) and tx in last_collect_by_tx:
                        last_collect_by_tx[tx]["data"]["_verified_burn_after"] = True
            for index, event in enumerate(prepared_events):
                data = event["data"]
                if state_indices:
                    if index != state_indices[0]:
                        data.pop("position_before", None)
                    if index != state_indices[-1]:
                        data.pop("position_after", None)
                pool_id = event.get("pool_id") or state.get("pool_id")
                if pool_id and pool_id not in pool_cache:
                    pool_cache[str(pool_id)] = self._pool_row(conn, str(pool_id))
                pool = pool_cache.get(str(pool_id), {}) if pool_id else {}
                self._process_event(conn, state, event, data, pool, writes)
        if state is None:
            raise ValueError(f"accounting replay of {key} has no events")
        active = state.get("active_episode")
        if isinstance(active, Mapping):
            self._save_episode(conn, dict(active), writes)
        self._save_position(conn, state, writes)
        replay_changes = (
            writes.flush(conn)
            if writes is not None and flush_writes else (set(), set())
        )
        if refresh_values and (writes is None or flush_writes):
            self._refresh_position_value(conn, key)
            active = state.get("active_episode")
            if isinstance(active, Mapping):
                self._refresh_episode_value(conn, str(active["id"]))
        return replay_changes

    def _pool_row(self, conn: sqlite3.Connection, pool_id: str) -> dict[str, Any]:
        try:
            return _one(conn.execute("SELECT * FROM pools WHERE id=?", (pool_id,))) or {}
        except sqlite3.OperationalError:
            return {}

    @staticmethod
    def _event_owner(
        event: Mapping[str, Any], data: Mapping[str, Any],
    ) -> tuple[str | None, str | None, str]:
        owner = _address(event.get("owner"))
        custody = _address(event.get("custody"))
        basis = str(
            event.get("identity_basis")
            or data.get("identity_basis")
            or ("verified" if owner else "custody" if custody else "unknown")
        )
        return owner, custody, basis

    @staticmethod
    def _transfer_parties(
        event: Mapping[str, Any], data: Mapping[str, Any],
    ) -> tuple[str | None, str | None]:
        source = None
        target = None
        for name in ("from", "from_address", "prior_owner", "previous_owner", "sender"):
            source = _address(data.get(name))
            if source:
                break
        for name in ("to", "to_address", "new_owner", "recipient"):
            target = _address(data.get(name))
            if target:
                break
        if target is None:
            target = _address(event.get("owner"))
        if source is None and _flag(data.get("mint")):
            source = _ZERO_ADDRESS
        if target is None and _flag(data.get("burn")):
            target = _ZERO_ADDRESS
        return source, target

    def _process_transfer(
        self, conn: sqlite3.Connection, state: dict[str, Any],
        event: Mapping[str, Any], data: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> str | None:
        source, target = self._transfer_parties(event, data)
        target = None if target == _ZERO_ADDRESS else target
        source_zero = source == _ZERO_ADDRESS
        current_owner = _address(state.get("owner"))
        order = _order(event)
        timestamp = int(event.get("timestamp") or 0)
        ownership = state.get("active_ownership")
        if isinstance(ownership, Mapping) and (target != current_owner or target is None):
            finished = dict(ownership)
            finished.update({
                "end_block": order[0], "end_tx_index": order[1],
                "end_log_index": order[2], "end_timestamp": timestamp,
                "complete": bool(source is None or current_owner is None or source == current_owner),
            })
            self._save_ownership(conn, finished, writes)
            state["active_ownership"] = None
        active = state.get("active_episode")
        regular_transfer = not source_zero and target is not None and target != current_owner
        burn = target is None and source is not None and source != _ZERO_ADDRESS
        if isinstance(active, Mapping) and regular_transfer:
            old = dict(active)
            old.update({
                "closed_block": order[0], "closed_tx_index": order[1],
                "closed_log_index": order[2], "closed_at": timestamp,
                "last_timestamp": timestamp, "status": "transferred_out",
                "claims_complete": False,
            })
            self._save_episode(conn, old, writes)
            state["active_episode"] = None
            state["settled"] = False
        elif isinstance(active, Mapping) and burn:
            old = dict(active)
            if (state.get("liquidity_known") and int(state.get("liquidity") or 0) == 0
                    and state.get("pending_known")
                    and int(state.get("pending0") or 0) == 0
                    and int(state.get("pending1") or 0) == 0):
                old.update({
                    "closed_block": order[0], "closed_tx_index": order[1],
                    "closed_log_index": order[2], "closed_at": timestamp,
                    "last_timestamp": timestamp, "status": "complete",
                    "claims_complete": True,
                    "close_price0_usd": _finite_float(event.get("price0_usd")),
                    "close_price1_usd": _finite_float(event.get("price1_usd")),
                })
                state["settled"] = True
            else:
                old.update({
                    "closed_block": order[0], "closed_tx_index": order[1],
                    "closed_log_index": order[2], "closed_at": timestamp,
                    "last_timestamp": timestamp, "status": "nft_burn_unsettled",
                    "claims_complete": False,
                })
                state["settled"] = False
            self._save_episode(conn, old, writes)
            state["active_episode"] = None
        state["owner"] = target
        event_owner, custody, basis = self._event_owner(event, data)
        if target is not None:
            state["identity_basis"] = basis if event_owner == target else "verified_nft_transfer"
            if custody:
                state["custody"] = custody
            if (
                source_zero and target == current_owner
                and isinstance(ownership, Mapping)
                and ownership.get("acquired_by") == "mint"
            ):
                state["minted_to_owner"] = True
                state["settled"] = False
                return source
            if source == current_owner and target == current_owner:
                state["minted_to_owner"] = False
                return source
            state["ownership_ordinal"] = int(state.get("ownership_ordinal") or 0) + 1
            acquired = "mint" if source_zero else "transfer"
            interval = {
                "position_key": state["position_key"],
                "ordinal": state["ownership_ordinal"],
                "token_id": state.get("token_id") or event.get("token_id"),
                "owner": target,
                "custody": state.get("custody"),
                "identity_basis": state["identity_basis"],
                "acquired_by": acquired,
                "start_block": order[0], "start_tx_index": order[1],
                "start_log_index": order[2], "start_timestamp": timestamp,
                "end_block": None, "end_tx_index": None, "end_log_index": None,
                "end_timestamp": None, "complete": True,
            }
            state["active_ownership"] = interval
            self._save_ownership(conn, interval, writes)
            state["minted_to_owner"] = source_zero
            if source_zero:
                state["settled"] = False
            has_transferred_inventory = bool(
                not state.get("liquidity_known")
                or int(state.get("liquidity") or 0) > 0
                or not state.get("pending_known")
                or int(state.get("pending0") or 0) != 0
                or int(state.get("pending1") or 0) != 0
                or not state.get("owed_known")
                or int(state.get("owed0") or 0) != 0
                or int(state.get("owed1") or 0) != 0
            )
            if regular_transfer and has_transferred_inventory:
                state["active_episode"] = self._new_episode(
                    state, event, history_complete=bool(state.get("history_complete")),
                    transferred_basis=True, writes=writes,
                )
                state["settled"] = False
        elif burn:
            state["identity_basis"] = "burned"
        return source

    def _update_identity(
        self, conn: sqlite3.Connection, state: dict[str, Any],
        event: Mapping[str, Any], data: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> None:
        owner, custody, basis = self._event_owner(event, data)
        if custody:
            state["custody"] = custody
        if owner is None:
            return
        current = _address(state.get("owner"))
        if current is None:
            state["owner"] = owner
            state["identity_basis"] = basis
            active = state.get("active_episode")
            if isinstance(active, dict) and active.get("owner") is None:
                active["owner"] = owner
                active["identity_basis"] = basis
                active["identity_complete"] = True
            if state.get("active_ownership") is None:
                order = _order(event)
                state["ownership_ordinal"] = int(state.get("ownership_ordinal") or 0) + 1
                verified_mint = _flag(data.get("_verified_mint_after"))
                interval = {
                    "position_key": state["position_key"],
                    "ordinal": state["ownership_ordinal"],
                    "token_id": state.get("token_id") or event.get("token_id"),
                    "owner": owner, "custody": state.get("custody"),
                    "identity_basis": basis,
                    "acquired_by": "mint" if verified_mint else "observed",
                    "start_block": order[0], "start_tx_index": order[1],
                    "start_log_index": order[2],
                    "start_timestamp": int(event.get("timestamp") or 0),
                    "end_block": None, "end_tx_index": None,
                    "end_log_index": None, "end_timestamp": None,
                    "complete": verified_mint,
                }
                state["active_ownership"] = interval
                self._save_ownership(conn, interval, writes)
        elif current != owner:
            active = state.get("active_episode")
            if isinstance(active, dict):
                active["identity_complete"] = False
                active["identity_conflict"] = True

    def _process_event(
        self, conn: sqlite3.Connection, state: dict[str, Any],
        event: Mapping[str, Any], data: Mapping[str, Any],
        pool: Mapping[str, Any], writes: _ReplayWrites | None = None,
    ) -> None:
        kind = str(event.get("kind") or "unknown").lower()
        protocol = str(event.get("protocol") or state.get("protocol") or "unknown").lower()
        if protocol != "nft":
            state["protocol"] = protocol
        if event.get("pool_id"):
            state["pool_id"] = str(event["pool_id"])
        if event.get("token_id") is not None:
            state["token_id"] = str(event["token_id"])
        if event.get("tick_lower") is not None:
            state["tick_lower"] = int(event["tick_lower"])
        if event.get("tick_upper") is not None:
            state["tick_upper"] = int(event["tick_upper"])
        transfer_source = None
        if kind == "transfer" or protocol == "nft":
            transfer_source = self._process_transfer(
                conn, state, event, data, writes,
            )
        else:
            self._update_identity(conn, state, event, data, writes)
        before = _event_position_state(data, "before")
        after = _event_position_state(data, "after")
        before_liq = _state_number(before, "liquidity")
        after_liq = _state_number(after, "liquidity")
        delta = _raw_int(event.get("liquidity_delta"))
        if delta is not None:
            if kind == "add" and delta < 0:
                delta = -delta
            elif kind == "remove" and delta > 0:
                delta = -delta
        verified_mint = _flag(data.get("_verified_mint_after"))
        previous_known = bool(state.get("liquidity_known"))
        previous_liq = int(state.get("liquidity") or 0) if previous_known else None
        if verified_mint:
            previous_liq = 0
            previous_known = True
        if before_liq is not None:
            previous_liq = before_liq
            previous_known = True
        if after_liq is None and previous_known and delta is not None:
            after_liq = previous_liq + delta  # type: ignore[operator]
        if after_liq is not None and after_liq < 0:
            # A malformed or mismatched delta cannot establish position state.
            after_liq = None
        before_owed0 = _state_number(before, "tokens_owed0", "tokensOwed0")
        before_owed1 = _state_number(before, "tokens_owed1", "tokensOwed1")
        claims_known_nonempty = bool(
            before is not None and before.get("claims_empty") is False
            or before_owed0 is not None and before_owed0 > 0
            or before_owed1 is not None and before_owed1 > 0
        )
        before_claims_empty = (
            before.get("claims_empty") is True if before is not None else False
        )
        if before_owed0 is not None and before_owed1 is not None:
            before_claims_empty = before_owed0 == 0 and before_owed1 == 0
        prior_claims_empty = bool(
            verified_mint
            or (
                not claims_known_nonempty
                and (
                    before_claims_empty
                    or state.get("minted_to_owner")
                    or state.get("settled")
                    or (
                        state.get("pending_known")
                        and int(state.get("pending0") or 0) == 0
                        and int(state.get("pending1") or 0) == 0
                        and state.get("owed_known")
                        and int(state.get("owed0") or 0) == 0
                        and int(state.get("owed1") or 0) == 0
                    )
                )
            )
        )
        zero_liquidity_proven = bool(
            verified_mint
            or previous_known and previous_liq == 0
            or _flag(data.get("zero_baseline"))
            or state.get("minted_to_owner") and kind == "add" and previous_liq in (None, 0)
        )
        zero_proven = zero_liquidity_proven and prior_claims_empty
        if after_liq is not None:
            state["liquidity"] = str(after_liq)
            state["liquidity_known"] = True
        elif delta is not None and not previous_known:
            state["liquidity"] = None
            state["liquidity_known"] = False
        if zero_proven:
            state["history_complete"] = True
            ownership = state.get("active_ownership")
            if isinstance(ownership, dict) and ownership.get("acquired_by") == "observed":
                ownership["complete"] = True
                self._save_ownership(conn, ownership, writes)
            if not state.get("pending_known"):
                state["pending0"] = "0"
                state["pending1"] = "0"
                state["pending_known"] = True
            if verified_mint:
                state["owed0"] = "0"
                state["owed1"] = "0"
                state["owed_known"] = True
                state["owed_block"] = int(event.get("block_number") or 0)
        active = state.get("active_episode")
        begins = kind == "add" and delta is not None and delta > 0 and (
            active is None or previous_liq == 0)
        ambiguous_reentry = bool(
            begins and zero_liquidity_proven and not prior_claims_empty
        )
        if begins and isinstance(active, Mapping):
            old = dict(active)
            settled_prior = (
                state.get("pending_known") and int(state.get("pending0") or 0) == 0
                and int(state.get("pending1") or 0) == 0 and old.get("claims_complete")
            )
            if not settled_prior:
                ambiguous_reentry = True
                old.update({
                    "closed_block": _order(event)[0], "closed_tx_index": _order(event)[1],
                    "closed_log_index": _order(event)[2],
                    "closed_at": int(event.get("timestamp") or 0),
                    "last_timestamp": int(event.get("timestamp") or 0),
                    "status": "ambiguous_reentry", "ambiguous_reentry": True,
                    "claims_complete": False,
                })
                self._save_episode(conn, old, writes)
            state["active_episode"] = None
            active = None
        if begins and active is None:
            state["settled"] = False
            active = self._new_episode(
                state, event,
                history_complete=zero_proven and bool(state.get("history_complete")),
                transferred_basis=False, writes=writes,
            )
            if ambiguous_reentry:
                active["ambiguous_reentry"] = True
                active["fees_complete"] = False
                active["status"] = "ambiguous_reentry"
            state["active_episode"] = active
        elif active is None and kind in ("remove", "collect", "checkpoint"):
            active = self._new_episode(
                state, event, history_complete=False, transferred_basis=False, writes=writes,
            )
            active["status"] = "partial_history"
            state["active_episode"] = active
        effect = self._financial_effect(state, event, data, pool, active)
        if isinstance(active, dict):
            self._apply_effect(active, effect, event)
        self._update_claim_state(state, event, before, after, effect)
        active = state.get("active_episode")
        if isinstance(active, dict):
            current_liq = int(state.get("liquidity") or 0) if state.get(
                "liquidity_known") else None
            if kind == "remove" and delta == 0:
                active["status"] = "open" if current_liq else active.get("status", "open")
            elif current_liq == 0:
                if self._claims_settled(state, protocol, data):
                    active.update({
                        "closed_block": _order(event)[0],
                        "closed_tx_index": _order(event)[1],
                        "closed_log_index": _order(event)[2],
                        "closed_at": int(event.get("timestamp") or 0),
                        "last_timestamp": int(event.get("timestamp") or 0),
                        "status": "complete", "claims_complete": True,
                        "close_price0_usd": _finite_float(event.get("price0_usd")),
                        "close_price1_usd": _finite_float(event.get("price1_usd")),
                    })
                    if (
                        protocol == "v3"
                        and active.get("history_complete")
                        and not active.get("transferred_basis")
                        and not active.get("ambiguous_reentry")
                        and active.get("release_complete")
                    ):
                        released0 = int(active.get("released0") or 0)
                        released1 = int(active.get("released1") or 0)
                        proceeds0 = int(active.get("proceeds0") or 0)
                        proceeds1 = int(active.get("proceeds1") or 0)
                        if proceeds0 >= released0 and proceeds1 >= released1:
                            active["principal_withdrawal0"] = released0
                            active["principal_withdrawal1"] = released1
                            active["fees0"] = proceeds0 - released0
                            active["fees1"] = proceeds1 - released1
                    self._save_episode(conn, active, writes)
                    state["settled"] = True
                    state["active_episode"] = None
                else:
                    active["status"] = "awaiting_claim"
                    active["claims_complete"] = False
            elif current_liq is not None and current_liq > 0:
                active["status"] = "open"
        if kind == "transfer" or protocol == "nft":
            effect["gas_owner"] = (
                None if transfer_source == _ZERO_ADDRESS else transfer_source
            )
            effect["episode_id"] = None
        else:
            effect["episode_id"] = (
                state.get("active_episode", {}).get("id")
                if isinstance(state.get("active_episode"), Mapping)
                else active.get("id") if isinstance(active, Mapping) else None
            )
        self._save_effect(conn, state, event, effect, writes)
        state["last_order"] = list(_order(event))
        state["last_timestamp"] = int(event.get("timestamp") or 0)

    def _new_episode(self, state: Mapping[str, Any], event: Mapping[str, Any],
                     *, history_complete: bool,
                     transferred_basis: bool,
                     writes: _ReplayWrites | None = None) -> dict[str, Any]:
        protocol = str(state.get("protocol") or event.get("protocol") or "unknown")
        order = _order(event)
        prior = writes.episode_ids.get(order[:3]) if writes is not None else None
        if prior is None:
            ordinal = int(state.get("episode_ordinal") or 0) + 1
            state["episode_ordinal"] = ordinal  # type: ignore[index]
            episode_id = f"{state['position_key']}:{ordinal}"
        else:
            episode_id, ordinal = prior
        owner = _address(state.get("owner"))
        return {
            "id": episode_id, "position_key": state["position_key"],
            "ordinal": ordinal, "token_id": state.get("token_id"),
            "pool_id": state.get("pool_id"), "protocol": protocol,
            "owner": owner, "custody": _address(state.get("custody")),
            "identity_basis": state.get("identity_basis") or "unknown",
            "tick_lower": state.get("tick_lower"), "tick_upper": state.get("tick_upper"),
            "opened_block": order[0], "opened_tx_index": order[1],
            "opened_log_index": order[2], "opened_at": int(event.get("timestamp") or 0),
            "closed_block": None, "closed_tx_index": None, "closed_log_index": None,
            "closed_at": None, "last_timestamp": int(event.get("timestamp") or 0),
            "status": "open", "history_complete": bool(history_complete),
            "identity_complete": owner is not None,
            "transferred_basis": bool(transferred_basis),
            "ambiguous_reentry": False, "identity_conflict": False,
            "trace_complete": True, "claims_complete": False,
            "cashflow_complete": True, "pricing_complete": True,
            "fees_complete": protocol in ("v3", "v4") and not transferred_basis,
            "deposit0": 0, "deposit1": 0, "proceeds0": 0, "proceeds1": 0,
            "released0": 0, "released1": 0, "release_complete": True,
            "principal_withdrawal0": 0, "principal_withdrawal1": 0,
            "fees0": 0, "fees1": 0,
            "deposit_usd": 0.0, "proceeds_usd": 0.0,
            "withdrawal_usd": 0.0, "fees_usd": 0.0,
            "close_price0_usd": None, "close_price1_usd": None,
            "accounting_basis": "canonical_events",
        }

    def _financial_effect(
        self, state: Mapping[str, Any], event: Mapping[str, Any],
        data: Mapping[str, Any], pool: Mapping[str, Any],
        active: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        kind = str(event.get("kind") or "unknown").lower()
        protocol = str(state.get("protocol") or event.get("protocol") or "unknown").lower()
        amount0 = _raw_int(event.get("amount0"))
        amount1 = _raw_int(event.get("amount1"))
        fee0 = _raw_int(event.get("fee_amount0"))
        fee1 = _raw_int(event.get("fee_amount1"))
        result: dict[str, Any] = {
            "deposit0": 0, "deposit1": 0, "proceeds0": 0, "proceeds1": 0,
            "released0": 0, "released1": 0,
            "principal_withdrawal0": 0, "principal_withdrawal1": 0,
            "fees0": 0, "fees1": 0, "deposit_usd": 0.0,
            "proceeds_usd": 0.0, "withdrawal_usd": 0.0, "fees_usd": 0.0,
            "cashflow_exact": True, "pricing_exact": True,
            "fees_exact": True, "allocation_exact": True, "release_exact": True,
            "trace_exact": True,
            "basis": str(event.get("accounting_basis") or "canonical_event"),
        }
        if protocol == "v4" and kind in ("add", "remove", "collect", "checkpoint"):
            trace_ok = _flag(data.get("trace_complete"))
            cash0 = _raw_int(event.get("cashflow0"))
            cash1 = _raw_int(event.get("cashflow1"))
            if cash0 is None:
                cash0 = _state_number(data.get("caller_delta") if isinstance(
                    data.get("caller_delta"), Mapping) else None, "amount0")
            if cash1 is None:
                cash1 = _state_number(data.get("caller_delta") if isinstance(
                    data.get("caller_delta"), Mapping) else None, "amount1")
            exact_fees = _flag(data.get("fees_accrued_exact"))
            accrued = data.get("fees_accrued") if isinstance(data.get("fees_accrued"), Mapping) else None
            if fee0 is None:
                fee0 = _state_number(accrued, "amount0")
            if fee1 is None:
                fee1 = _state_number(accrued, "amount1")
            result["trace_exact"] = trace_ok
            if not trace_ok or cash0 is None or cash1 is None:
                result["cashflow_exact"] = False
                result["pricing_exact"] = False
            else:
                result["deposit0"], result["deposit1"] = max(0, -cash0), max(0, -cash1)
                result["proceeds0"], result["proceeds1"] = max(0, cash0), max(0, cash1)
            principal_delta = (
                data.get("principal_delta")
                if isinstance(data.get("principal_delta"), Mapping) else None
            )
            principal0 = _state_number(principal_delta, "amount0")
            principal1 = _state_number(principal_delta, "amount1")
            if (_flag(data.get("principal_delta_exact"))
                    and principal0 is not None and principal1 is not None):
                result["principal_withdrawal0"] = max(0, principal0)
                result["principal_withdrawal1"] = max(0, principal1)
            else:
                result["allocation_exact"] = False
            if not exact_fees or fee0 is None or fee1 is None:
                result["fees_exact"] = False
            else:
                result["fees0"], result["fees1"] = max(0, fee0), max(0, fee1)
            result["basis"] = str(data.get("cashflow_basis") or "v4_caller_delta")
        elif protocol == "v3":
            if kind == "add":
                if amount0 is None or amount1 is None:
                    result["cashflow_exact"] = False
                    result["pricing_exact"] = False
                else:
                    result["deposit0"], result["deposit1"] = abs(amount0), abs(amount1)
            elif kind == "collect":
                if amount0 is None or amount1 is None:
                    result["cashflow_exact"] = False
                    result["pricing_exact"] = False
                    result["fees_exact"] = False
                    result["allocation_exact"] = False
                else:
                    collected0, collected1 = abs(amount0), abs(amount1)
                    result["proceeds0"], result["proceeds1"] = collected0, collected1
                    pending_known = bool(state.get("pending_known"))
                    pending0 = int(state.get("pending0") or 0) if pending_known else None
                    pending1 = int(state.get("pending1") or 0) if pending_known else None
                    if fee0 is not None and fee1 is not None:
                        fees0, fees1 = max(0, fee0), max(0, fee1)
                        principal0 = max(0, collected0 - min(collected0, fees0))
                        principal1 = max(0, collected1 - min(collected1, fees1))
                    else:
                        after_state = _event_position_state(data, "after")
                        final_settlement = bool(
                            (
                                after_state is not None
                                and after_state.get("claims_empty") is True
                                or _flag(data.get("_verified_burn_after"))
                            )
                            and pending0 is not None and pending1 is not None
                            and collected0 >= pending0 and collected1 >= pending1
                        )
                        fees_only = pending0 == 0 and pending1 == 0
                        if pending0 is not None and pending1 is not None and (
                                final_settlement or fees_only):
                            principal0, principal1 = pending0, pending1
                            fees0, fees1 = collected0 - principal0, collected1 - principal1
                        else:
                            principal0 = principal1 = fees0 = fees1 = 0
                            result["fees_exact"] = False
                            result["allocation_exact"] = False
                    result["principal_withdrawal0"] = principal0
                    result["principal_withdrawal1"] = principal1
                    result["fees0"], result["fees1"] = fees0, fees1
            elif kind == "remove":
                # Burn only converts liquidity principal into tokensOwed.  It is
                # not a wallet receipt and therefore never enters proceeds.
                if amount0 is None or amount1 is None:
                    result["fees_exact"] = False
                    result["release_exact"] = False
                else:
                    result["released0"], result["released1"] = abs(amount0), abs(amount1)
            result["basis"] = "v3_mint_burn_collect"
        elif protocol == "v2":
            result["fees_exact"] = False
            if kind == "add":
                if amount0 is None or amount1 is None:
                    result["cashflow_exact"] = False
                    result["pricing_exact"] = False
                else:
                    result["deposit0"], result["deposit1"] = abs(amount0), abs(amount1)
            elif kind == "remove":
                if amount0 is None or amount1 is None:
                    result["cashflow_exact"] = False
                    result["pricing_exact"] = False
                else:
                    result["proceeds0"], result["proceeds1"] = abs(amount0), abs(amount1)
                    result["principal_withdrawal0"] = result["proceeds0"]
                    result["principal_withdrawal1"] = result["proceeds1"]
            result["basis"] = "v2_observed_cashflow"
        elif kind in ("add", "remove", "collect"):
            cash0, cash1 = _raw_int(event.get("cashflow0")), _raw_int(event.get("cashflow1"))
            if cash0 is None or cash1 is None:
                result["cashflow_exact"] = False
                result["pricing_exact"] = False
            else:
                result["deposit0"], result["deposit1"] = max(0, -cash0), max(0, -cash1)
                result["proceeds0"], result["proceeds1"] = max(0, cash0), max(0, cash1)
            result["fees_exact"] = False
        decimals0 = _raw_int(pool.get("decimals0"))
        decimals1 = _raw_int(pool.get("decimals1"))
        for prefix, field in (
            ("deposit", "deposit_usd"), ("proceeds", "proceeds_usd"),
            ("principal_withdrawal", "withdrawal_usd"), ("fees", "fees_usd"),
        ):
            value = _token_value(
                int(result[f"{prefix}0"]), int(result[f"{prefix}1"]),
                event.get("price0_usd"), event.get("price1_usd"),
                decimals0, decimals1,
            )
            if value is None:
                if prefix == "deposit":
                    value = _finite_float(event.get("deposit_usd"))
                elif prefix == "proceeds":
                    value = _finite_float(event.get("withdrawal_usd"))
                elif prefix == "fees":
                    value = _finite_float(event.get("fees_usd"))
                elif prefix == "principal_withdrawal":
                    withdrawal_value = _finite_float(event.get("withdrawal_usd"))
                    fee_value = _finite_float(event.get("fees_usd"))
                    if protocol == "v3" and kind == "collect":
                        value = (
                            max(0.0, withdrawal_value - fee_value)
                            if withdrawal_value is not None and fee_value is not None else None
                        )
                    else:
                        value = withdrawal_value
            result[field] = value
            if value is None and (result[f"{prefix}0"] or result[f"{prefix}1"]):
                result["pricing_exact"] = False
        if not result.get("allocation_exact"):
            result["withdrawal_usd"] = None
            if not result.get("fees_exact"):
                result["fees_usd"] = None
        return result

    @staticmethod
    def _apply_effect(episode: dict[str, Any], effect: Mapping[str, Any],
                      event: Mapping[str, Any]) -> None:
        for name in ("deposit0", "deposit1", "proceeds0", "proceeds1",
                     "released0", "released1", "principal_withdrawal0",
                     "principal_withdrawal1", "fees0", "fees1"):
            episode[name] = int(episode.get(name) or 0) + int(effect.get(name) or 0)
        for name in ("deposit_usd", "proceeds_usd", "withdrawal_usd", "fees_usd"):
            if episode.get(name) is not None:
                value = effect.get(name)
                episode[name] = None if value is None else float(episode[name]) + float(value)
        if not effect.get("cashflow_exact"):
            episode["cashflow_complete"] = False
        if not effect.get("pricing_exact"):
            episode["pricing_complete"] = False
        if not effect.get("fees_exact"):
            episode["fees_complete"] = False
        if not effect.get("release_exact"):
            episode["release_complete"] = False
        if not effect.get("trace_exact"):
            episode["trace_complete"] = False
        episode["accounting_basis"] = str(effect.get("basis") or episode["accounting_basis"])
        episode["last_timestamp"] = int(event.get("timestamp") or episode["last_timestamp"])

    @staticmethod
    def _update_claim_state(state: dict[str, Any], event: Mapping[str, Any],
                            before: Mapping[str, Any] | None,
                            after: Mapping[str, Any] | None,
                            effect: Mapping[str, Any]) -> None:
        kind = str(event.get("kind") or "").lower()
        protocol = str(state.get("protocol") or event.get("protocol") or "").lower()
        if protocol == "v3":
            if kind == "remove":
                amount0, amount1 = _raw_int(event.get("amount0")), _raw_int(event.get("amount1"))
                if state.get("pending_known") and amount0 is not None and amount1 is not None:
                    state["pending0"] = str(int(state.get("pending0") or 0) + abs(amount0))
                    state["pending1"] = str(int(state.get("pending1") or 0) + abs(amount1))
                elif amount0 is None or amount1 is None:
                    state["pending_known"] = False
                    state["pending0"] = state["pending1"] = None
            elif kind == "collect":
                if state.get("pending_known") and effect.get("allocation_exact"):
                    state["pending0"] = str(max(0, int(state.get("pending0") or 0) - int(
                        effect.get("principal_withdrawal0") or 0)))
                    state["pending1"] = str(max(0, int(state.get("pending1") or 0) - int(
                        effect.get("principal_withdrawal1") or 0)))
                elif not effect.get("allocation_exact"):
                    state["pending_known"] = False
                    state["pending0"] = state["pending1"] = None
        owed0 = _state_number(after, "tokens_owed0", "tokensOwed0")
        owed1 = _state_number(after, "tokens_owed1", "tokensOwed1")
        if after is not None and after.get("claims_empty") is True:
            owed0 = 0 if owed0 is None else owed0
            owed1 = 0 if owed1 is None else owed1
        event_data = event.get("data")
        if isinstance(event_data, Mapping) and _flag(
                event_data.get("_verified_burn_after")):
            owed0 = 0
            owed1 = 0
        if owed0 is not None and owed1 is not None:
            state["owed0"], state["owed1"] = str(owed0), str(owed1)
            state["owed_known"] = True
            state["owed_block"] = int(event.get("block_number") or 0)
            if owed0 == 0 and owed1 == 0 and str(state.get("liquidity") or "") == "0":
                state["pending0"] = state["pending1"] = "0"
                state["pending_known"] = True

    @staticmethod
    def _claims_settled(state: Mapping[str, Any], protocol: str,
                        data: Mapping[str, Any]) -> bool:
        if not state.get("liquidity_known") or int(state.get("liquidity") or 0) != 0:
            return False
        if protocol == "v2":
            return True
        if protocol == "v4":
            return _flag(data.get("trace_complete"))
        return bool(
            state.get("pending_known") and int(state.get("pending0") or 0) == 0
            and int(state.get("pending1") or 0) == 0
            and state.get("owed_known") and int(state.get("owed0") or 0) == 0
            and int(state.get("owed1") or 0) == 0
        )

    def _save_effect(
        self, conn: sqlite3.Connection, state: Mapping[str, Any],
        event: Mapping[str, Any], effect: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> None:
        sql = _EFFECT_WRITE_PREFIX
        row = (
            int(event["id"]), state["position_key"], effect.get("episode_id"),
            _address(effect.get("gas_owner") or state.get("owner")),
            _address(state.get("custody")),
            str(event.get("tx_hash") or "").lower(), int(event.get("block_number") or 0),
            int(event.get("tx_index") or 0), int(event.get("log_index") or 0),
            int(event.get("timestamp") or 0), str(event.get("kind") or "unknown"),
            str(effect.get("deposit0")) if effect.get("cashflow_exact") else None,
            str(effect.get("deposit1")) if effect.get("cashflow_exact") else None,
            str(effect.get("proceeds0")) if effect.get("cashflow_exact") else None,
            str(effect.get("proceeds1")) if effect.get("cashflow_exact") else None,
            str(effect.get("principal_withdrawal0"))
            if effect.get("cashflow_exact") and effect.get("allocation_exact") else None,
            str(effect.get("principal_withdrawal1"))
            if effect.get("cashflow_exact") and effect.get("allocation_exact") else None,
            str(effect.get("fees0")) if effect.get("fees_exact") else None,
            str(effect.get("fees1")) if effect.get("fees_exact") else None,
            effect.get("deposit_usd"), effect.get("proceeds_usd"),
            effect.get("withdrawal_usd"), effect.get("fees_usd"),
            int(bool(effect.get("cashflow_exact") and effect.get("pricing_exact")
                     and effect.get("trace_exact") and effect.get("allocation_exact"))),
            str(effect.get("basis") or "unknown"),
        )
        if writes is None:
            _insert_rows(
                conn, sql, (row,), columns=len(row), suffix=_EFFECT_WRITE_SUFFIX,
            )
        else:
            writes.add(
                "effects", int(event["id"]), sql, row, suffix=_EFFECT_WRITE_SUFFIX,
            )

    @staticmethod
    def _save_ownership(
        conn: sqlite3.Connection, interval: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> None:
        sql = (
            "INSERT OR REPLACE INTO lp_ownership_intervals("
            "position_key,ordinal,token_id,owner,custody,identity_basis,acquired_by,"
            "start_block,start_tx_index,start_log_index,start_timestamp,end_block,"
            "end_tx_index,end_log_index,end_timestamp,complete)"
        )
        row = (
            interval["position_key"], int(interval["ordinal"]), interval.get("token_id"),
            interval["owner"], interval.get("custody"), interval["identity_basis"],
            interval["acquired_by"], int(interval["start_block"]),
            int(interval["start_tx_index"]), int(interval["start_log_index"]),
            int(interval["start_timestamp"]), interval.get("end_block"),
            interval.get("end_tx_index"), interval.get("end_log_index"),
            interval.get("end_timestamp"), int(bool(interval.get("complete"))),
        )
        if writes is None:
            _insert_rows(conn, sql, (row,), columns=len(row))
        else:
            writes.add(
                "ownership",
                (str(interval["position_key"]), int(interval["ordinal"])),
                sql, row,
            )

    @staticmethod
    def _episode_qualifiers(episode: Mapping[str, Any]) -> list[str]:
        reasons: list[str] = []
        for flag, reason in (
            (not bool(episode.get("history_complete")), "partial_history"),
            (not bool(episode.get("identity_complete")), "unknown_identity"),
            (bool(episode.get("transferred_basis")), "transferred_basis_unknown"),
            (bool(episode.get("ambiguous_reentry")), "ambiguous_reentry"),
            (not bool(episode.get("trace_complete")), "missing_trace"),
            (not bool(episode.get("cashflow_complete")), "incomplete_cashflows"),
            (not bool(episode.get("pricing_complete")), "incomplete_pricing"),
        ):
            if flag and reason not in reasons:
                reasons.append(reason)
        if episode.get("status") == "awaiting_claim":
            reasons.append("awaiting_claim")
        if episode.get("status") == "nft_burn_unsettled":
            reasons.append("unsettled_claims")
        return reasons

    def _save_episode(
        self, conn: sqlite3.Connection, episode: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> None:
        qualifiers = self._episode_qualifiers(episode)
        sql = (
            "INSERT OR REPLACE INTO lp_accounting_episodes("
            "id,position_key,ordinal,token_id,pool_id,protocol,owner,custody,identity_basis,"
            "tick_lower,tick_upper,opened_block,opened_tx_index,opened_log_index,opened_at,"
            "closed_block,closed_tx_index,closed_log_index,closed_at,last_timestamp,status,"
            "history_complete,identity_complete,transferred_basis,ambiguous_reentry,"
            "trace_complete,claims_complete,cashflow_complete,pricing_complete,fees_complete,"
            "deposit0,deposit1,proceeds0,proceeds1,principal_withdrawal0,"
            "principal_withdrawal1,fees0,fees1,deposit_usd,proceeds_usd,withdrawal_usd,fees_usd,"
            "close_price0_usd,close_price1_usd,current_equity_usd,lp_value_usd,hold_value_usd,"
            "lp_vs_hold_usd,gross_pnl_usd,gas_usd,net_pnl_usd,return_pct,accounting_basis,qualifiers)"
        )
        row = (
            episode["id"], episode["position_key"], int(episode["ordinal"]),
            episode.get("token_id"), episode.get("pool_id"), episode.get("protocol"),
            _address(episode.get("owner")), _address(episode.get("custody")),
            episode.get("identity_basis"), episode.get("tick_lower"),
            episode.get("tick_upper"), int(episode["opened_block"]),
            int(episode["opened_tx_index"]), int(episode["opened_log_index"]),
            int(episode["opened_at"]), episode.get("closed_block"),
            episode.get("closed_tx_index"), episode.get("closed_log_index"),
            episode.get("closed_at"), int(episode["last_timestamp"]), episode["status"],
            int(bool(episode.get("history_complete"))),
            int(bool(episode.get("identity_complete"))),
            int(bool(episode.get("transferred_basis"))),
            int(bool(episode.get("ambiguous_reentry"))),
            int(bool(episode.get("trace_complete"))),
            int(bool(episode.get("claims_complete"))),
            int(bool(episode.get("cashflow_complete"))),
            int(bool(episode.get("pricing_complete"))),
            int(bool(episode.get("fees_complete"))),
            str(episode.get("deposit0") or 0), str(episode.get("deposit1") or 0),
            str(episode.get("proceeds0") or 0), str(episode.get("proceeds1") or 0),
            str(episode.get("principal_withdrawal0") or 0),
            str(episode.get("principal_withdrawal1") or 0),
            str(episode.get("fees0") or 0), str(episode.get("fees1") or 0),
            episode.get("deposit_usd"), episode.get("proceeds_usd"),
            episode.get("withdrawal_usd"), episode.get("fees_usd"),
            episode.get("close_price0_usd"), episode.get("close_price1_usd"),
            episode.get("current_equity_usd"), episode.get("lp_value_usd"),
            episode.get("hold_value_usd"), episode.get("lp_vs_hold_usd"),
            episode.get("gross_pnl_usd"), episode.get("gas_usd"),
            episode.get("net_pnl_usd"), episode.get("return_pct"),
            episode.get("accounting_basis") or "canonical_events",
            json.dumps(qualifiers, separators=(",", ":")),
        )
        if writes is None:
            _insert_rows(conn, sql, (row,), columns=len(row))
        else:
            writes.add("episodes", str(episode["id"]), sql, row)

    def _save_position(
        self, conn: sqlite3.Connection, state: Mapping[str, Any],
        writes: _ReplayWrites | None = None,
    ) -> None:
        active = state.get("active_episode")
        active_id = active.get("id") if isinstance(active, Mapping) else None
        if active_id:
            status = str(active.get("status") or "open")
        elif state.get("liquidity_known") and int(state.get("liquidity") or 0) == 0:
            status = "closed"
        else:
            status = "unresolved"
        settled = bool(state.get("settled") and status == "closed")
        first_order = state["first_order"]
        last_order = state["last_order"]
        sql = (
            "INSERT OR REPLACE INTO lp_accounting_positions("
            "position_key,token_id,pool_id,protocol,owner,custody,identity_basis,tick_lower,"
            "tick_upper,liquidity,liquidity_known,pending_principal0,pending_principal1,"
            "pending_known,tokens_owed0,tokens_owed1,owed_known,active_episode_id,status,"
            "history_complete,first_block,first_timestamp,last_block,last_tx_index,last_log_index,"
            "last_timestamp,principal0,principal1,principal_usd,uncollected_fees_usd,equity_usd,"
            "valuation_block,valuation_timestamp,valuation_basis,state_json)"
        )
        row = (
            state["position_key"], state.get("token_id"), state.get("pool_id"),
            state.get("protocol"), _address(state.get("owner")),
            _address(state.get("custody")), state.get("identity_basis"),
            state.get("tick_lower"), state.get("tick_upper"), state.get("liquidity"),
            int(bool(state.get("liquidity_known"))), state.get("pending0"),
            state.get("pending1"), int(bool(state.get("pending_known"))),
            state.get("owed0"), state.get("owed1"), int(bool(state.get("owed_known"))),
            active_id, status, int(bool(state.get("history_complete"))),
            int(first_order[0]), int(state["first_timestamp"]), int(last_order[0]),
            int(last_order[1]), int(last_order[2]), int(state["last_timestamp"]),
            "0" if settled else None, "0" if settled else None,
            0.0 if settled else None, 0.0 if settled else None,
            0.0 if settled else None, None, None,
            "settled_zero" if settled else "unvalued",
            json.dumps(state, separators=(",", ":"), sort_keys=True),
        )
        if writes is None:
            _insert_rows(conn, sql, (row,), columns=len(row))
        else:
            writes.add("positions", str(state["position_key"]), sql, row)

    @staticmethod
    def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone() is not None

    def _current_values(self, conn: sqlite3.Connection, *,
                        position_key: str | None = None,
                        position_keys: Sequence[str] | None = None) -> dict[str, dict[str, Any]]:
        if not self._table_exists(conn, "lp_pool_state"):
            return {}
        clauses = ["p.active_episode_id IS NOT NULL"]
        args: list[Any] = [self._store_metadata_int(conn, "epoch")]
        if position_key is not None:
            clauses.append("p.position_key=?")
            args.append(position_key)
        if position_keys is not None:
            if not position_keys:
                return {}
            clauses.append(
                "p.position_key IN (" + ",".join("?" for _ in position_keys) + ")"
            )
            args.extend(position_keys)
        rows = _dict_rows(conn.execute(
            "SELECT p.position_key,p.protocol,p.liquidity,p.liquidity_known,"
            "p.tick_lower,p.tick_upper,p.pending_principal0,p.pending_principal1,"
            "p.pending_known,p.tokens_owed0,p.tokens_owed1,p.owed_known,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.block_number "
            "ELSE s.block_number END AS mark_block,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.timestamp "
            "ELSE s.timestamp END AS mark_timestamp,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.sqrt_price_x96 "
            "ELSE s.sqrt_price_x96 END AS mark_sqrt,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.tick "
            "ELSE s.tick END AS mark_tick,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.price0_usd "
            "ELSE s.price0_usd END AS mark_price0,"
            "CASE WHEN c.position_key IS NOT NULL THEN c.price1_usd "
            "ELSE s.price1_usd END AS mark_price1,"
            "c.position_key AS claim_position_key,c.claim0,c.claim1,"
            "m.decimals0,m.decimals1 "
            "FROM lp_accounting_positions p "
            "LEFT JOIN lp_pool_state s ON s.pool_id=p.pool_id "
            "LEFT JOIN lp_accounting_claims c ON c.position_key=p.position_key "
            "AND c.epoch=? AND c.position_last_block=p.last_block "
            "AND c.position_last_tx_index=p.last_tx_index "
            "AND c.position_last_log_index=p.last_log_index "
            "AND c.liquidity=p.liquidity "
            "AND c.position_state_digest=state_json_digest(p.state_json) "
            "LEFT JOIN pools m ON m.id=p.pool_id WHERE " + " AND ".join(clauses), args))
        values: dict[str, dict[str, Any]] = {}
        for row in rows:
            value = self._value_position_row(row)
            values[str(row["position_key"])] = value
        return values

    @staticmethod
    def _value_position_row(row: Mapping[str, Any]) -> dict[str, Any]:
        result = {
            "principal0": None, "principal1": None, "principal_usd": None,
            "claim_principal_usd": None, "uncollected_fees_usd": None, "equity_usd": None,
            "valuation_block": row.get("mark_block"),
            "valuation_timestamp": row.get("mark_timestamp"),
            "valuation_basis": "unknown",
            "_price0_usd": row.get("mark_price0"),
            "_price1_usd": row.get("mark_price1"),
            "_decimals0": row.get("decimals0"),
            "_decimals1": row.get("decimals1"),
            "_active_at_mark": None,
        }
        liquidity = _raw_int(row.get("liquidity")) if row.get("liquidity_known") else None
        sqrt = _raw_int(row.get("mark_sqrt"))
        lower, upper = _raw_int(row.get("tick_lower")), _raw_int(row.get("tick_upper"))
        mark_tick = _raw_int(row.get("mark_tick"))
        if lower is not None and upper is not None and mark_tick is not None:
            result["_active_at_mark"] = lower <= mark_tick < upper
        protocol = str(row.get("protocol") or "")
        if liquidity is None or sqrt is None or lower is None or upper is None or protocol not in (
                "v3", "v4"):
            return result
        try:
            amount0, amount1 = principal_raw(liquidity, sqrt, lower, upper)
        except (TypeError, ValueError, OverflowError):
            return result
        result["principal0"], result["principal1"] = str(amount0), str(amount1)
        principal = _token_value(
            amount0, amount1, row.get("mark_price0"), row.get("mark_price1"),
            _raw_int(row.get("decimals0")), _raw_int(row.get("decimals1")),
        )
        result["principal_usd"] = principal
        claim_proven = row.get("claim_position_key") is not None
        result["valuation_basis"] = (
            f"pinned_current_claim_{protocol}_integer_principal"
            if claim_proven else "pool_current_v3_integer_principal"
        )
        fees: float | None = None
        claim_principal: float | None = None
        pending0 = _raw_int(row.get("pending_principal0"))
        pending1 = _raw_int(row.get("pending_principal1"))
        pending_known = bool(row.get("pending_known"))
        if pending_known and pending0 is not None and pending1 is not None:
            claim_principal = _token_value(
                pending0, pending1, row.get("mark_price0"), row.get("mark_price1"),
                _raw_int(row.get("decimals0")), _raw_int(row.get("decimals1")),
            )
        if claim_proven:
            claim0 = _raw_int(row.get("claim0"))
            claim1 = _raw_int(row.get("claim1"))
            if (
                protocol == "v3"
                and pending_known
                and None not in (claim0, claim1, pending0, pending1)
                and claim0 >= pending0
                and claim1 >= pending1
            ):
                fees = _token_value(
                    claim0 - pending0, claim1 - pending1,
                    row.get("mark_price0"), row.get("mark_price1"),
                    _raw_int(row.get("decimals0")), _raw_int(row.get("decimals1")),
                )
            elif (
                protocol == "v4"
                and pending_known
                and pending0 == 0
                and pending1 == 0
                and claim0 is not None
                and claim1 is not None
            ):
                fees = _token_value(
                    claim0, claim1,
                    row.get("mark_price0"), row.get("mark_price1"),
                    _raw_int(row.get("decimals0")), _raw_int(row.get("decimals1")),
                )
        # tokensOwed excludes lazy fee growth while liquidity is active. It
        # proves the full outstanding claim only after liquidity reaches zero.
        elif liquidity == 0 and row.get("owed_known") and pending_known:
            owed0, owed1 = _raw_int(row.get("tokens_owed0")), _raw_int(row.get("tokens_owed1"))
            if None not in (owed0, owed1, pending0, pending1):
                fees = _token_value(
                    max(0, owed0 - pending0), max(0, owed1 - pending1),  # type: ignore[operator]
                    row.get("mark_price0"), row.get("mark_price1"),
                    _raw_int(row.get("decimals0")), _raw_int(row.get("decimals1")),
                )
        result["claim_principal_usd"] = claim_principal
        result["uncollected_fees_usd"] = fees
        result["equity_usd"] = (
            principal + claim_principal + fees
            if principal is not None and claim_principal is not None and fees is not None
            else None
        )
        return result

    def _refresh_position_value(self, conn: sqlite3.Connection, key: str) -> None:
        self._refresh_position_values(conn, [key])

    def _refresh_position_values(
        self, conn: sqlite3.Connection, keys: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        values = self._current_values(conn, position_keys=keys)
        conn.executemany(
            "UPDATE lp_accounting_positions SET principal0=?,principal1=?,principal_usd=?,"
            "uncollected_fees_usd=?,equity_usd=?,valuation_block=?,valuation_timestamp=?,"
            "valuation_basis=? WHERE position_key=?",
            (
                (
                    value["principal0"], value["principal1"], value["principal_usd"],
                    value["uncollected_fees_usd"], value["equity_usd"],
                    value["valuation_block"], value["valuation_timestamp"],
                    value["valuation_basis"], key,
                )
                for key, value in values.items()
            ),
        )
        return values

    def _refresh_episode_value(
        self, conn: sqlite3.Connection, episode_id: str,
        current_values: Mapping[str, Mapping[str, Any]] | None = None,
        episode: Mapping[str, Any] | None = None,
    ) -> None:
        if episode is None:
            episode = _one(conn.execute(
                "SELECT e.*,p.active_episode_id,m.decimals0,m.decimals1 "
                "FROM lp_accounting_episodes e LEFT JOIN lp_accounting_positions p "
                "ON p.position_key=e.position_key "
                "LEFT JOIN pools m ON m.id=e.pool_id WHERE e.id=?",
                (episode_id,),
            ))
        if episode is None:
            return
        if episode.get("accounting_basis") == "unqualified_pool_scope":
            conn.execute(
                "UPDATE lp_accounting_episodes SET gas_usd=NULL WHERE id=?",
                (episode_id,),
            )
            return
        current_equity: float | None = 0.0 if episode.get("status") == "complete" else None
        mark0, mark1 = episode.get("close_price0_usd"), episode.get("close_price1_usd")
        if episode.get("active_episode_id") == episode_id:
            value = current_values.get(str(episode["position_key"])) if (
                current_values is not None
            ) else self._current_values(
                conn, position_key=str(episode["position_key"]),
            ).get(str(episode["position_key"]))
            if value:
                current_equity = _finite_float(value.get("equity_usd"))
                mark0 = value.get("_price0_usd")
                mark1 = value.get("_price1_usd")
            elif self._table_exists(conn, "lp_pool_state"):
                mark = _one(conn.execute(
                    "SELECT price0_usd,price1_usd FROM lp_pool_state WHERE pool_id=?",
                    (episode.get("pool_id"),)))
                if mark:
                    mark0, mark1 = mark.get("price0_usd"), mark.get("price1_usd")
        deposit = _finite_float(episode.get("deposit_usd")) if episode.get(
            "pricing_complete") else None
        proceeds = _finite_float(episode.get("proceeds_usd")) if episode.get(
            "pricing_complete") else None
        qualified = bool(
            episode.get("history_complete") and episode.get("identity_complete")
            and not episode.get("transferred_basis") and not episode.get("ambiguous_reentry")
            and episode.get("trace_complete") and episode.get("cashflow_complete")
            and episode.get("pricing_complete")
        )
        if episode.get("closed_at") is not None and episode.get("status") != "complete":
            qualified = False
        if episode.get("status") == "complete" and not episode.get("claims_complete"):
            qualified = False
        lp_value = proceeds + current_equity if proceeds is not None and current_equity is not None else None
        gross = lp_value - deposit if qualified and lp_value is not None and deposit is not None else None
        hold = None
        if qualified and mark0 is not None and mark1 is not None:
            hold = _token_value(
                int(episode.get("deposit0") or 0), int(episode.get("deposit1") or 0),
                mark0, mark1, _raw_int(episode.get("decimals0")),
                _raw_int(episode.get("decimals1")),
            )
        lp_vs_hold = lp_value - hold if lp_value is not None and hold is not None else None
        gas = _finite_float(episode.get("gas_usd"))
        net = gross - gas if gross is not None and gas is not None else None
        return_pct = gross / deposit * 100 if gross is not None and deposit and deposit > 0 else None
        conn.execute(
            "UPDATE lp_accounting_episodes SET current_equity_usd=?,lp_value_usd=?,"
            "hold_value_usd=?,lp_vs_hold_usd=?,gross_pnl_usd=?,net_pnl_usd=?,return_pct=? "
            "WHERE id=?",
            (current_equity, lp_value, hold, lp_vs_hold, gross, net, return_pct, episode_id),
        )

    def _refresh_active_episode_values(
            self, conn: sqlite3.Connection,
            current_values: Mapping[str, Mapping[str, Any]],
    ) -> None:
        for batch in _batches(list(current_values)):
            marks = ",".join("?" for _ in batch)
            episodes = _dict_rows(conn.execute(
                "SELECT e.*,p.active_episode_id,m.decimals0,m.decimals1 "
                "FROM lp_accounting_positions p "
                "JOIN lp_accounting_episodes e ON e.id=p.active_episode_id "
                "LEFT JOIN pools m ON m.id=e.pool_id "
                f"WHERE p.position_key IN ({marks})",
                batch,
            ))
            for episode in episodes:
                self._refresh_episode_value(
                    conn, str(episode["id"]),
                    current_values=current_values, episode=episode,
                )


    def _rebuild_tx_costs(
        self, conn: sqlite3.Connection, tx_hashes: set[str] | None,
    ) -> set[str] | None:
        if tx_hashes is not None:
            changed: set[str] = set()
            for batch in _batches(sorted(tx_hashes)):
                changed.update(self._rebuild_tx_cost_batch(conn, batch))
            return changed

        conn.execute("DELETE FROM lp_accounting_tx_costs")
        after = ""
        while True:
            values = [
                str(row[0])
                for row in conn.execute(
                    "SELECT tx_hash FROM lp_accounting_effects WHERE tx_hash>? "
                    "GROUP BY tx_hash ORDER BY tx_hash LIMIT 500",
                    (after,),
                ).fetchall()
            ]
            if not values:
                return None
            self._rebuild_tx_cost_batch(conn, values)
            after = values[-1]

    def _rebuild_tx_cost_batch(
        self, conn: sqlite3.Connection, values: Sequence[str],
    ) -> set[str]:
        if not values:
            return set()
        marks = ",".join("?" for _ in values)
        cost_columns = (
            "tx_hash,payer,owner,position_key,episode_id,gas_usd,"
            "attribution,block_number"
        )
        prior_costs = {
            str(row[0]): tuple(row)
            for row in conn.execute(
                f"SELECT {cost_columns} FROM lp_accounting_tx_costs "
                f"WHERE tx_hash IN ({marks})",
                values,
            )
        }
        effects_by_tx: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in _dict_rows(conn.execute(
            "SELECT DISTINCT tx_hash,episode_id,position_key,owner,block_number "
            f"FROM lp_accounting_effects WHERE tx_hash IN ({marks})", values,
        )):
            effects_by_tx[str(row["tx_hash"])].append(row)
        transactions = {
            str(row["tx_hash"]): row
            for row in _dict_rows(conn.execute(
                "SELECT tx_hash,block_number,payer,gas_usd FROM transactions "
                f"WHERE tx_hash IN ({marks})", values,
            ))
        }
        unmapped = {
            str(row[0])
            for row in conn.execute(
                "SELECT DISTINCT e.tx_hash FROM events e INDEXED BY events_tx_log_idx "
                "LEFT JOIN lp_accounting_effects a ON a.event_id=e.id "
                f"WHERE e.tx_hash IN ({marks}) "
                "AND e.kind IN ('add','remove','collect','checkpoint','transfer') "
                "AND a.event_id IS NULL",
                values,
            ).fetchall()
        }
        episode_ids = sorted({
            str(effect["episode_id"])
            for effects in effects_by_tx.values()
            for effect in effects
            if effect.get("episode_id")
        })
        episode_owners = {}
        for batch in _batches(episode_ids):
            episode_marks = ",".join("?" for _ in batch)
            episode_owners.update({
                str(row[0]): _address(row[1])
                for row in conn.execute(
                    f"SELECT id,owner FROM lp_accounting_episodes "
                    f"WHERE id IN ({episode_marks})", batch,
                ).fetchall()
            })
        empty = [
            tx_hash
            for tx_hash in values
            if tx_hash not in effects_by_tx and tx_hash in prior_costs
        ]
        if empty:
            empty_marks = ",".join("?" for _ in empty)
            conn.execute(
                f"DELETE FROM lp_accounting_tx_costs WHERE tx_hash IN ({empty_marks})",
                empty,
            )
        rows = []
        for tx_hash in values:
            effects = effects_by_tx.get(tx_hash)
            if not effects:
                continue
            transaction = transactions.get(tx_hash)
            episodes = {row["episode_id"] for row in effects if row.get("episode_id")}
            positions = {row["position_key"] for row in effects if row.get("position_key")}
            owners = {
                owner
                for row in effects
                if (owner := _address(row.get("owner"))) is not None
            }
            payer = _address(transaction.get("payer")) if transaction else None
            owner = payer if payer in owners else None
            gas = _finite_float(transaction.get("gas_usd")) if transaction else None
            position_key = next(iter(positions)) if len(positions) == 1 else None
            episode_id = next(iter(episodes)) if len(episodes) == 1 else None
            episode_owner = episode_owners.get(str(episode_id)) if episode_id else None
            if transaction is None:
                attribution = "missing_transaction"
            elif payer is None:
                attribution = "unknown_payer"
            elif owner is None:
                attribution = "payer_or_identity_mismatch"
            elif gas is None:
                attribution = "unpriced"
            elif tx_hash in unmapped:
                attribution = "shared_or_unmapped_position"
                episode_id = None
                position_key = None
            elif not episodes:
                attribution = "owner_only"
                episode_id = None
            elif len(episodes) != 1 or len(positions) != 1:
                attribution = "shared_position"
                episode_id = None
                position_key = None
            elif episode_owner != owner:
                attribution = "owner_only"
                episode_id = None
            else:
                attribution = "exact"
            rows.append((
                tx_hash, payer, owner, position_key, episode_id, gas, attribution,
                int((transaction or effects[0]).get("block_number") or 0),
            ))
        changed_rows = [
            row for row in rows if prior_costs.get(str(row[0])) != row
        ]
        conn.executemany(
            "INSERT OR REPLACE INTO lp_accounting_tx_costs("
            "tx_hash,payer,owner,position_key,episode_id,gas_usd,attribution,block_number) "
            "VALUES(?,?,?,?,?,?,?,?)",
            changed_rows,
        )
        return set(empty) | {str(row[0]) for row in changed_rows}
    def _refresh_episode_costs(
        self, conn: sqlite3.Connection, tx_hashes: set[str] | None, *,
        episode_ids: Iterable[str] = (),
    ) -> set[str] | None:
        if tx_hashes is None:
            after = ""
            while True:
                batch = [
                    str(row[0])
                    for row in conn.execute(
                        "SELECT id FROM lp_accounting_episodes WHERE id>? "
                        "ORDER BY id LIMIT 500",
                        (after,),
                    ).fetchall()
                ]
                if not batch:
                    return None
                self._refresh_episode_cost_batch(conn, batch)
                after = batch[-1]
        affected_episodes = {str(episode_id) for episode_id in episode_ids}
        for batch in _batches(sorted(tx_hashes)):
            marks = ",".join("?" for _ in batch)
            affected_episodes.update(str(row[0]) for row in conn.execute(
                f"SELECT DISTINCT episode_id FROM lp_accounting_effects "
                f"WHERE tx_hash IN ({marks}) AND episode_id IS NOT NULL", batch,
            ).fetchall())
        for batch in _batches(sorted(affected_episodes)):
            self._refresh_episode_cost_batch(conn, batch)
        return affected_episodes

    def _refresh_episode_cost_batch(
        self, conn: sqlite3.Connection, batch: Sequence[str],
    ) -> None:
        if not batch:
            return
        marks = ",".join("?" for _ in batch)
        gas_by_episode: dict[str, float | None] = {
            str(episode_id): None for episode_id in batch
        }
        # Most historical episodes are intentionally cost-incomplete while
        # receipt enrichment catches up. Reject those on the first missing or
        # inexact transaction instead of grouping every historical effect just
        # to derive NULL. Complete episodes still sum each transaction once.
        for row in conn.execute(
            "SELECT ep.id,CASE WHEN EXISTS("
            "SELECT 1 FROM lp_accounting_effects x "
            "WHERE x.episode_id=ep.id) AND NOT EXISTS("
            "SELECT 1 FROM lp_accounting_effects x "
            "LEFT JOIN lp_accounting_tx_costs c ON c.tx_hash=x.tx_hash "
            "WHERE x.episode_id=ep.id AND (c.attribution IS NOT 'exact' "
            "OR c.episode_id IS NOT ep.id OR c.gas_usd IS NULL)) THEN ("
            "SELECT SUM(c.gas_usd) FROM (SELECT x.tx_hash "
            "FROM lp_accounting_effects x WHERE x.episode_id=ep.id "
            "GROUP BY x.tx_hash) tx JOIN lp_accounting_tx_costs c "
            "ON c.tx_hash=tx.tx_hash) END AS gas_usd "
            "FROM lp_accounting_episodes ep "
            f"WHERE ep.id IN ({marks})",
            batch,
        ).fetchall():
            gas_by_episode[str(row["id"])] = (
                None if row["gas_usd"] is None else float(row["gas_usd"])
            )
        conn.executemany(
            "UPDATE lp_accounting_episodes SET gas_usd=? WHERE id=?",
            (
                (gas_by_episode[str(episode_id)], episode_id)
                for episode_id in batch
            ),
        )
        self._refresh_episode_values(conn, batch)

    def _refresh_episode_values(
        self, conn: sqlite3.Connection, episode_ids: Iterable[str],
    ) -> None:
        selected = sorted({str(episode_id) for episode_id in episode_ids})
        for batch in _batches(selected):
            self._refresh_episode_value_batch(conn, batch)

    def _refresh_episode_value_batch(
        self, conn: sqlite3.Connection, batch: Sequence[str],
    ) -> None:
        if not batch:
            return
        marks = ",".join("?" for _ in batch)
        episodes = {
            str(row["id"]): row
            for row in _dict_rows(conn.execute(
                "SELECT e.*,p.active_episode_id,m.decimals0,m.decimals1 "
                "FROM lp_accounting_episodes e "
                "LEFT JOIN lp_accounting_positions p "
                "ON p.position_key=e.position_key "
                "LEFT JOIN pools m ON m.id=e.pool_id "
                f"WHERE e.id IN ({marks})",
                batch,
            ))
        }
        active_keys = sorted({
            str(row["position_key"])
            for row in episodes.values()
            if row.get("active_episode_id") == row.get("id")
        })
        current_values = self._current_values(
            conn, position_keys=active_keys,
        )
        for episode_id in batch:
            episode = episodes.get(str(episode_id))
            if episode is not None:
                self._refresh_episode_value(
                    conn, str(episode_id), current_values=current_values,
                    episode=episode,
                )


    @staticmethod
    def _owner_cost_values(
            conn: sqlite3.Connection,
            episode_ids: Iterable[str],
            identity: str | None = None) -> dict[str, list[float | None]]:
        selected = sorted({str(episode_id) for episode_id in episode_ids})
        if not selected:
            return {}
        costs: dict[tuple[str, str], float | None] = {}
        for start in range(0, len(selected), 500):
            chunk = selected[start:start + 500]
            marks = ",".join("?" for _ in chunk)
            args: list[Any] = list(chunk)
            owner_clause = ""
            if identity is not None:
                owner_clause = " AND ep.owner=?"
                args.append(identity)
            rows = conn.execute(
                "SELECT DISTINCT ep.owner,e.tx_hash,c.owner AS cost_owner,c.gas_usd "
                "FROM lp_accounting_effects e "
                "JOIN lp_accounting_episodes ep ON ep.id=e.episode_id "
                "LEFT JOIN lp_accounting_tx_costs c ON c.tx_hash=e.tx_hash "
                f"WHERE e.episode_id IN ({marks}){owner_clause}", args,
            )
            for row in rows:
                owner = _address(row[0])
                tx_hash = str(row[1] or "")
                if owner is None or not tx_hash:
                    continue
                exact_owner = _address(row[2]) == owner
                costs[(owner, tx_hash)] = (
                    _finite_float(row[3]) if exact_owner else None
                )
        result: dict[str, list[float | None]] = defaultdict(list)
        for (owner, _), value in costs.items():
            result[owner].append(value)
        return result

    @staticmethod
    def _owner_gas_values(
            conn: sqlite3.Connection, owner_clauses: Sequence[str],
            args: Sequence[Any],
    ) -> dict[str, float | None]:
        predicate = " AND ".join(owner_clauses)
        episode_source = "lp_accounting_episodes ep"
        if any("ep.last_timestamp" in clause for clause in owner_clauses):
            episode_source += (
                " INDEXED BY lp_accounting_episodes_owner_window_cover"
            )
        elif any("ep.pool_id" in clause for clause in owner_clauses):
            episode_source += " INDEXED BY lp_accounting_episodes_pool"
        # Resolve each scoped transaction once. The old correlated query walked
        # the same episode/effect paths once per owner and exceeded the reader
        # deadline when most recent owners had one not-yet-attributed episode.
        # GROUP BY dedupes like DISTINCT but also emits (owner,tx_hash) in key
        # order, so the owner-first tx_costs covering index is walked nearly
        # sequentially instead of one random probe per pair.
        rows = conn.execute(
            "WITH scoped(owner,tx_hash) AS MATERIALIZED ("
            "SELECT ep.owner,fx.tx_hash FROM " + episode_source + " "
            "JOIN lp_accounting_effects fx "
            "INDEXED BY lp_accounting_effects_episode "
            "ON fx.episode_id=ep.id LEFT JOIN pools p ON p.id=ep.pool_id "
            "WHERE " + predicate + " AND ep.gas_usd IS NULL "
            "GROUP BY ep.owner,fx.tx_hash),"
            "owner_costs(owner,tx_hash,gas_usd) AS ("
            "SELECT s.owner,s.tx_hash,c.gas_usd FROM scoped s LEFT JOIN "
            "lp_accounting_tx_costs c "
            "INDEXED BY lp_accounting_tx_costs_owner_gas_cover "
            "ON c.tx_hash=s.tx_hash AND c.owner=s.owner) "
            "SELECT owner,CASE WHEN COUNT(gas_usd)<>COUNT(tx_hash) "
            "THEN NULL ELSE SUM(gas_usd) END AS gas_usd "
            "FROM owner_costs GROUP BY owner",
            args,
        )
        return {str(row["owner"]): row["gas_usd"] for row in rows}

    def _status_coverage(self) -> dict[str, Any]:
        try:
            status = dict(self.store.status())
        except Exception:
            status = {}
        accounting: dict[str, str] = {}
        if self.deferred:
            try:
                accounting = {
                    str(row[0]): str(row[1])
                    for row in self.store.read().execute(
                        "SELECT key,value FROM lp_accounting_meta "
                        "WHERE key IN ('applied_revision','applied_epoch','dirty',"
                        "'bootstrap_phase')"
                    ).fetchall()
                }
            except sqlite3.OperationalError:
                accounting = {}
        pending = int(status.get("pending_accounting", 0) or 0)
        complete = (
            not self.deferred
            or (
                pending == 0
                and accounting.get("dirty", "1") == "0"
                and accounting.get("bootstrap_phase", "complete") == "complete"
            )
        )
        coverage = status.get("coverage")
        starts = [
            lane["from_block"] for lane in coverage.values()
            if isinstance(lane, Mapping) and lane.get("from_block") is not None
        ] if isinstance(coverage, Mapping) else []
        history_from_block = min(starts) if starts else None
        return {
            "history_from": status.get("history_from"),
            "history_from_block": history_from_block,
            "history_to": status.get("history_to") if complete else None,
            "history_target": status.get("history_target"),
            "backfill": status.get("backfill"),
            "state": status.get("state"),
            "indexed_head": status.get("indexed_head"),
            "revision": status.get("revision"),
            "epoch": status.get("epoch"),
            "accounting_pending": pending,
            "accounting_complete": complete,
            "accounting_applied_revision": (
                int(accounting["applied_revision"])
                if accounting.get("applied_revision", "").isdigit() else None
            ),
            "accounting_applied_epoch": (
                int(accounting["applied_epoch"])
                if accounting.get("applied_epoch", "").isdigit() else None
            ),
        }

    @staticmethod
    def _row_coverage(row: Mapping[str, Any]) -> dict[str, Any]:
        reasons = _json_list(row.get("qualifiers"))
        gas_state = "complete" if row.get("gas_usd") is not None else "unknown_or_shared"
        if gas_state != "complete" and "gas_unattributed" not in reasons:
            reasons.append("gas_unattributed")
        fees_observed = bool(
            row.get("fees_complete") and row.get("pricing_complete")
            and row.get("fees_usd") is not None
        )
        if not row.get("fees_complete") and "fee_allocation_unknown" not in reasons:
            reasons.append("fee_allocation_unknown")
        return {
            "history": "full" if row.get("history_complete") else "partial",
            "identity": "verified" if row.get("identity_complete") else "unknown",
            "cashflows": "exact" if row.get("cashflow_complete") else "partial",
            "pricing": "complete" if row.get("pricing_complete") else "partial",
            "fees": "exact" if row.get("fees_complete") else "unknown",
            "fee_value": (
                "complete" if fees_observed and row.get("history_complete")
                else "observed_partial_history" if fees_observed else "unknown"
            ),
            "fee_value_unit": "USDG_quote",
            "trace": "traced" if row.get("trace_complete") else "missing",
            "claims": "settled" if row.get("claims_complete") else (
                "awaiting" if row.get("status") == "awaiting_claim" else "unknown"),
            "gas": gas_state,
            "qualified": row.get("gross_pnl_usd") is not None,
            "cost_qualified": row.get("net_pnl_usd") is not None,
            "reasons": reasons,
        }

    def _episode_view(self, row: Mapping[str, Any], pair: str | None = None) -> dict[str, Any]:
        duration = None
        if row.get("closed_at") is not None:
            duration = max(0, int(row["closed_at"]) - int(row["opened_at"]))
        return {
            "id": row["id"], "position_key": row["position_key"],
            "token_id": row.get("token_id"), "owner": row.get("owner"),
            "custody": row.get("custody"), "identity_basis": row.get("identity_basis"),
            "pool_id": row.get("pool_id"), "pair": pair, "protocol": row.get("protocol"),
            "tick_lower": row.get("tick_lower"), "tick_upper": row.get("tick_upper"),
            "opened_at": row.get("opened_at"), "closed_at": row.get("closed_at"),
            "deposit_usd": row.get("deposit_usd") if row.get("pricing_complete") and row.get(
                "history_complete") else None,
            "withdrawal_usd": row.get("withdrawal_usd") if row.get("pricing_complete") and row.get(
                "history_complete") else None,
            "fees_usd": row.get("fees_usd") if row.get("fees_complete") and row.get(
                "pricing_complete") and row.get("history_complete") else None,
            "observed_collected_fees_usd": (
                row.get("fees_usd")
                if row.get("fees_complete") and row.get("pricing_complete")
                else None
            ),
            "current_equity_usd": row.get("current_equity_usd"),
            "lp_value_usd": row.get("lp_value_usd"),
            "hold_value_usd": row.get("hold_value_usd"),
            "lp_vs_hold_usd": row.get("lp_vs_hold_usd"),
            "gross_pnl_usd": row.get("gross_pnl_usd"), "gas_usd": row.get("gas_usd"),
            "net_pnl_usd": row.get("net_pnl_usd"), "return_pct": row.get("return_pct"),
            "duration_s": duration, "status": row.get("status"),
            "accounting_basis": row.get("accounting_basis"),
            "coverage": self._row_coverage(row),
        }

    @staticmethod
    def _episode_scope_filters(
            params: Mapping[str, Any], *, closed_only: bool = False,
            identity: str | None = None, include_query: bool = False,
    ) -> tuple[list[str], list[Any], bool]:
        clauses: list[str] = []
        args: list[Any] = []
        if closed_only:
            clauses.append("e.closed_at IS NOT NULL")
        protocol = str(params.get("protocol") or "").lower()
        if protocol in ("v2", "v3", "v4"):
            clauses.append("e.protocol=?")
            args.append(protocol)
        pool_id = str(
            params.get("pool") or params.get("pool_id") or ""
        ).lower()
        if pool_id:
            clauses.append("e.pool_id=?")
            args.append(pool_id)
        if identity:
            clauses.append("(e.owner=? OR e.custody=?)")
            args.extend((identity, identity))
        cutoff = _cutoff(params)
        if cutoff is not None:
            clauses.append("e.last_timestamp>=?")
            args.append(int(time.time()) - cutoff)
        query = str(params.get("q") or "").strip().lower()
        query_pool = bool(include_query and query)
        if query_pool:
            clauses.append(
                "rhpools_episode_query("
                "?,e.owner,e.custody,p.symbol0,p.symbol1,"
                "p.token0,p.token1,e.pool_id)"
            )
            args.append(query)
        return clauses, args, query_pool

    @staticmethod
    def _episode_query(
            query: object, owner: object, custody: object,
            symbol0: object, symbol1: object,
            token0: object, token1: object, pool_id: object,
    ) -> int:
        pair = _pair({
            "symbol0": symbol0, "symbol1": symbol1,
            "token0": token0, "token1": token1,
        })
        searchable = " ".join((
            str(owner or ""), str(custody or ""), pair.lower(),
            str(pool_id or ""),
        ))
        return int(str(query) in searchable)

    def _episode_rows(self, conn: sqlite3.Connection,
                      params: Mapping[str, Any] | None = None,
                      *, closed_only: bool = False,
                      identity: str | None = None) -> list[dict[str, Any]]:
        params = params or {}
        clauses, args, _ = self._episode_scope_filters(
            params, closed_only=closed_only, identity=identity,
        )
        sql = (
            "SELECT e.*,s.active_episode_id,p.symbol0,p.symbol1,p.token0,p.token1 "
            "FROM lp_accounting_episodes e LEFT JOIN lp_accounting_positions s "
            "ON s.position_key=e.position_key LEFT JOIN pools p ON p.id=e.pool_id" +
            (" WHERE " + " AND ".join(clauses) if clauses else "") +
            " ORDER BY COALESCE(e.closed_at,e.last_timestamp) DESC,e.opened_block DESC,"
            "e.opened_tx_index DESC,e.opened_log_index DESC"
        )
        rows = _dict_rows(conn.execute(sql, args))
        active_keys = [
            str(row["position_key"]) for row in rows
            if row.get("closed_at") is None
            and row.get("active_episode_id") == row.get("id")
        ]
        current: dict[str, dict[str, Any]] = {}
        for batch in _batches(active_keys):
            current.update(self._current_values(conn, position_keys=batch))
        for row in rows:
            if row.get("closed_at") is None and row.get("active_episode_id") == row.get("id"):
                value = current.get(str(row["position_key"]))
                if value:
                    row["current_equity_usd"] = value.get("equity_usd")
                    proceeds = _finite_float(row.get("proceeds_usd"))
                    deposit = _finite_float(row.get("deposit_usd"))
                    qualified = not self._episode_qualifiers(row) and value.get("equity_usd") is not None
                    row["lp_value_usd"] = proceeds + value["equity_usd"] if proceeds is not None and value.get(
                        "equity_usd") is not None else None
                    row["gross_pnl_usd"] = row["lp_value_usd"] - deposit if qualified and deposit is not None and row.get(
                        "lp_value_usd") is not None else None
                    row["net_pnl_usd"] = row["gross_pnl_usd"] - row["gas_usd"] if row.get(
                        "gross_pnl_usd") is not None and row.get("gas_usd") is not None else None
                    hold = _token_value(
                        int(row.get("deposit0") or 0), int(row.get("deposit1") or 0),
                        value.get("_price0_usd"), value.get("_price1_usd"),
                        _raw_int(value.get("_decimals0")), _raw_int(value.get("_decimals1")),
                    ) if qualified else None
                    row["hold_value_usd"] = hold
                    row["lp_vs_hold_usd"] = (
                        row["lp_value_usd"] - hold
                        if row.get("lp_value_usd") is not None and hold is not None else None
                    )
        return rows

    @staticmethod
    def _copy_owner_row(row: Mapping[str, Any]) -> dict[str, Any]:
        copied = dict(row)
        if isinstance(row.get("coverage"), Mapping):
            copied["coverage"] = dict(row["coverage"])
        if isinstance(row.get("activity"), Mapping):
            copied["activity"] = dict(row["activity"])
        if isinstance(row.get("financial_through_order"), Mapping):
            copied["financial_through_order"] = dict(
                row["financial_through_order"]
            )
        return copied

    @staticmethod
    def _owner_sort(rows: list[dict[str, Any]], sort_key: str) -> None:
        field = {
            "fees": "fees_usd", "gross": "gross_pnl_usd", "gas": "gas_usd",
            "win": "win_rate", "volume": "volume_usd", "activity": "_activity_at",
        }.get(sort_key, "net_pnl_usd")
        rows.sort(
            key=lambda row: (
                row.get(field) is not None,
                row.get(field) if row.get(field) is not None else -math.inf,
                row.get("owner") or row.get("custody") or "",
            ),
            reverse=True,
        )

    def owner_count(self, window: str) -> int:
        """Count beneficial-owner and custody groups without enrichment."""
        cutoff_seconds = _cutoff({"window": str(window or "all").lower()})
        where = ""
        source = " FROM lp_accounting_episodes"
        args: tuple[Any, ...] = ()
        if cutoff_seconds is not None:
            # Covering: the plain last_timestamp index dereferenced every
            # episode row, which exceeded the reader deadline for 7d and 30d.
            source += " INDEXED BY lp_accounting_episodes_owner_window_cover"
            where = " WHERE last_timestamp>=?"
            args = (int(time.time()) - cutoff_seconds,)
        with self.store.reader_snapshot() as conn:
            row = conn.execute(
                "SELECT COUNT(DISTINCT owner)+COUNT(DISTINCT custody)"
                + source + where,
                args,
            ).fetchone()
        return int(row[0] or 0)

    @staticmethod
    def _finish_owner_rows(
        beneficial: list[dict[str, Any]], custody_rows: list[dict[str, Any]],
        gas_by_owner: Mapping[str, float | None],
        financial_state: tuple[Any, ...], window: str,
        cutoff_seconds: int | None,
    ) -> tuple[list[dict[str, Any]], int | None]:
        """Shape aggregate rows the way the owners endpoint publishes them."""
        valid_until: int | None = None
        rows = beneficial
        (
            through_order, through_as_of, pending_owners,
            pending_custodies, mapping_complete,
        ) = financial_state
        for group in (beneficial, custody_rows):
            for row in group:
                owner = _address(row.get("owner"))
                custody = _address(row.get("custody"))
                pending = (
                    not mapping_complete
                    or owner is not None and owner in pending_owners
                    or custody is not None and custody in pending_custodies
                )
                row["financial_pending"] = pending
                row["financial_through_order"] = (
                    None if pending or through_order is None
                    else dict(through_order)
                )
                row["financial_through_as_of"] = (
                    None if pending else through_as_of
                )
        for row in rows:
            timestamp = row.pop("_retention_timestamp", None)
            if cutoff_seconds is not None and timestamp is not None:
                expires = int(timestamp) + cutoff_seconds + 1
                valid_until = expires if valid_until is None else min(valid_until, expires)
            qualified = row.get("gross_pnl_usd") is not None
            owner = str(row["owner"])
            observed_gas = _finite_float(
                row.pop("_observed_gas_usd", None)
            )
            missing_gas_episodes = int(
                row.pop("_missing_gas_episodes", 0) or 0
            )
            unresolved_gas = gas_by_owner.get(owner, ...)
            if missing_gas_episodes and unresolved_gas is None:
                row["gas_usd"] = None
            elif unresolved_gas is ...:
                row["gas_usd"] = observed_gas
            else:
                row["gas_usd"] = (
                    (observed_gas or 0.0) + float(unresolved_gas)
                )
            row["net_pnl_usd"] = (
                row["gross_pnl_usd"] - row["gas_usd"]
                if row.get("gross_pnl_usd") is not None
                and row.get("gas_usd") is not None else None
            )
            episodes = int(row.pop("episodes") or 0)
            observed_fee_episodes = int(row.pop("observed_fee_episodes") or 0)
            complete_fee_episodes = int(row.pop("complete_fee_episodes") or 0)
            row["coverage"] = {
                "qualified": qualified,
                "cost_qualified": row.get("net_pnl_usd") is not None,
                "complete_episodes": int(row.pop("complete_episodes") or 0),
                "episodes": episodes,
                "window": window,
                "episode_selection": (
                    "last_activity_within_window"
                    if cutoff_seconds is not None else "all_indexed_episodes"
                ),
                "financial_scope": "lifetime_of_selected_episodes",
                "observed_collected_fees": {
                    "unit": "USDG_quote",
                    "episodes": observed_fee_episodes,
                    "history_complete_episodes": complete_fee_episodes,
                    "total_episodes": episodes,
                    "complete": (
                        episodes > 0 and complete_fee_episodes == episodes
                    ),
                },
                "reasons": (
                    [] if qualified else ["incomplete_or_unpriced_episodes"]
                ),
            }
        for row in custody_rows:
            timestamp = row.pop("_retention_timestamp", None)
            if cutoff_seconds is not None and timestamp is not None:
                expires = int(timestamp) + cutoff_seconds + 1
                valid_until = expires if valid_until is None else min(valid_until, expires)
            episodes = int(row.pop("episodes") or 0)
            row["gross_pnl_usd"] = None
            row["net_pnl_usd"] = None
            row["gas_usd"] = None
            row["fees_usd"] = None
            row["observed_collected_fees_usd"] = None
            row["win_rate"] = None
            row["coverage"] = {
                "qualified": False, "cost_qualified": False,
                "complete_episodes": 0,
                "episodes": episodes,
                "window": window,
                "episode_selection": (
                    "last_activity_within_window"
                    if cutoff_seconds is not None else "all_indexed_episodes"
                ),
                "financial_scope": "not_attributed_to_custody",
                "observed_collected_fees": {
                    "unit": "USDG_quote", "episodes": 0,
                    "history_complete_episodes": 0,
                    "total_episodes": episodes, "complete": False,
                },
                "reasons": [row["identity_basis"], "not_beneficial_owner"],
            }
            row.pop("observed_fee_episodes", None)
            row.pop("complete_fee_episodes", None)
            row.pop("complete_episodes", None)
            rows.append(row)
        return rows, valid_until

    def owner_candidates(
            self, params: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return cached owner aggregates before sorting and pagination.

        Financial rows only come from the durable accounting projection.  The
        service overlays provisional activity after this call; it never folds
        current-stream deltas across the gap into these totals.
        Candidate dictionaries are shared read-only; the returned list is owned
        by the caller. Copy only rows being decorated or overlaid.
        """
        params = params or {}
        window = str(params.get("window") or "all").lower()
        cutoff_seconds = _cutoff({"window": window})
        protocol = str(params.get("protocol") or "").lower()
        if protocol and protocol not in {"v2", "v3", "v4"}:
            raise ValueError("protocol must be v2, v3 or v4")
        identity_scope = str(params.get("identity_scope") or "all").lower()
        if identity_scope not in {"all", "wallets", "custody"}:
            raise ValueError("identity_scope must be all, wallets or custody")
        pool_id = str(params.get("pool") or params.get("pool_id") or "").lower()
        query = str(params.get("q") or "").strip().lower()[:128]
        now = int(time.time())
        valid_until: int | None = None
        with self._cache_lock:
            generation = self._owners_generation
            cache_key = (
                generation, window, protocol, pool_id, query, identity_scope,
            )
            cached = self._owners_cache.get(cache_key)
            if cached is not None and (
                now < cached[0] or cached[1] is not None and now >= cached[1]
            ):
                cached = None
            if cached is not None:
                self._owners_cache.move_to_end(cache_key)
                valid_until = cached[1]
                rows = list(cached[2])
                coverage = dict(cached[3])
            else:
                rows = []
        if cached is None:
            clauses: list[str] = []
            args: list[Any] = []
            if cutoff_seconds is not None:
                clauses.append("e.last_timestamp>=?")
                args.append(now - cutoff_seconds)
            if protocol:
                clauses.append("e.protocol=?")
                args.append(protocol)
            if pool_id:
                clauses.append("e.pool_id=?")
                args.append(pool_id)
            if query:
                escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                term = f"%{escaped}%"
                clauses.append(
                    "(LOWER(COALESCE(e.owner,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(e.custody,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(e.pool_id,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(e.protocol,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.symbol0,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.token0,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.token1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.symbol0,'')||'/'||"
                    "COALESCE(p.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(p.symbol0,'')||' / '||"
                    "COALESCE(p.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(e.position_key,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(e.token_id,'')) LIKE ? ESCAPE '\\' OR "
                    "EXISTS (SELECT 1 FROM lp_accounting_effects fxq "
                    "WHERE fxq.episode_id=e.id AND "
                    "LOWER(fxq.tx_hash) LIKE ? ESCAPE '\\'))"
                )
                args.extend([term] * 13)
            aggregate = (
                "COUNT(DISTINCT e.position_key) AS positions,"
                "COUNT(DISTINCT CASE WHEN e.closed_at IS NULL AND NOT "
                + _STALE_POSITION_SQL.format(key="e.position_key")
                + " THEN e.position_key END) AS open_positions,"
                "SUM(e.status='complete') AS closed_episodes,"
                "CASE WHEN COUNT(e.gross_pnl_usd)=COUNT(*) "
                "THEN SUM(e.gross_pnl_usd) END AS gross_pnl_usd,"
                "SUM(e.gas_usd) AS _observed_gas_usd,"
                "SUM(e.gas_usd IS NULL) AS _missing_gas_episodes,"
                "CASE WHEN MIN(e.history_complete AND e.fees_complete "
                "AND e.pricing_complete)=1 AND COUNT(e.fees_usd)=COUNT(*) "
                "THEN SUM(e.fees_usd) END AS fees_usd,"
                "SUM(CASE WHEN e.fees_complete AND e.pricing_complete "
                "AND e.fees_usd IS NOT NULL THEN e.fees_usd END) "
                "AS observed_collected_fees_usd,"
                "SUM(e.fees_complete AND e.pricing_complete "
                "AND e.fees_usd IS NOT NULL) AS observed_fee_episodes,"
                "SUM(e.history_complete AND e.fees_complete "
                "AND e.pricing_complete AND e.fees_usd IS NOT NULL) "
                "AS complete_fee_episodes,"
                "CASE WHEN MIN(e.history_complete AND e.pricing_complete)=1 "
                "AND COUNT(e.deposit_usd)=COUNT(*) AND COUNT(e.proceeds_usd)=COUNT(*) "
                "THEN SUM(e.deposit_usd+e.proceeds_usd) END AS volume_usd,"
                "CASE WHEN SUM(e.status='complete')>0 AND "
                "SUM(e.status='complete' AND e.gross_pnl_usd IS NULL)=0 THEN "
                "100.0*SUM(e.status='complete' AND e.gross_pnl_usd>0)"
                "/SUM(e.status='complete') END AS win_rate,"
                "SUM(e.gross_pnl_usd IS NOT NULL) AS complete_episodes,"
                "COUNT(*) AS episodes,MAX(e.last_timestamp) AS _activity_at"
                + (
                    ",MIN(e.last_timestamp) AS _retention_timestamp"
                    if cutoff_seconds is not None else ""
                )
            )
            custody_aggregate = (
                "COUNT(DISTINCT e.position_key) AS positions,"
                "COUNT(DISTINCT CASE WHEN e.closed_at IS NULL AND NOT "
                + _STALE_POSITION_SQL.format(key="e.position_key")
                + " THEN e.position_key END) AS open_positions,"
                "SUM(e.status='complete') AS closed_episodes,"
                "CASE WHEN MIN(e.history_complete AND e.pricing_complete)=1 "
                "AND COUNT(e.deposit_usd)=COUNT(*) "
                "AND COUNT(e.proceeds_usd)=COUNT(*) "
                "THEN SUM(e.deposit_usd+e.proceeds_usd) END AS volume_usd,"
                "COUNT(*) AS episodes,MAX(e.last_timestamp) AS _activity_at"
                + (
                    ",MIN(e.last_timestamp) AS _retention_timestamp"
                    if cutoff_seconds is not None else ""
                )
            )
            source = " FROM lp_accounting_episodes e "
            if cutoff_seconds is not None and not pool_id:
                source += (
                    "INDEXED BY lp_accounting_episodes_owner_window_cover "
                )
            if query:
                source += "LEFT JOIN pools p ON p.id=e.pool_id"
            with self.store.reader_snapshot() as conn:
                # Pin totals, gas attribution and coverage to one WAL snapshot.
                # Continuous appends must not restart this expensive materialization.
                coverage = self._status_coverage()
                coverage.update({
                    "window": window,
                    "episode_selection": (
                        "last_activity_within_window"
                        if cutoff_seconds is not None else "all_indexed_episodes"
                    ),
                    "financial_scope": "lifetime_of_selected_episodes",
                    "fee_value_unit": "USDG_quote",
                })
                beneficial_clauses = [*clauses, "e.owner IS NOT NULL"]
                beneficial_where = (
                    " WHERE " + " AND ".join(beneficial_clauses)
                )
                beneficial = (
                    _dict_rows(conn.execute(
                        "SELECT e.owner,NULL AS custody,"
                        "'verified_owner' AS identity_basis,"
                        + aggregate + source + beneficial_where
                        + " GROUP BY e.owner",
                        args,
                    ))
                    if identity_scope != "custody" else []
                )
                custody_rows: list[dict[str, Any]] = []
                if identity_scope != "wallets":
                    custody_clauses = [*clauses, "e.custody IS NOT NULL"]
                    custody_where = " WHERE " + " AND ".join(custody_clauses)
                    custody_rows = _dict_rows(conn.execute(
                        "SELECT NULL AS owner,e.custody,"
                        "CASE WHEN SUM(e.owner IS NOT NULL)>0 "
                        "THEN 'custody_aggregate' ELSE 'custody_only' END "
                        "AS identity_basis,"
                        + custody_aggregate + source + custody_where
                        + " GROUP BY e.custody",
                        args,
                    ))
                gas_clauses = [
                    clause.replace("e.", "ep.") for clause in clauses
                ]
                gas_clauses.append("ep.owner IS NOT NULL")
                gas_by_owner = self._owner_gas_values(
                    conn, gas_clauses, args,
                )
                financial_state = self._scoped_owner_financial_state(
                    conn, params,
                    now - cutoff_seconds
                    if cutoff_seconds is not None else None,
                    (),
                )
            rows, valid_until = self._finish_owner_rows(
                beneficial, custody_rows, gas_by_owner, financial_state,
                window, cutoff_seconds,
            )
            if query:
                identity_matches = [
                    row for row in rows
                    if query in str(
                        row.get("owner") or row.get("custody") or ""
                    ).lower()
                ]
                if identity_matches:
                    rows = identity_matches
            frozen = tuple(rows)
            with self._cache_lock:
                if generation == self._owners_generation:
                    self._owners_cache[cache_key] = (now, valid_until, frozen, dict(coverage))
                    self._owners_cache.move_to_end(cache_key)
                    while len(self._owners_cache) > 24:
                        self._owners_cache.popitem(last=False)
        return {
            "rows": rows, "total": len(rows), "coverage": coverage,
            "accounting_as_of": coverage.get("history_to"),
            "accounting_revision": generation,
            "valid_until": valid_until,
        }

    @staticmethod
    def _activity_tier_sql(column: str) -> str:
        return (
            f"CASE WHEN {column}>=? THEN 0 WHEN {column}>=? THEN 1 "
            f"WHEN {column}>=? THEN 2 WHEN {column}>=? THEN 3 ELSE 4 END"
        )

    @staticmethod
    def _merge_activity(
        fields: Sequence[str], total: list[Any], values: Sequence[Any],
    ) -> None:
        if not any(total):
            total[:] = values
            return
        for index, name in enumerate(fields):
            if name == "activity_at":
                total[index] = max(total[index], values[index])
            elif name == "retention_at":
                total[index] = min(total[index], values[index])
            elif name in _ACTIVITY_NULLABLE_SUMS:
                total[index] = _sql_sum(total[index], values[index])
            else:
                total[index] += values[index]

    def _owner_activity_snapshot(
        self, now: int, *, replica: RollupReplica | None = None,
    ) -> dict[str, Any]:
        """Roll every episode up by identity, protocol and recency tier.

        Five covering-index scans on one read snapshot replace the per-request
        window scans. The tiers nest like the windows, so a window is the sum
        of the tiers at or above its cutoff as of ``now``.
        """
        cuts = tuple(now - _cutoff({"window": window}) for window in _OWNER_ACTIVITY_WINDOWS[:4])
        tier = self._activity_tier_sql("last_timestamp")
        partials: dict[tuple[str, str, str, int], list[Any]] = {}
        source = (
            " FROM lp_accounting_episodes "
            "INDEXED BY lp_accounting_episodes_owner_window_cover "
        )
        reader = self.store if replica is None else replica
        with reader.reader_snapshot(_OWNER_ACTIVITY_SNAPSHOT_SECONDS) as conn:
            epoch = self._store_metadata_int(conn, "epoch") if replica is None else replica.epoch
            # The replica carries only episodes, effects and costs; superseded
            # positions are read from the ledger's pending queue instead.
            if replica is None:
                stale_keys = self._stale_position_keys(conn)
            else:
                with self.store.reader_snapshot(_OWNER_ACTIVITY_SNAPSHOT_SECONDS) as ledger:
                    stale_keys = self._stale_position_keys(ledger)
            stale_json = json.dumps(stale_keys, separators=(",", ":"))
            for kind, fields, components in (
                ("owner", _OWNER_ACTIVITY_FIELDS, (
                    "COUNT(*),SUM(status='complete'),"
                    "SUM(gross_pnl_usd IS NULL),SUM(gross_pnl_usd),"
                    "SUM(gas_usd),SUM(gas_usd IS NULL),"
                    "SUM(NOT(history_complete AND fees_complete AND pricing_complete)),"
                    "SUM(fees_usd IS NULL),SUM(fees_usd),"
                    "SUM(CASE WHEN fees_complete AND pricing_complete "
                    "AND fees_usd IS NOT NULL THEN fees_usd END),"
                    "SUM(fees_complete AND pricing_complete AND fees_usd IS NOT NULL),"
                    "SUM(history_complete AND fees_complete AND pricing_complete "
                    "AND fees_usd IS NOT NULL),"
                    "SUM(NOT(history_complete AND pricing_complete)),"
                    "SUM(deposit_usd IS NULL),SUM(proceeds_usd IS NULL),"
                    "SUM(deposit_usd+proceeds_usd),"
                    "SUM(status='complete' AND gross_pnl_usd IS NULL),"
                    "COALESCE(SUM(status='complete' AND gross_pnl_usd>0),0),"
                    "SUM(gross_pnl_usd IS NOT NULL),"
                    "MAX(last_timestamp),MIN(last_timestamp)"
                )),
                ("custody", _CUSTODY_ACTIVITY_FIELDS, (
                    "COUNT(*),SUM(status='complete'),"
                    "SUM(NOT(history_complete AND pricing_complete)),"
                    "SUM(deposit_usd IS NULL),SUM(proceeds_usd IS NULL),"
                    "SUM(deposit_usd+proceeds_usd),"
                    "MAX(last_timestamp),MIN(last_timestamp),"
                    "SUM(owner IS NOT NULL)"
                )),
            ):
                blank = [0] * len(fields)
                for name in _ACTIVITY_NULLABLE_SUMS:
                    if name in fields:
                        blank[fields.index(name)] = None
                # Rows keyed '' sum every protocol. They are stored rather
                # than derived because a position's episodes can span
                # protocols, so its all-protocol position count is not the
                # sum of its per-protocol counts.
                for row in conn.execute(
                    f"SELECT {kind},COALESCE(protocol,'?'),{tier},{components}"
                    + source + f"WHERE {kind} IS NOT NULL GROUP BY 1,2,3",
                    cuts,
                ):
                    values = list(row[3:]) + [0, 0]
                    partials[(kind, str(row[0]), str(row[1]), int(row[2]))] = values
                    every = partials.setdefault(
                        (kind, str(row[0]), "", int(row[2])), list(blank),
                    )
                    self._merge_activity(fields, every, values)
                positions_at = fields.index("positions")
                open_at = fields.index("open_positions")
                for row in conn.execute(
                    "WITH stale(position_key) AS MATERIALIZED ("
                    "SELECT value FROM json_each(?)),"
                    "p(identity,protocol,position_key,max_ts,open_ts) "
                    "AS MATERIALIZED ("
                    f"SELECT {kind},COALESCE(protocol,'?'),position_key,"
                    "MAX(last_timestamp),"
                    "MAX(CASE WHEN closed_at IS NULL AND position_key NOT IN "
                    "(SELECT position_key FROM stale) THEN last_timestamp END)"
                    + source + f"WHERE {kind} IS NOT NULL "
                    "GROUP BY 1,2,position_key),"
                    "q(identity,max_ts,open_ts) AS MATERIALIZED ("
                    "SELECT identity,MAX(max_ts),MAX(open_ts) FROM p "
                    "GROUP BY identity,position_key) "
                    "SELECT identity,protocol,"
                    + self._activity_tier_sql("max_ts")
                    + ",COUNT(*),0 FROM p GROUP BY 1,2,3 "
                    "UNION ALL SELECT identity,protocol,"
                    + self._activity_tier_sql("open_ts")
                    + ",0,COUNT(*) FROM p WHERE open_ts IS NOT NULL GROUP BY 1,2,3 "
                    "UNION ALL SELECT identity,'',"
                    + self._activity_tier_sql("max_ts")
                    + ",COUNT(*),0 FROM q GROUP BY 1,2,3 "
                    "UNION ALL SELECT identity,'',"
                    + self._activity_tier_sql("open_ts")
                    + ",0,COUNT(*) FROM q WHERE open_ts IS NOT NULL GROUP BY 1,2,3",
                    (stale_json, *cuts * 4),
                ):
                    key = (kind, str(row[0]), str(row[1]), int(row[2]))
                    values = partials.setdefault(key, list(blank))
                    values[positions_at] += int(row[3])
                    values[open_at] += int(row[4])
            gas_tiers = ",".join(
                f"CASE WHEN ts_{protocol or 'all'} IS NULL THEN 5 ELSE "
                + self._activity_tier_sql(f"ts_{protocol or 'all'}") + " END"
                for protocol in _OWNER_ACTIVITY_PROTOCOLS
            )
            for row in conn.execute(
                "WITH pairs(owner,tx_hash,ts_all,ts_v2,ts_v3,ts_v4) AS MATERIALIZED ("
                "SELECT ep.owner,fx.tx_hash,MAX(ep.last_timestamp),"
                "MAX(CASE WHEN ep.protocol='v2' THEN ep.last_timestamp END),"
                "MAX(CASE WHEN ep.protocol='v3' THEN ep.last_timestamp END),"
                "MAX(CASE WHEN ep.protocol='v4' THEN ep.last_timestamp END) "
                "FROM lp_accounting_episodes ep "
                "INDEXED BY lp_accounting_episodes_owner_window_cover "
                "JOIN lp_accounting_effects fx "
                "INDEXED BY lp_accounting_effects_episode ON fx.episode_id=ep.id "
                "WHERE ep.owner IS NOT NULL AND ep.gas_usd IS NULL "
                "GROUP BY ep.owner,fx.tx_hash),"
                "costed AS (SELECT p.owner,p.ts_all,p.ts_v2,p.ts_v3,p.ts_v4,"
                "c.gas_usd FROM pairs p LEFT JOIN lp_accounting_tx_costs c "
                "INDEXED BY lp_accounting_tx_costs_owner_gas_cover "
                "ON c.owner=p.owner AND c.tx_hash=p.tx_hash) "
                f"SELECT owner,{gas_tiers},COUNT(*),COUNT(gas_usd),SUM(gas_usd) "
                "FROM costed GROUP BY 1,2,3,4,5",
                cuts * len(_OWNER_ACTIVITY_PROTOCOLS),
            ):
                owner = str(row[0])
                for index, protocol in enumerate(_OWNER_ACTIVITY_PROTOCOLS):
                    scope_tier = int(row[1 + index])
                    if scope_tier > 4:
                        continue
                    values = partials.setdefault(
                        ("gas", owner, protocol, scope_tier), [0, 0, None],
                    )
                    values[0] += int(row[5])
                    values[1] += int(row[6])
                    values[2] = _sql_sum(values[2], row[7])
            if replica is None:
                through_order, through_as_of, _owners, _custodies, complete = (
                    self._scoped_owner_financial_state(conn, {}, None, ())
                )
            else:
                through_order, through_as_of, complete = replica.financial
        return {
            "built_at": int(now), "epoch": epoch,
            "financial": [through_order, through_as_of, complete],
            "rows": [(*key, values) for key, values in partials.items()],
            "journal_through": None if replica is None else replica.through,
        }

    def _load_rollup(self, conn: sqlite3.Connection) -> None:
        meta = _json(self._accounting_meta(conn, "owner_activity", "{}"))
        partials: dict[tuple[str, str, str, int], list[Any]] = {}
        if meta:
            for row in conn.execute(
                "SELECT kind,identity,protocol,tier,values_json "
                "FROM lp_accounting_owner_activity",
            ):
                partials[(str(row[0]), str(row[1]), str(row[2]), int(row[3]))] = (
                    json.loads(row[4])
                )
        with self._cache_lock:
            self._rollup_partials = partials
            self._rollup_meta = meta
            self._rollup_views.clear()

    def _publish_owner_activity(self, snapshot: Mapping[str, Any]) -> bool:
        """Replace the rollup atomically; changed rows only, same epoch only."""
        rows = {
            (str(kind), str(identity), str(protocol), int(tier)): list(values)
            for kind, identity, protocol, tier, values in snapshot["rows"]
        }
        with self.store.transaction() as conn:
            if self._store_metadata_int(conn, "epoch") != int(snapshot["epoch"]):
                return False
            source_generation = self.owners_revision
            if self._rollup_partials is None:
                self._load_rollup(conn)
            previous = self._rollup_partials or {}
            conn.executemany(
                "DELETE FROM lp_accounting_owner_activity "
                "WHERE kind=? AND identity=? AND protocol=? AND tier=?",
                sorted(previous.keys() - rows.keys()),
            )
            conn.executemany(
                "INSERT OR REPLACE INTO lp_accounting_owner_activity("
                "kind,identity,protocol,tier,values_json) VALUES(?,?,?,?,?)",
                (
                    (*key, json.dumps(values, separators=(",", ":")))
                    for key, values in sorted(rows.items())
                    if previous.get(key) != values
                ),
            )
            meta = {
                "build": int(self._rollup_meta.get("build") or 0) + 1,
                "built_at": int(snapshot["built_at"]),
                "epoch": int(snapshot["epoch"]),
                "financial": list(snapshot["financial"]),
            }
            self._set_accounting_meta(conn, "owner_activity", json.dumps(meta))
            if snapshot.get("journal_through") is not None:
                self._set_accounting_meta(conn, "owner_rollup_ack", int(snapshot["journal_through"]))
                prune_journal(conn)
            self._invalidate_cache(conn, ())
            published_generation = (
                self.owners_revision
                if snapshot.get("requested_generation", source_generation) == source_generation
                else -1
            )
        with self._cache_lock:
            self._rollup_partials = rows
            self._rollup_meta = meta
            self._rollup_views.clear()
            self._rollup_generation = published_generation
        return True

    def _advance_rollup(self) -> bool:
        """Publish a finished build, or start one when the ledger has moved."""
        future = self._rollup_future
        if future is not None:
            if not future.done():
                return False
            self._rollup_future = None
            try:
                snapshot = future.result()
            except BrokenProcessPool:
                self._rollup_replica_live = False
                if self._rollup_pool is not None:
                    self._rollup_pool.shutdown(wait=False, cancel_futures=True)
                    self._rollup_pool = None
                return False
            except Exception as exc:
                # The worker keeps its replica only across deadline errors.
                self._rollup_replica_live = _snapshot_deadline_error(exc)
                if not self._rollup_replica_live:
                    logger.warning("owner-activity rollup build failed: %s", exc)
                    raise
                return False
            self._rollup_replica_live = True
            return self._publish_owner_activity(snapshot)
        now = time.monotonic()
        if (
            self.owners_revision == self._rollup_generation
            or now - self._rollup_started < _OWNER_ACTIVITY_INTERVAL_SECONDS
        ):
            return False
        self._rollup_started = now
        if not self._rollup_replica_live:
            # Ack before submitting, so the replica the worker is about to
            # build starts at or past it and prune can drain the backlog.
            with self.store.transaction() as conn:
                release_journal(conn)
        if self._rollup_pool is None:
            self._rollup_pool = self._create_preparation_pool(
                1, self._rollup_replica_dir, self._rollup_reserve_bytes,
            )
        self._rollup_future = self._rollup_pool.submit(
            _owner_activity_in_worker, self.owners_revision,
        )
        return False

    def _rollup_view(
        self, window: str, protocol: str,
    ) -> tuple[_RollupRows, dict[str, Any]] | None:
        with self._cache_lock:
            if self._rollup_partials is None:
                self._load_rollup(self.store.read())
            partials = self._rollup_partials or {}
            meta = self._rollup_meta
            if not meta:
                return None
            build = int(meta.get("build") or 0)
            cached = self._rollup_views.get((build, window, protocol))
            if cached is not None:
                self._rollup_views.move_to_end((build, window, protocol))
                return cached, meta
        depth = _OWNER_ACTIVITY_WINDOWS.index(window)
        cutoff_seconds = _cutoff({"window": window})
        sums: dict[tuple[str, str], list[Any]] = {}
        for (kind, identity, scope, tier), values in partials.items():
            if tier > depth or scope != protocol:
                continue
            total = sums.get((kind, identity))
            if total is None:
                sums[(kind, identity)] = list(values)
            else:
                self._merge_activity(_ACTIVITY_FIELDS_BY_KIND[kind], total, values)
        beneficial: list[dict[str, Any]] = []
        custody_rows: list[dict[str, Any]] = []
        gas_by_owner: dict[str, float | None] = {}
        for (kind, identity), total in sums.items():
            if kind == "gas":
                pairs, known, gas_sum = total
                gas_by_owner[identity] = gas_sum if known == pairs else None
                continue
            value = dict(zip(
                _OWNER_ACTIVITY_FIELDS if kind == "owner"
                else _CUSTODY_ACTIVITY_FIELDS,
                total,
            ))
            closed = int(value["closed"])
            row: dict[str, Any] = {
                "positions": value["positions"],
                "open_positions": value["open_positions"],
                "closed_episodes": closed,
                "volume_usd": (
                    value["volume_sum"]
                    if not value["pricing_incomplete"]
                    and not value["deposit_null"] and not value["proceeds_null"]
                    else None
                ),
                "episodes": value["episodes"],
                "_activity_at": value["activity_at"],
            }
            if cutoff_seconds is not None:
                row["_retention_timestamp"] = value["retention_at"]
            if kind == "custody":
                row = {
                    "owner": None, "custody": identity,
                    "identity_basis": (
                        "custody_aggregate" if value["owner_present"] > 0
                        else "custody_only"
                    ),
                    **row,
                }
                custody_rows.append(row)
                continue
            row = {
                "owner": identity, "custody": None,
                "identity_basis": "verified_owner",
                **row,
                "gross_pnl_usd": (
                    value["gross_sum"] if not value["gross_null"] else None
                ),
                "_observed_gas_usd": value["gas_sum"],
                "_missing_gas_episodes": value["gas_null"],
                "fees_usd": (
                    value["fees_sum"]
                    if not value["fee_incomplete"] and not value["fees_null"]
                    else None
                ),
                "observed_collected_fees_usd": value["observed_fees"],
                "observed_fee_episodes": value["observed_fee_episodes"],
                "complete_fee_episodes": value["complete_fee_episodes"],
                "win_rate": (
                    100.0 * value["wins"] / closed
                    if closed > 0 and not value["closed_gross_null"] else None
                ),
                "complete_episodes": value["complete_episodes"],
            }
            beneficial.append(row)
        through_order, through_as_of, complete = meta["financial"]
        expiries = tuple(
            None if cutoff_seconds is None
            else int(row["_retention_timestamp"]) + cutoff_seconds + 1
            for row in (*beneficial, *custody_rows)
        )
        rows, _valid_until = self._finish_owner_rows(
            beneficial, custody_rows, gas_by_owner,
            (through_order, through_as_of, set(), set(), bool(complete)),
            window, cutoff_seconds,
        )
        frozen = tuple(zip(rows, expiries))
        with self._cache_lock:
            if self._rollup_meta is meta:
                self._rollup_views[(build, window, protocol)] = frozen
                while len(self._rollup_views) > _OWNER_ACTIVITY_VIEW_LIMIT:
                    self._rollup_views.popitem(last=False)
        return frozen, meta

    def owner_activity(
        self, window: str, *, protocol: str = "", identity_scope: str = "all",
    ) -> dict[str, Any] | None:
        """Serve owner aggregates from the rollup; None until one is built.

        Same rows and envelope as :meth:`owner_candidates` for a request
        without pool or text filters, as of the build's read snapshot.
        """
        window = str(window or "all").lower()
        if window not in _OWNER_ACTIVITY_WINDOWS:
            window = "all"
        protocol = str(protocol or "").lower()
        if protocol not in _OWNER_ACTIVITY_PROTOCOLS:
            raise ValueError("protocol must be v2, v3 or v4")
        identity_scope = str(identity_scope or "all").lower()
        if identity_scope not in {"all", "wallets", "custody"}:
            raise ValueError("identity_scope must be all, wallets or custody")
        view = self._rollup_view(window, protocol)
        if view is None:
            return None
        frozen, meta = view
        if int(meta.get("epoch") or 0) != self._store_metadata_int(
            self.store.read(), "epoch",
        ):
            return None
        # A row whose every episode left the window since the build is gone
        # already; partial aging waits for the next build.
        now = int(time.time())
        selected = [
            (row, expires) for row, expires in frozen
            if (expires is None or expires > now)
            and (
                identity_scope == "all"
                or (identity_scope == "wallets") == (row.get("owner") is not None)
            )
        ]
        rows = [row for row, _expires in selected]
        valid_until = min(
            (expires for _row, expires in selected if expires is not None),
            default=None,
        )
        coverage = self._status_coverage()
        cutoff_seconds = _cutoff({"window": window})
        coverage.update({
            "window": window,
            "episode_selection": (
                "last_activity_within_window"
                if cutoff_seconds is not None else "all_indexed_episodes"
            ),
            "financial_scope": "lifetime_of_selected_episodes",
            "fee_value_unit": "USDG_quote",
        })
        return {
            "rows": rows, "total": len(rows), "coverage": coverage,
            "accounting_as_of": coverage.get("history_to"),
            "accounting_revision": self.owners_revision,
            "valid_until": valid_until,
            "built_at": int(meta.get("built_at") or 0),
        }

    @staticmethod
    def _activity_view(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return {
            "block_number": row.get("block_number"),
            "timestamp": row.get("timestamp"),
            "pool_id": row.get("pool_id"),
            "pair": _pair(row),
            "kind": row.get("kind"),
            "tx_hash": row.get("tx_hash"),
            "event_count": 1,
            "qualification": "durable_canonical_index",
            "_order": (
                int(row.get("block_number") or 0),
                int(row.get("tx_index") or 0),
                int(row.get("log_index") or 0),
            ),
        }

    @staticmethod
    def _attach_owner_activity(
            row: dict[str, Any], activity: Mapping[str, Any] | None,
    ) -> None:
        if activity is None:
            row["activity"] = None
            return
        view = dict(activity)
        activity_order = view.pop("_order", None)
        row["activity"] = view
        through = row.get("financial_through_order")
        if (
            isinstance(activity_order, (list, tuple))
            and (
                not isinstance(through, Mapping)
                or tuple(int(item) for item in activity_order) > tuple(
                    int(through.get(name) or 0)
                    for name in ("block_number", "tx_index", "log_index")
                )
            )
        ):
            row["financial_pending"] = True
            row["financial_through_order"] = None
            row["financial_through_as_of"] = None

    def _historical_owner_activity(
            self, conn: sqlite3.Connection,
            owner_rows: Sequence[Mapping[str, Any]],
            params: Mapping[str, Any],
    ) -> list[dict[str, Any] | None]:
        identities = [
            (
                row.get("owner") is not None,
                _address(row.get("owner") or row.get("custody")),
            )
            for row in owner_rows
        ]
        query = str(params.get("q") or "").strip().lower()[:128]
        escaped = (
            query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        )
        term = f"%{escaped}%"
        cutoff_seconds = _cutoff(params)
        cutoff_timestamp = (
            int(time.time()) - cutoff_seconds
            if cutoff_seconds is not None else None
        )
        protocol = str(params.get("protocol") or "").lower()
        pool_id = str(
            params.get("pool") or params.get("pool_id") or ""
        ).lower()
        latest: dict[tuple[bool, str], dict[str, Any]] = {}
        columns = (
            "e.block_number,e.timestamp,e.pool_id,e.kind,e.tx_hash,e.tx_index,"
            "e.log_index,p.symbol0,p.symbol1,p.token0,p.token1"
        )

        def scope(include_query: bool) -> tuple[list[str], list[Any]]:
            clauses = [
                "a.kind IN "
                "('add','remove','collect','checkpoint','donate','fee','transfer')"
            ]
            scope_args: list[Any] = []
            if cutoff_timestamp is not None:
                clauses.append("a.timestamp>=?")
                scope_args.append(cutoff_timestamp)
            if protocol:
                clauses.append(
                    "(a.protocol=? OR (a.protocol='nft' AND "
                    "json_extract(a.data,'$.manager_protocol')=?))"
                )
                scope_args.extend((protocol, protocol))
            if pool_id:
                clauses.append("a.pool_id=?")
                scope_args.append(pool_id)
            if include_query:
                clauses.append(
                    "(LOWER(COALESCE(a.pool_id,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.protocol,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.symbol0,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.token0,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.token1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.symbol0,'')||'/'||"
                    "COALESCE(ap.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(ap.symbol0,'')||' / '||"
                    "COALESCE(ap.symbol1,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.tx_hash,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.position_key,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.token_id,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.owner,'')) LIKE ? ESCAPE '\\' OR "
                    "LOWER(COALESCE(a.custody,'')) LIKE ? ESCAPE '\\')"
                )
                scope_args.extend([term] * 13)
            return clauses, scope_args

        def retain(
                owner_match: bool, rows: Iterable[sqlite3.Row],
        ) -> None:
            for source in rows:
                row = dict(source)
                identity = str(row.pop("_identity"))
                key = (owner_match, identity)
                prior = latest.get(key)
                order = (
                    int(row.get("block_number") or 0),
                    int(row.get("tx_index") or 0),
                    int(row.get("log_index") or 0),
                )
                if prior is None or order > (
                    int(prior.get("block_number") or 0),
                    int(prior.get("tx_index") or 0),
                    int(prior.get("log_index") or 0),
                ):
                    latest[key] = row

        def direct(
                owner_match: bool, selected: Sequence[str],
                include_query: bool,
        ) -> None:
            clauses, scope_args = scope(include_query)
            identity_column = "a.owner" if owner_match else "a.custody"
            index_name = (
                "events_owner_order_idx"
                if owner_match else "events_custody_order_idx"
            )
            for batch in _batches(selected, 400):
                values = ",".join("(?)" for _ in batch)
                pool_join = (
                    "LEFT JOIN pools ap ON ap.id=a.pool_id "
                    if include_query else ""
                )
                retain(owner_match, conn.execute(
                    "WITH selected(identity) AS (VALUES " + values + ") "
                    "SELECT s.identity AS _identity," + columns
                    + " FROM selected s JOIN events e ON e.id=("
                    "SELECT a.id FROM events a INDEXED BY " + index_name + " "
                    + pool_join + "WHERE " + identity_column + "=s.identity AND "
                    + " AND ".join(clauses)
                    + " ORDER BY a.block_number DESC,a.tx_index DESC,"
                    "a.log_index DESC LIMIT 1) "
                    "LEFT JOIN pools p ON p.id=e.pool_id",
                    [*batch, *scope_args],
                ))

        def ended(selected: Sequence[str], include_query: bool) -> None:
            clauses, scope_args = scope(include_query)
            for batch in _batches(selected, 400):
                values = ",".join("(?)" for _ in batch)
                pool_join = (
                    "LEFT JOIN pools ap ON ap.id=a.pool_id "
                    if include_query else ""
                )
                retain(True, conn.execute(
                    "WITH selected(identity) AS (VALUES " + values + ") "
                    "SELECT s.identity AS _identity," + columns
                    + " FROM selected s JOIN events e ON e.id=("
                    "SELECT a.id FROM lp_ownership_intervals i "
                    "INDEXED BY lp_ownership_intervals_owner_end "
                    "CROSS JOIN events a INDEXED BY events_block_idx "
                    "ON a.block_number=i.end_block "
                    "AND a.tx_index=i.end_tx_index "
                    "AND a.log_index=i.end_log_index "
                    + pool_join + "WHERE i.owner=s.identity "
                    "AND i.end_block IS NOT NULL AND "
                    + " AND ".join(clauses)
                    + " ORDER BY i.end_block DESC,i.end_tx_index DESC,"
                    "i.end_log_index DESC LIMIT 1) "
                    "LEFT JOIN pools p ON p.id=e.pool_id",
                    [*batch, *scope_args],
                ))

        for owner_match in (True, False):
            matches = sorted({
                identity for match, identity in identities
                if match is owner_match and identity is not None
                and (not query or query in identity)
            })
            searches = sorted({
                identity for match, identity in identities
                if match is owner_match and identity is not None
                and query and query not in identity
            })
            if matches:
                direct(owner_match, matches, False)
                if owner_match:
                    ended(matches, False)
            if searches:
                direct(owner_match, searches, True)
                if owner_match:
                    ended(searches, True)
        return [
            self._activity_view(
                latest.get((owner_match, identity))
                if identity is not None else None
            )
            for owner_match, identity in identities
        ]

    def _scoped_owner_financial_state(
            self, conn: sqlite3.Connection, params: Mapping[str, Any],
            cutoff_timestamp: int | None,
            identities: Sequence[tuple[str, str]] | None = None,
    ) -> tuple[
        dict[str, int] | None, int | None, set[str], set[str], bool,
    ]:
        """Describe the immutable ledger snapshot backing owner aggregates."""
        cutoff = cutoff_timestamp
        protocol = str(params.get("protocol") or "").lower()
        pool_id = str(params.get("pool") or params.get("pool_id") or "").lower()
        episode_clauses: list[str] = []
        episode_args: list[Any] = []
        hint_clauses = ["h.kind='scope'"]
        hint_args: list[Any] = []
        if cutoff is not None:
            episode_clauses.append("ep.last_timestamp>=?")
            episode_args.append(cutoff)
            hint_clauses.append("h.timestamp>=?")
            hint_args.append(cutoff)
        if protocol:
            episode_clauses.append("ep.protocol=?")
            episode_args.append(protocol)
            hint_clauses.append("h.protocol=?")
            hint_args.append(protocol)
        if pool_id:
            episode_clauses.append("ep.pool_id=?")
            episode_args.append(pool_id)
            hint_clauses.append("h.pool_id=?")
            hint_args.append(pool_id)
        # The accounting projection consumes the global canonical stream.
        # Its upper boundary is therefore the latest event in this snapshot,
        # independent of presentation filters. Filtering this lookup can turn
        # an absent or sparse protocol into a reverse scan of all events.
        through = conn.execute(
            "SELECT block_number,tx_index,log_index,timestamp "
            "FROM events INDEXED BY events_block_idx "
            "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1"
        ).fetchone()
        through_order = (
            {
                "block_number": int(through["block_number"]),
                "tx_index": int(through["tx_index"]),
                "log_index": int(through["log_index"]),
            }
            if through is not None else None
        )
        through_as_of = (
            int(through["timestamp"]) if through is not None else None
        )
        bootstrap_complete = (
            self._accounting_meta(conn, "bootstrap_phase", "complete")
            == "complete"
        )
        pending_exists = conn.execute(
            "SELECT 1 FROM lp_accounting_pending LIMIT 1"
        ).fetchone() is not None
        dirty = self._accounting_meta(conn, "dirty", "1") != "0"
        if not bootstrap_complete or dirty and not pending_exists:
            return through_order, through_as_of, set(), set(), False
        if not pending_exists:
            return through_order, through_as_of, set(), set(), True
        if conn.execute(
            "SELECT 1 FROM lp_accounting_pending "
            "INDEXED BY lp_accounting_pending_identity_bootstrap "
            "WHERE identities_ready=0 LIMIT 1"
        ).fetchone() is not None:
            return through_order, through_as_of, set(), set(), False
        if identities is None:
            if cutoff is not None or protocol or pool_id:
                hint_scope = " WHERE " + " AND ".join(hint_clauses)
                episode_scope = " WHERE " + " AND ".join(episode_clauses)
                hint_source = " FROM lp_accounting_pending_identities h"
                episode_source = " FROM lp_accounting_episodes ep"
                if pool_id:
                    hint_source += (
                        " INDEXED BY lp_accounting_pending_identities_pool"
                    )
                    episode_source += " INDEXED BY lp_accounting_episodes_pool"
                elif cutoff is not None:
                    hint_source += (
                        " INDEXED BY "
                        "lp_accounting_pending_identities_scope_timestamp"
                    )
                    episode_source += (
                        " INDEXED BY lp_accounting_episodes_last_timestamp"
                    )
                scoped_keys = (
                    "SELECT h.position_key" + hint_source + " JOIN "
                    "lp_accounting_pending q ON q.position_key=h.position_key"
                    + hint_scope + " UNION ALL SELECT ep.position_key"
                    + episode_source + " JOIN lp_accounting_pending q "
                    "ON q.position_key=ep.position_key" + episode_scope
                )
                scoped_args = [*hint_args, *episode_args]
            else:
                scoped_keys = ""
                scoped_args = []
            owners: set[str] = set()
            custodies: set[str] = set()

            def retain(rows: Iterable[sqlite3.Row]) -> None:
                for row in rows:
                    owner = _address(row["owner"])
                    custody = _address(row["custody"])
                    if owner is not None:
                        owners.add(owner)
                    if custody is not None:
                        custodies.add(custody)

            if scoped_keys:
                scoped_rows = conn.execute(scoped_keys, scoped_args)
                while True:
                    keys = list(dict.fromkeys(
                        str(row[0]) for row in islice(scoped_rows, 400)
                    ))
                    if not keys:
                        break
                    values = ",".join("(?)" for _ in keys)
                    retain(conn.execute(
                        "WITH selected(position_key) AS (VALUES " + values + ") "
                        "SELECT ep.owner,ep.custody FROM selected s CROSS JOIN "
                        "lp_accounting_episodes ep "
                        "ON ep.position_key=s.position_key UNION ALL "
                        "SELECT CASE WHEN h.kind='owner' THEN h.identity END,"
                        "CASE WHEN h.kind='custody' THEN h.identity END "
                        "FROM selected s CROSS JOIN "
                        "lp_accounting_pending_identities h "
                        "ON h.position_key=s.position_key "
                        "WHERE h.kind IN ('owner','custody')",
                        keys,
                    ))
            else:
                retain(conn.execute(
                    "SELECT ep.owner,ep.custody FROM lp_accounting_episodes ep "
                    "WHERE EXISTS(SELECT 1 FROM lp_accounting_pending q "
                    "WHERE q.position_key=ep.position_key) UNION ALL "
                    "SELECT CASE WHEN h.kind='owner' THEN h.identity END,"
                    "CASE WHEN h.kind='custody' THEN h.identity END "
                    "FROM lp_accounting_pending_identities h "
                    "WHERE h.kind IN ('owner','custody') AND EXISTS("
                    "SELECT 1 FROM lp_accounting_pending q "
                    "WHERE q.position_key=h.position_key)"
                ))
            return through_order, through_as_of, owners, custodies, True
        if not identities:
            # Candidate ordering does not depend on pending flags. Resolve the
            # requested page after sorting, retaining this snapshot's order.
            return through_order, through_as_of, set(), set(), True
        selected = sorted({
            (kind, identity)
            for kind, identity in identities
            if kind in {"owner", "custody"} and _address(identity) is not None
        })
        if not selected:
            return through_order, through_as_of, set(), set(), True
        # Ready hints cover every event identity for each pending position.
        # Start from the requested page, then qualify its positions by scope;
        # expanding identities through the ledger makes whale pages scan their
        # entire event history and pins an old WAL snapshot.
        values = ",".join("(?,?)" for _ in selected)
        selected_args = [item for pair in selected for item in pair]
        scope_predicate = " AND ".join(
            clause.replace("h.", "scope.") for clause in hint_clauses
        )
        rows = conn.execute(
            "WITH selected(kind,identity) AS (VALUES " + values + ") "
            "SELECT s.kind,s.identity FROM selected s WHERE EXISTS("
            "SELECT 1 FROM lp_accounting_pending_identities h "
            "INDEXED BY lp_accounting_pending_identities_identity "
            "WHERE h.kind=s.kind AND h.identity=s.identity AND EXISTS("
            "SELECT 1 FROM lp_accounting_pending_identities scope "
            "WHERE scope.position_key=h.position_key AND "
            + scope_predicate + "))",
            [*selected_args, *hint_args],
        )
        owners: set[str] = set()
        custodies: set[str] = set()
        for row in rows:
            identity = _address(row["identity"])
            if identity is None:
                continue
            if row["kind"] == "owner":
                owners.add(identity)
            elif row["kind"] == "custody":
                custodies.add(identity)
        return through_order, through_as_of, owners, custodies, True

    def decorate_owner_financial_state(
            self, rows: Sequence[dict[str, Any]],
            params: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = params or {}
        identities = [
            ("owner", owner) if owner is not None else ("custody", custody)
            for row in rows
            if (owner := _address(row.get("owner"))) is not None
            or (custody := _address(row.get("custody"))) is not None
        ]
        cutoff_seconds = _cutoff(params)
        with self.store.reader_snapshot() as conn:
            _, _, pending_owners, pending_custodies, mapping_complete = (
                self._scoped_owner_financial_state(
                    conn, params,
                    int(time.time()) - cutoff_seconds
                    if cutoff_seconds is not None else None,
                    identities,
                )
            )
        for row in rows:
            owner = _address(row.get("owner"))
            custody = _address(row.get("custody"))
            pending = (
                not mapping_complete
                or owner is not None and owner in pending_owners
                or custody is not None and custody in pending_custodies
            )
            if pending:
                row["financial_pending"] = True
                row["financial_through_order"] = None
                row["financial_through_as_of"] = None
        return list(rows)

    def decorate_owner_activity(
            self, rows: Sequence[Mapping[str, Any]],
            params: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = params or {}
        output = [self._copy_owner_row(row) for row in rows]
        window = str(params.get("window") or "all").lower()
        bucket = int(time.time()) // 15 if _cutoff({"window": window}) is not None else 0
        protocol = str(params.get("protocol") or "").lower()
        pool_id = str(params.get("pool") or params.get("pool_id") or "").lower()
        query = str(params.get("q") or "").strip().lower()[:128]
        with self._cache_lock:
            generation = self._owners_generation
        missing: list[tuple[int, tuple[Any, ...]]] = []
        for index, row in enumerate(output):
            if isinstance(row.get("activity"), Mapping):
                continue
            key = (
                generation, bucket, window, protocol, pool_id, query,
                row.get("owner"), row.get("custody"),
            )
            with self._cache_lock:
                cached = self._owner_activity_cache.get(key, ...)
                if cached is not ...:
                    self._owner_activity_cache.move_to_end(key)
            if cached is ...:
                missing.append((index, key))
            else:
                self._attach_owner_activity(
                    row, cached if isinstance(cached, Mapping) else None,
                )
        if missing:
            with self.store.reader_snapshot() as conn:
                activities = self._historical_owner_activity(
                    conn, [output[index] for index, _ in missing], params,
                )
            for (index, _), activity in zip(missing, activities):
                self._attach_owner_activity(
                    output[index],
                    activity if isinstance(activity, Mapping) else None,
                )
            with self._cache_lock:
                if generation == self._owners_generation:
                    for (_, key), activity in zip(missing, activities):
                        self._owner_activity_cache[key] = (
                            activity if isinstance(activity, Mapping) else None
                        )
                        self._owner_activity_cache.move_to_end(key)
                    while len(self._owner_activity_cache) > 2048:
                        self._owner_activity_cache.popitem(last=False)
        return output

    def owners(self, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        params = params or {}
        limit, offset = _limit_offset(params)
        candidates = self.owner_candidates(params)
        rows = candidates["rows"]
        self._owner_sort(rows, str(params.get("sort") or "net_pnl").lower())
        selected = self.decorate_owner_activity(rows[offset:offset + limit], params)
        self.decorate_owner_financial_state(selected, params)
        for row in selected:
            if not isinstance(row.get("activity"), Mapping):
                row["activity"] = {
                    "block_number": None, "timestamp": row.get("_activity_at"),
                    "pool_id": None, "pair": None, "kind": None,
                    "tx_hash": None, "event_count": 1,
                    "qualification": "durable_canonical_index",
                }
            row.pop("_activity_at", None)
        coverage = dict(candidates["coverage"])
        coverage.update({
            "rows": len(selected),
            "qualified_rows": sum(
                bool(row["coverage"]["qualified"]) for row in selected
            ),
        })
        return {
            "rows": selected, "total": len(rows), "coverage": coverage,
            "accounting_as_of": candidates["accounting_as_of"],
        }

    def closed(self, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        params = params or {}
        limit, offset = _limit_offset(params)
        clauses, args, query_pool = self._episode_scope_filters(
            params, closed_only=True, include_query=True,
        )
        source = " FROM lp_accounting_episodes e"
        if query_pool:
            source += " LEFT JOIN pools p ON p.id=e.pool_id"
        where = " WHERE " + " AND ".join(clauses)
        recent_order = (
            "e.closed_at DESC,e.opened_block DESC,"
            "e.opened_tx_index DESC,e.opened_log_index DESC"
        )
        sort_key = str(params.get("sort") or "recent").lower()
        sort_value = {
            "net": "e.net_pnl_usd",
            "gross": "e.gross_pnl_usd",
            "fees": (
                "CASE WHEN e.fees_complete AND e.pricing_complete "
                "AND e.history_complete THEN e.fees_usd END"
            ),
            "return": "e.return_pct",
            "duration": "MAX(0,e.closed_at-e.opened_at)",
        }.get(sort_key)
        order = recent_order
        if sort_value is not None:
            order = "sort_value IS NULL,sort_value DESC," + recent_order
        with self.store.reader_snapshot() as conn:
            if query_pool:
                conn.create_function(
                    "rhpools_episode_query", 8, self._episode_query,
                    deterministic=True,
                )
            total = int(conn.execute(
                "SELECT COUNT(*)" + source + where, args,
            ).fetchone()[0])
            select = "SELECT e.id"
            if sort_value is not None:
                select += "," + sort_value + " AS sort_value"
            episode_ids = [
                str(row[0])
                for row in conn.execute(
                    select + source + where + " ORDER BY " + order
                    + " LIMIT ? OFFSET ?",
                    (*args, limit, offset),
                ).fetchall()
            ]
            rows_by_id: dict[str, dict[str, Any]] = {}
            for batch in _batches(episode_ids):
                marks = ",".join("?" for _ in batch)
                rows_by_id.update({
                    str(row["id"]): row
                    for row in _dict_rows(conn.execute(
                        "SELECT e.*,p.symbol0,p.symbol1,p.token0,p.token1 "
                        "FROM lp_accounting_episodes e "
                        "LEFT JOIN pools p ON p.id=e.pool_id "
                        f"WHERE e.id IN ({marks})",
                        batch,
                    ))
                })
            selected = [
                self._episode_view(rows_by_id[episode_id],
                                   _pair(rows_by_id[episode_id]))
                for episode_id in episode_ids
            ]
        coverage = self._status_coverage()
        coverage.update({"rows": len(selected), "qualified_rows": sum(
            bool(row["coverage"]["qualified"]) for row in selected)})
        return {"rows": selected, "total": total, "coverage": coverage}

    @staticmethod
    def _projection_state(row: Mapping[str, Any]) -> dict[str, Any]:
        """Classify a published position against its queued deferred replay.

        ``stale`` means canonical events ordered after the published state are
        mapped to the position and await replay; the persisted inventory is
        superseded.  ``pending`` means a replay is queued for earlier or
        re-delivered facts, so the tail state stands but its history may move.
        """
        published = (
            int(row.get("last_block") or 0), int(row.get("last_tx_index") or 0),
            int(row.get("last_log_index") or 0),
        )
        queued_block = row.get("pending_block")
        if queued_block is None or row.get("pending_cost_only"):
            return {
                "state": "current", "published_block": published[0],
                "queued_block": None,
            }
        queued = (
            int(queued_block), int(row.get("pending_tx_index") or 0),
            int(row.get("pending_log_index") or 0),
        )
        return {
            "state": "stale" if queued > published else "pending",
            "published_block": published[0], "queued_block": queued[0],
        }

    @staticmethod
    def _stale_position_keys(conn: sqlite3.Connection) -> list[str]:
        """Keys whose published state is superseded by queued canonical events."""
        return [
            str(row[0]) for row in conn.execute(_STALE_POSITION_KEYS_SQL)
        ]

    def positions(self, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        params = params or {}
        limit, offset = _limit_offset(params)
        clauses: list[str] = []
        args: list[Any] = []
        identity = _address(params.get("owner"))
        if identity:
            clauses.append("(p.owner=? OR p.custody=?)")
            args.extend((identity, identity))
        protocol = str(params.get("protocol") or "").lower()
        if protocol in ("v2", "v3", "v4"):
            clauses.append("p.protocol=?")
            args.append(protocol)
        pool_id = str(params.get("pool") or params.get("pool_id") or "").lower()
        if pool_id:
            clauses.append("p.pool_id=?")
            args.append(pool_id)
        state_filter = str(params.get("status") or "").lower()
        if state_filter == "open":
            clauses.append("p.active_episode_id IS NOT NULL")
        elif state_filter == "closed":
            clauses.append("p.active_episode_id IS NULL")
        sql = (
            "SELECT p.*,m.symbol0,m.symbol1,m.token0,m.token1,"
            "q.cost_only AS pending_cost_only,q.priority_block AS pending_block,"
            "q.priority_tx_index AS pending_tx_index,"
            "q.priority_log_index AS pending_log_index "
            "FROM lp_accounting_positions p "
            "LEFT JOIN pools m ON m.id=p.pool_id "
            "LEFT JOIN lp_accounting_pending q ON q.position_key=p.position_key" +
            (" WHERE " + " AND ".join(clauses) if clauses else "") +
            " ORDER BY p.last_timestamp DESC,p.position_key"
        )
        with self.store.reader_snapshot() as conn:
            rows = _dict_rows(conn.execute(sql, args))
            for row in rows:
                row["projection"] = self._projection_state(row)
            active_keys = [
                str(row["position_key"]) for row in rows
                if row.get("active_episode_id") is not None
                and row["projection"]["state"] != "stale"
            ]
            values: dict[str, dict[str, Any]] = {}
            for batch in _batches(active_keys):
                values.update(self._current_values(conn, position_keys=batch))
        query = str(params.get("q") or "").strip().lower()
        output: list[dict[str, Any]] = []
        for row in rows:
            pair = _pair(row)
            if query and query not in " ".join((str(row.get("owner") or ""),
                                                str(row.get("custody") or ""), pair.lower(),
                                                str(row.get("position_key") or ""))):
                continue
            projection = row["projection"]
            stale = projection["state"] == "stale"
            value = values.get(str(row["position_key"])) or {
                "principal0": row.get("principal0"), "principal1": row.get("principal1"),
                "principal_usd": row.get("principal_usd"),
                "claim_principal_usd": 0.0 if row.get("status") == "closed"
                and row.get("equity_usd") == 0.0 else None,
                "uncollected_fees_usd": row.get("uncollected_fees_usd"),
                "equity_usd": row.get("equity_usd"),
                "valuation_block": row.get("valuation_block"),
                "valuation_timestamp": row.get("valuation_timestamp"),
                "valuation_basis": row.get("valuation_basis"),
            }
            if stale:
                # Canonical events newer than the published state are queued.
                # The persisted inventory is known to be superseded, so it must
                # not be presented as a current holding or valued.
                value = {
                    "principal0": None, "principal1": None, "principal_usd": None,
                    "claim_principal_usd": None, "uncollected_fees_usd": None,
                    "equity_usd": None, "valuation_block": None,
                    "valuation_timestamp": None,
                    "valuation_basis": "unprojected_events_pending",
                }
            known = not stale
            liquidity = (
                row.get("liquidity") if known and row.get("liquidity_known") else None
            )
            reasons: list[str] = []
            if not row.get("history_complete"):
                reasons.append("partial_history")
            if row.get("owner") is None:
                reasons.append("unknown_identity")
            if stale:
                reasons.append("projection_stale")
            elif projection["state"] == "pending":
                reasons.append("projection_pending")
            if value.get("principal_usd") is None and row.get("active_episode_id"):
                reasons.append("principal_unvalued")
            elif value.get("equity_usd") is None and row.get("active_episode_id"):
                reasons.append("uncollected_fees_unknown")
            output.append({
                "position_key": row["position_key"], "token_id": row.get("token_id"),
                "owner": row.get("owner"), "custody": row.get("custody"),
                "identity_basis": row.get("identity_basis"), "pool_id": row.get("pool_id"),
                "identity_match": (
                    "beneficial_owner"
                    if identity and _address(row.get("owner")) == identity
                    else ("custody" if identity and _address(row.get("custody")) == identity else None)
                ),
                "pair": pair, "protocol": row.get("protocol"),
                "tick_lower": row.get("tick_lower"), "tick_upper": row.get("tick_upper"),
                "liquidity": liquidity,
                "pending_principal0": row.get("pending_principal0")
                if known and row.get("pending_known") else None,
                "pending_principal1": row.get("pending_principal1")
                if known and row.get("pending_known") else None,
                "tokens_owed0": row.get("tokens_owed0")
                if known and row.get("owed_known") else None,
                "tokens_owed1": row.get("tokens_owed1")
                if known and row.get("owed_known") else None,
                "principal0": value.get("principal0"), "principal1": value.get("principal1"),
                "principal_usd": value.get("principal_usd"),
                "claim_principal_usd": value.get("claim_principal_usd"),
                "uncollected_fees_usd": value.get("uncollected_fees_usd"),
                "equity_usd": value.get("equity_usd"),
                "valuation_block": value.get("valuation_block"),
                "valuation_timestamp": value.get("valuation_timestamp"),
                "valuation_basis": value.get("valuation_basis") or "unknown",
                "status": "stale" if stale else row.get("status"),
                "last_event_at": row.get("last_timestamp"),
                "projection": projection,
                "coverage": {
                    "history": "full" if row.get("history_complete") else "partial",
                    "identity": "verified" if row.get("owner") else "unknown",
                    "qualified": not reasons, "reasons": reasons,
                },
            })
        total = len(output)
        selected = output[offset:offset + limit]
        coverage = self._status_coverage()
        coverage.update({"rows": len(selected), "qualified_rows": sum(
            bool(row["coverage"]["qualified"]) for row in selected)})
        return {"rows": selected, "total": total, "coverage": coverage}

    def owner(self, address: str, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        identity = _address(address)
        coverage = self._status_coverage()
        if identity is None:
            return {"owner": None, "summary": None, "positions": [], "closed": [],
                    "series": [], "coverage": {**coverage, "error": "invalid_owner"}}
        detail_params = dict(params or {})
        detail_params["owner"] = identity
        detail_params["limit"] = _MAX_LIMIT
        position_rows = self.positions(detail_params)["rows"]
        with self.store.reader_snapshot() as conn:
            episodes = self._episode_rows(conn, detail_params, identity=identity)
            gas_values = self._owner_cost_values(
                conn, (str(episode["id"]) for episode in episodes), identity
            ).get(identity, [])
            ownership_rows = _dict_rows(conn.execute(
                "SELECT position_key,token_id,owner,custody,identity_basis,acquired_by,"
                "start_block,start_timestamp,end_block,end_timestamp,complete "
                "FROM lp_ownership_intervals WHERE owner=? OR custody=? "
                "ORDER BY start_block,start_tx_index,start_log_index",
                (identity, identity),
            ))
        views = [self._episode_view(row, _pair(row)) for row in episodes]
        for view in views:
            view["identity_match"] = (
                "beneficial_owner"
                if _address(view.get("owner")) == identity
                else "custody"
            )
        history_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for view in views:
            history_by_key[str(view["position_key"])].append(view)
        ownership_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for interval in ownership_rows:
            interval["complete"] = bool(interval.get("complete"))
            ownership_by_key[str(interval["position_key"])].append(interval)
        current_by_key = {str(row["position_key"]): row for row in position_rows}
        stale_keys = {
            key for key, row in current_by_key.items()
            if row.get("projection", {}).get("state") == "stale"
        }
        for view in views:
            if (
                str(view["position_key"]) in stale_keys
                and view.get("closed_at") is None
            ):
                # The open episode's closing events are mapped but unreplayed.
                view["coverage"]["reasons"] = sorted({
                    *view["coverage"]["reasons"], "projection_stale",
                })
                view["coverage"]["qualified"] = False
        for key, history in history_by_key.items():
            if key in current_by_key:
                current_by_key[key]["episodes"] = history
                current_by_key[key]["ownership"] = ownership_by_key.get(key, [])
                continue
            latest = max(history, key=lambda row: int(
                row.get("closed_at") or row.get("opened_at") or 0))
            position_rows.append({
                "position_key": key,
                "token_id": latest.get("token_id"),
                "owner": identity if latest.get("owner") == identity else None,
                "custody": latest.get("custody"),
                "identity_basis": latest.get("identity_basis"),
                "identity_match": latest.get("identity_match"),
                "pool_id": latest.get("pool_id"),
                "pair": latest.get("pair"),
                "protocol": latest.get("protocol"),
                "tick_lower": latest.get("tick_lower"),
                "tick_upper": latest.get("tick_upper"),
                "liquidity": None,
                "principal_usd": None,
                "equity_usd": None,
                "status": "historical",
                "last_event_at": latest.get("closed_at"),
                "episodes": history,
                "ownership": ownership_by_key.get(key, []),
                "coverage": {
                    "history": "historical_ownership",
                    "identity": "verified",
                    "qualified": False,
                    "reasons": ["no_longer_owned"],
                },
            })
        for key, row in current_by_key.items():
            row.setdefault("episodes", history_by_key.get(key, []))
            row.setdefault("ownership", ownership_by_key.get(key, []))
        closed_rows = [row for row in views if row.get("closed_at") is not None]
        beneficial = [
            row for row in episodes if _address(row.get("owner")) == identity
        ]
        gross = (
            _nullable_sum(
                _finite_float(row.get("gross_pnl_usd")) for row in beneficial
            )
            if beneficial else None
        )
        gas = _nullable_sum(gas_values) if beneficial else None
        net = gross - gas if gross is not None and gas is not None else None
        observed_fee_values = [
            value for row in beneficial
            if row.get("fees_complete") and row.get("pricing_complete")
            if (value := _finite_float(row.get("fees_usd"))) is not None
        ]
        observed_fees = (
            float(sum(observed_fee_values)) if observed_fee_values else None
        )
        complete_fee_episodes = sum(
            bool(
                row.get("history_complete") and row.get("fees_complete")
                and row.get("pricing_complete") and row.get("fees_usd") is not None
            )
            for row in beneficial
        )
        fees = (
            observed_fees
            if beneficial and complete_fee_episodes == len(beneficial) else None
        )
        completed = [row for row in beneficial if row.get("status") == "complete"]
        wins = [_finite_float(row.get("gross_pnl_usd")) for row in completed]
        win_rate = (100.0 * sum(item > 0 for item in wins if item is not None) / len(wins)
                    if wins and all(item is not None for item in wins) else None)
        custody_matches = [
            row for row in episodes
            if _address(row.get("custody")) == identity
            and _address(row.get("owner")) != identity
        ]
        identity_basis = (
            "owner_and_custody"
            if beneficial and custody_matches
            else ("verified_owner" if beneficial else "custody_only")
        )
        summary = {
            "identity": identity,
            "owner": identity if beneficial else None,
            "custody": identity if custody_matches else None,
            "identity_basis": identity_basis,
            "positions": len({row["position_key"] for row in episodes}),
            "open_positions": len({
                str(row["position_key"]) for row in episodes
                if row.get("closed_at") is None
                and str(row["position_key"]) not in stale_keys
            }),
            "stale_positions": len(stale_keys),
            "closed_episodes": len(completed), "fees_usd": fees,
            "observed_collected_fees_usd": observed_fees,
            "gross_pnl_usd": gross, "gas_usd": gas, "net_pnl_usd": net,
            "win_rate": win_rate,
        }
        series: list[dict[str, Any]] = []
        cumulative_gross = 0.0
        cumulative_net = 0.0
        series_known = bool(beneficial)
        for row in sorted(
            (item for item in closed_rows if item.get("identity_match") == "beneficial_owner"),
            key=lambda item: int(item.get("closed_at") or 0),
        ):
            if row.get("gross_pnl_usd") is None or row.get("net_pnl_usd") is None:
                series_known = False
                continue
            cumulative_gross += float(row["gross_pnl_usd"])
            cumulative_net += float(row["net_pnl_usd"])
            series.append({"timestamp": row["closed_at"],
                           "gross_pnl_usd": cumulative_gross,
                           "net_pnl_usd": cumulative_net})
        reasons = sorted({reason for row in views for reason in row["coverage"]["reasons"]})
        if custody_matches:
            reasons.append("custody_positions_not_beneficial_owner")
            reasons = sorted(set(reasons))
        window = str(detail_params.get("window") or "all").lower()
        coverage.update({
            "qualified": gross is not None,
            "cost_qualified": net is not None,
            "series_complete": series_known,
            "identity_basis": identity_basis,
            "window": window,
            "episode_selection": (
                "last_activity_within_window"
                if _cutoff({"window": window}) is not None
                else "all_indexed_episodes"
            ),
            "financial_scope": "lifetime_of_selected_episodes",
            "observed_collected_fees": {
                "unit": "USDG_quote",
                "episodes": len(observed_fee_values),
                "history_complete_episodes": complete_fee_episodes,
                "total_episodes": len(beneficial),
                "complete": (
                    bool(beneficial)
                    and complete_fee_episodes == len(beneficial)
                ),
            },
            "reasons": reasons,
        })
        return {
            "identity": identity,
            "owner": identity if beneficial else None,
            "custody": identity if custody_matches else None,
            "identity_basis": identity_basis,
            "summary": summary,
            "positions": position_rows,
            "closed": closed_rows,
            "series": series,
            "coverage": coverage,
        }

    @staticmethod
    def _pool_inventory_position(row: Sequence[Any]) -> tuple[
        int | None, int | None, int | None
    ]:
        protocol = str(row[1] or "")
        liquidity = (
            _raw_int(row[2])
            if row[3] and protocol in ("v3", "v4")
            else None
        )
        return liquidity, _raw_int(row[4]), _raw_int(row[5])

    def _superseded_pool_inventory(
        self, conn: sqlite3.Connection, pool_ids: Sequence[str],
    ) -> dict[str, dict[tuple[int | None, int | None, int | None], int]]:
        """Inventory tuples of active rows superseded by queued canonical events."""
        superseded: dict[str, dict[tuple[int | None, int | None, int | None], int]] = {}
        for batch in _batches(list(pool_ids)):
            marks = ",".join("?" for _ in batch)
            rows = conn.execute(
                "SELECT p.pool_id,p.protocol,p.liquidity,p.liquidity_known,"
                "p.tick_lower,p.tick_upper "
                "FROM lp_accounting_positions p "
                "INDEXED BY lp_accounting_positions_active_replay "
                "CROSS JOIN lp_accounting_pending q "
                "WHERE q.position_key=p.position_key "
                f"AND p.active_episode_id IS NOT NULL AND p.pool_id IN ({marks}) "
                "AND q.cost_only=0 AND " + _QUEUED_AFTER_PUBLISHED_SQL,
                batch,
            )
            for row in rows:
                pool = superseded.setdefault(str(row[0]).lower(), {})
                position = self._pool_inventory_position(row)
                pool[position] = pool.get(position, 0) + 1
        return superseded

    @staticmethod
    def _reduce_pool_inventory(
        positions: Iterable[tuple[int | None, int | None, int | None]],
        *,
        lp_count: int,
        history_complete: bool,
        mark: Mapping[str, Any],
        metadata: Mapping[str, Any],
        history_from: int | None,
        backfill_done: bool,
        retain_inventory: bool,
        excluded: dict[tuple[int | None, int | None, int | None], int] | None = None,
        stale_positions: int = 0,
    ) -> tuple[dict[str, Any], _PoolInventory | None]:
        sqrt = _raw_int(mark.get("sqrt_price_x96"))
        mark_tick = _raw_int(mark.get("tick"))
        decimals0 = _raw_int(metadata.get("decimals0"))
        decimals1 = _raw_int(metadata.get("decimals1"))
        created = _raw_int(metadata.get("created_block"))
        retained: list[tuple[int | None, int | None, int | None]] | None = (
            [] if retain_inventory else None
        )
        open_positions = 0
        classified = 0
        active_positions = 0
        principal_known = False
        principal_total = 0.0
        principal_error = 0.0
        active_known = False
        active_total = 0.0
        active_error = 0.0
        for position in positions:
            if excluded and excluded.get(position, 0) > 0:
                # The covering scan cannot name rows; a superseded row is
                # removed by its exact inventory tuple instead.
                excluded[position] -= 1
                stale_positions += 1
                continue
            open_positions += 1
            # Stop retaining as soon as one pool exceeds the global cache budget;
            # the remaining rows still flow through this single-pass reduction.
            if retained is not None:
                if len(retained) < _POOL_INVENTORY_CACHE_POSITIONS:
                    retained.append(position)
                else:
                    retained = None
            liquidity, lower, upper = position
            active = False
            if lower is not None and upper is not None and mark_tick is not None:
                classified += 1
                active = lower <= mark_tick < upper
                if active:
                    active_positions += 1
            principal: float | None = None
            if None not in (liquidity, sqrt, lower, upper):
                try:
                    amount0, amount1 = principal_raw(
                        liquidity, sqrt, lower, upper,  # type: ignore[arg-type]
                    )
                except (TypeError, ValueError, OverflowError):
                    pass
                else:
                    principal = _token_value(
                        amount0, amount1,
                        mark.get("price0_usd"), mark.get("price1_usd"),
                        decimals0, decimals1,
                    )
            if principal is not None:
                principal_known = True
                # Keep small positions in the total without retaining a value
                # list. This matches compensated float summation in sum().
                total = principal_total + principal
                principal_error += (
                    (principal_total - total) + principal
                    if abs(principal_total) >= abs(principal)
                    else (principal - total) + principal_total
                )
                principal_total = total
                if active:
                    active_known = True
                    total = active_total + principal
                    active_error += (
                        (active_total - total) + principal
                        if abs(active_total) >= abs(principal)
                        else (principal - total) + active_total
                    )
                    active_total = total
        if math.isfinite(principal_error):
            principal_total += principal_error
        if math.isfinite(active_error):
            active_total += active_error
        inventory_complete = bool(
            created is not None
            and history_from is not None
            and history_from <= created
            and backfill_done
            and history_complete
        )
        observed = (
            principal_total
            if principal_known
            else (0.0 if not open_positions and inventory_complete else None)
        )
        if active_known:
            observed_active: float | None = active_total
        elif active_positions:
            observed_active = None
        elif classified == open_positions:
            observed_active = 0.0
        else:
            observed_active = (
                0.0 if not open_positions and inventory_complete else None
            )
        inventory = (
            _PoolInventory(
                tuple(retained), lp_count, history_complete, stale_positions,
            )
            if retained is not None
            else None
        )
        return {
            "observed_principal_usd": observed,
            "observed_active_tvl_usd": observed_active,
            "lp_count": lp_count,
            "open_positions": open_positions,
            "stale_positions": stale_positions,
            "complete_inventory": inventory_complete,
        }, inventory

    def _cache_pool_stats(
        self,
        pool_id: str,
        generation: int,
        cache_key: tuple[Any, ...],
        result: Mapping[str, Any],
        inventory: _PoolInventory | None = None,
    ) -> None:
        with self._cache_lock:
            if inventory is not None:
                prior = self._pool_inventory_cache.get(pool_id)
                # An older snapshot may finish after a newer one. Its result key
                # is safe to retain, but it must not displace newer inventory.
                if prior is None or prior[0] <= generation:
                    if prior is not None:
                        self._pool_inventory_cache.pop(pool_id)
                        self._pool_inventory_positions -= len(
                            prior[1].positions
                        )
                    size = len(inventory.positions)
                    while self._pool_inventory_cache and (
                        len(self._pool_inventory_cache)
                        >= _POOL_INVENTORY_CACHE_POOLS
                        or self._pool_inventory_positions + size
                        > _POOL_INVENTORY_CACHE_POSITIONS
                    ):
                        _, evicted = self._pool_inventory_cache.popitem(
                            last=False
                        )
                        self._pool_inventory_positions -= len(
                            evicted[1].positions
                        )
                    self._pool_inventory_cache[pool_id] = (
                        generation, inventory,
                    )
                    self._pool_inventory_positions += size
            self._pool_cache[cache_key] = dict(result)
            self._pool_cache.move_to_end(cache_key)
            while len(self._pool_cache) > _POOL_RESULT_CACHE_ENTRIES:
                self._pool_cache.popitem(last=False)

    def pool_stats(self, pool_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Return observed position principal without pretending it is full TVL."""
        requested = list(dict.fromkeys(
            str(item).lower() for item in pool_ids if item
        ))
        if not requested:
            return {}
        empty = {
            "observed_principal_usd": None,
            "observed_active_tvl_usd": None,
            "lp_count": 0,
            "open_positions": 0,
            "stale_positions": 0,
            "complete_inventory": False,
        }
        results: dict[str, dict[str, Any]] = {}
        with self.store.reader_snapshot() as conn:
            marks = ",".join("?" for _ in requested)
            generations = {pool_id: 0 for pool_id in requested}
            generations.update({
                str(row[0]).lower(): int(row[1])
                for row in conn.execute(
                    "SELECT pool_id,generation "
                    "FROM lp_accounting_pool_generations "
                    f"WHERE pool_id IN ({marks})",
                    requested,
                ).fetchall()
            })
            if not self._table_exists(conn, "lp_pool_state"):
                return {pool_id: dict(empty) for pool_id in requested}
            state_rows = _dict_rows(conn.execute(
                f"SELECT pool_id,tick,sqrt_price_x96,"
                f"price0_usd,price1_usd "
                f"FROM lp_pool_state WHERE pool_id IN ({marks})",
                requested,
            ))
            status = self._status_coverage()
            state = {
                str(row["pool_id"]).lower(): row for row in state_rows
            }
            metadata = {
                str(row["id"]).lower(): row
                for row in _dict_rows(conn.execute(
                    f"SELECT id,created_block,decimals0,decimals1 "
                    f"FROM pools WHERE id IN ({marks})",
                    requested,
                ))
            }
            history_from = _raw_int(status.get("history_from_block"))
            backfill = status.get("backfill")
            backfill_done = (
                backfill is False
                or backfill == "complete"
                or (
                    isinstance(backfill, Mapping)
                    and (
                        _flag(backfill.get("complete"))
                        or backfill.get("remaining") == 0
                    )
                )
            )
            unknown_scope = conn.execute(
                "SELECT 1 FROM lp_accounting_pending WHERE identities_ready=0 LIMIT 1"
            ).fetchone() is not None
            pending_pools = {
                str(row[0]) for row in conn.execute(
                    "SELECT DISTINCT h.pool_id FROM lp_accounting_pending_identities h "
                    "JOIN lp_accounting_pending p ON p.position_key=h.position_key "
                    f"WHERE h.kind='scope' AND h.pool_id IN ({marks})", requested,
                )
            } if backfill_done and not unknown_scope else set()
            complete_pools = (
                set(requested) - pending_pools
                if backfill_done and not unknown_scope else set()
            )
            cache_keys: dict[str, tuple[Any, ...]] = {}
            inventory_hits: dict[str, _PoolInventory] = {}
            missing_results: list[str] = []
            missing_inventory: list[str] = []
            with self._cache_lock:
                for pool_id in requested:
                    mark = state.get(pool_id, {})
                    pool = metadata.get(pool_id, {})
                    generation = generations[pool_id]
                    cache_key = (
                        generation, pool_id,
                        mark.get("tick"),
                        mark.get("sqrt_price_x96"),
                        mark.get("price0_usd"),
                        mark.get("price1_usd"),
                        pool.get("created_block"),
                        pool.get("decimals0"),
                        pool.get("decimals1"),
                        history_from,
                        pool_id in complete_pools,
                    )
                    cache_keys[pool_id] = cache_key
                    cached = self._pool_cache.get(cache_key)
                    if cached is not None:
                        results[pool_id] = dict(cached)
                        self._pool_cache.move_to_end(cache_key)
                        continue
                    missing_results.append(pool_id)
                    inventory_entry = self._pool_inventory_cache.get(pool_id)
                    if (
                        inventory_entry is not None
                        and inventory_entry[0] == generation
                    ):
                        inventory_hits[pool_id] = inventory_entry[1]
                        self._pool_inventory_cache.move_to_end(pool_id)
                    else:
                        missing_inventory.append(pool_id)
            for pool_id in missing_results:
                inventory = inventory_hits.get(pool_id)
                if inventory is None:
                    continue
                result, _ = self._reduce_pool_inventory(
                    inventory.positions,
                    lp_count=inventory.lp_count,
                    history_complete=inventory.history_complete,
                    mark=state.get(pool_id, {}),
                    metadata=metadata.get(pool_id, {}),
                    history_from=history_from,
                    backfill_done=pool_id in complete_pools,
                    retain_inventory=False,
                    stale_positions=inventory.stale_positions,
                )
                results[pool_id] = result
                self._cache_pool_stats(
                    pool_id, generations[pool_id],
                    cache_keys[pool_id], result,
                )
            if missing_inventory:
                position_marks = ",".join("?" for _ in missing_inventory)
                summaries = {
                    str(row["pool_id"]).lower(): (
                        int(row["lp_count"] or 0),
                        bool(row["history_complete"]),
                    )
                    for row in _dict_rows(conn.execute(
                        f"SELECT pool_id,"
                        f"COUNT(DISTINCT CASE "
                        f"WHEN owner IS NOT NULL AND owner<>'' THEN owner "
                        f"WHEN custody IS NOT NULL AND custody<>'' THEN custody "
                        f"END) AS lp_count,"
                        f"MIN(history_complete) AS history_complete "
                        f"FROM lp_accounting_positions "
                        f"INDEXED BY lp_accounting_positions_active_inventory "
                        f"WHERE pool_id IN ({position_marks}) "
                        f"AND active_episode_id IS NOT NULL GROUP BY pool_id",
                        missing_inventory,
                    ))
                }
                superseded = self._superseded_pool_inventory(
                    conn, missing_inventory,
                )
                position_rows = conn.execute(
                    f"SELECT pool_id,protocol,liquidity,liquidity_known,"
                    f"tick_lower,tick_upper FROM lp_accounting_positions "
                    f"INDEXED BY lp_accounting_positions_active_inventory "
                    f"WHERE pool_id IN ({position_marks}) "
                    f"AND active_episode_id IS NOT NULL ORDER BY pool_id",
                    missing_inventory,
                )
                evaluated: set[str] = set()
                for raw_pool_id, group in groupby(
                    position_rows, key=lambda row: str(row[0]).lower(),
                ):
                    pool_id = str(raw_pool_id)
                    lp_count, history_complete = summaries.get(
                        pool_id, (0, True),
                    )
                    result, inventory = self._reduce_pool_inventory(
                        (
                            self._pool_inventory_position(row)
                            for row in group
                        ),
                        lp_count=lp_count,
                        history_complete=history_complete,
                        mark=state.get(pool_id, {}),
                        metadata=metadata.get(pool_id, {}),
                        history_from=history_from,
                        backfill_done=pool_id in complete_pools,
                        retain_inventory=True,
                        excluded=superseded.get(pool_id),
                    )
                    evaluated.add(pool_id)
                    results[pool_id] = result
                    self._cache_pool_stats(
                        pool_id, generations[pool_id],
                        cache_keys[pool_id], result, inventory,
                    )
                for pool_id in missing_inventory:
                    if pool_id in evaluated:
                        continue
                    result, inventory = self._reduce_pool_inventory(
                        (),
                        lp_count=0,
                        history_complete=True,
                        mark=state.get(pool_id, {}),
                        metadata=metadata.get(pool_id, {}),
                        history_from=history_from,
                        backfill_done=pool_id in complete_pools,
                        retain_inventory=True,
                    )
                    results[pool_id] = result
                    self._cache_pool_stats(
                        pool_id, generations[pool_id],
                        cache_keys[pool_id], result, inventory,
                    )
        return {
            pool_id: results.get(pool_id, dict(empty))
            for pool_id in requested
        }


def _json_list(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item) for item in value]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return []
        if isinstance(parsed, list):
            return [str(item) for item in parsed]
    return []
