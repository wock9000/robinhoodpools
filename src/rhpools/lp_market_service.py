"""USDG-quoted, materialized LP market read model. No RPC in request handlers.

Pool trading fees are estimates from swap input and the observed fee, not an
LP's realized earnings. Complete position cashflows belong to AccountBook.
"""
from __future__ import annotations

import heapq
import json
import math
import sqlite3
import threading
import time
import traceback
from collections import OrderedDict
from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .lp_chain import NATIVE, UNISWAP_V3_FACTORY, USDG, WETH, WETH_USDG_POOL
from .lp_market_store import MarketStoreError, _insert_rows
from .lp_stocks import anchor_expiry, is_tokenized_stock, open_seconds
from .workbench_market import _price_from_sqrt

WINDOWS = {"1h": 3600, "24h": 86400, "7d": 604800, "30d": 2592000, "all": None}
WINDOW_CACHE_TTL = {window: 1.0 for window in WINDOWS}
PRICING_BASIS = "USDG quote (1 USDG = 1 quote dollar); not a fiat oracle"
PRICE_PROJECTION_VERSION = 1
BUCKET_FIELDS = (
    "events", "swaps", "adds", "removes", "collects", "volume_usd", "fees_usd",
    "deposit_usd", "withdrawal_usd", "priced_swaps", "priced_fees", "priced_flows", "flows",
)
_SUM_FIELDS = ",".join(f"SUM({name}) AS {name}" for name in BUCKET_FIELDS)
_BUCKET_JSON_FIELDS = ",".join(
    f"json(printf('%!.17g',COALESCE({name},0)))"
    for name in BUCKET_FIELDS
)
_BUCKET_INDEX = {name: index for index, name in enumerate(BUCKET_FIELDS)}
_BUCKET_EVENT_SUMS = (
    "COUNT(*) AS events,SUM(e.kind='swap') AS swaps,"
    "SUM(e.kind='add') AS adds,SUM(e.kind='remove') AS removes,"
    "SUM(e.kind='collect') AS collects,"
    "SUM(CASE WHEN e.kind='swap' THEN e.volume_usd ELSE 0 END) AS volume_usd,"
    "SUM(CASE WHEN e.kind='swap' THEN e.fees_usd ELSE 0 END) AS fees_usd,"
    "SUM(e.deposit_usd) AS deposit_usd,SUM(e.withdrawal_usd) AS withdrawal_usd,"
    "SUM(e.kind='swap' AND e.volume_usd IS NOT NULL) AS priced_swaps,"
    "SUM(e.kind='swap' AND e.fees_usd IS NOT NULL) AS priced_fees,"
    "SUM((e.kind IN ('add','remove','collect') OR "
    "(e.kind='checkpoint' AND e.position_key IS NOT NULL)) "
    "AND e.deposit_usd IS NOT NULL AND e.withdrawal_usd IS NOT NULL) "
    "AS priced_flows,"
    "SUM(e.kind IN ('add','remove','collect') OR "
    "(e.kind='checkpoint' AND e.position_key IS NOT NULL)) AS flows,"
    "MAX(e.block_number) AS max_block "
)


@dataclass
class _BucketFrame:
    epoch: int
    revision: int
    events_revision: int
    start: int
    end: int
    start_minute: int
    end_minute: int
    coverage: dict[str, Any]
    as_of: float
    aggregates: dict[str, tuple[Any, ...]]
    totals: tuple[Any, ...]
    rankings: OrderedDict[
        tuple[Any, ...], tuple[int, tuple[tuple[str, Any], ...]]
    ] = field(default_factory=OrderedDict)

_MISSING = object()
# Owner projections scan a month of episodes; the request path serves the last
# completed envelope, so the materialization keeps its snapshot until a
# checkpoint drain evicts it rather than dying at the shared 15 s reader cap.
_OWNER_SNAPSHOT_SECONDS = 900.0
_WARM_PAUSE_SECONDS = 3.0
_WARM_IDLE_SECONDS = 5.0
_WARM_ACCOUNTING_LATENCY_LIMIT_SECONDS = 30.0
# A restart under disk contention can need longer than one request's read
# deadline to build the terminal's first views; build them once, patiently.
_STARTUP_WARM_READ_SECONDS = 120.0
_STARTUP_WARM_BUDGET_SECONDS = 900.0
# Synchronous catalog restore in __init__ blocks HTTP and every maintenance
# thread; a multi-hundred-GiB pools table finishes on the metadata lane.
_STORED_POOL_RESTORE_SECONDS = 5.0
_BUCKET_INCREMENTAL_POOL_LIMIT = 8_192
_BUCKET_INDEXED_POOL_LIMIT = 1_024
# Hour and day totals of pruned minutes are recomputed from canonical events by
# a background lane rather than inside the writer transaction that changed
# them: one busy pool-day is a long indexed scan of a cold events table, and the
# writer is shared with live ingestion. A queued key waits until writers have
# left it alone for the settle interval, so a day being backfilled or enriched
# is recomputed once rather than once per batch.
ROLLUP_RESTORE_BATCH = 64
ROLLUP_RESTORE_SETTLE_SECONDS = 60.0
# A key touched continuously is still restored once it has waited this long.
ROLLUP_RESTORE_MAX_DEFER_SECONDS = 900.0
# One reader snapshot covers one hour of one pool, never a whole day.
_ROLLUP_RESTORE_SNAPSHOT_SECONDS = 120.0
_WARM_WINDOWS = ("24h", "1h", "7d", "30d", "all")
# Warm the terminal's default 24h view first, then the alternate windows.
_WARM_KEYS: tuple[tuple[str, dict[str, Any]], ...] = (
    *(("overview", {"window": window}) for window in _WARM_WINDOWS),
    *(
        (
            "pools",
            {"window": window, "sort": sort, "order": "desc", "limit": 100, "offset": 0},
        )
        for sort in ("fees", "flow", "created") for window in _WARM_WINDOWS
    ),
    *(
        (
            "owners",
            {
                "window": window, "owner_sort": "activity", "owner_limit": 200,
                "identity_scope": "wallets",
            },
        )
        for window in _WARM_WINDOWS
    ),
    (
        "dislocations",
        {
            "min_bps": 25, "min_depth_usd": 100, "max_age_s": 3600,
            "max_stale_s": 86_400, "sort": "net", "limit": 100,
        },
    ),
)
# A pool swept to a tick limit reports the boundary sqrt price (MIN/MAX_SQRT_RATIO
# plus the one-unit step a limit swap lands on). That is empty-pool geometry,
# not a market, even when a later same-block add covers the limit tick.
_MIN_TRADEABLE_SQRT = 4295128740
_MAX_TRADEABLE_SQRT = 1461446703485210103287273052203988822378723970341


def _tradeable_sqrt(sqrt):
    return sqrt is not None and _MIN_TRADEABLE_SQRT < int(sqrt) < _MAX_TRADEABLE_SQRT


# Anchor marks were already capped here; a direct-pool spot or cross-derived
# price past it is thin-pool geometry (one dust swap in an emptied range), not
# a dollar mark, and falls back to the anchor like an empty pool would.
_MAX_TOKEN_USD = 1e9


def _plausible_usd(price):
    return price if price is not None and 0 < price <= _MAX_TOKEN_USD else None


# A USDG pool sets a token's dollar mark only with at least this much USDG
# within 2% of its price (the smaller of the in-range depth and the pool's
# USDG balance), and only while it is the token's deepest anchor pool. Dust
# side pools and narrow-range seeding cannot move the app-wide mark.
MIN_ANCHOR_DEPTH_USD = 1_000.0
_ANCHOR_BAND = math.sqrt(1.02)
_ANCHOR_MAX_AGE_S = 300


def _anchor_fresh(token, mark_timestamp, event_timestamp):
    """Anchors expire after 300 s; a stock's only count open-market seconds."""
    age = int(event_timestamp) - int(mark_timestamp)
    if age < 0:
        return False
    if is_tokenized_stock(token):
        age = open_seconds(int(mark_timestamp), int(event_timestamp))
    return age <= _ANCHOR_MAX_AGE_S


def _usdg_depth(pool, liquidity, sqrt):
    """USDG that moves a V3 USDG pool's price 2% at constant in-range liquidity."""
    if not liquidity or not _tradeable_sqrt(sqrt):
        return None
    root = int(sqrt) / 2**96
    if pool["token1"] == USDG:
        raw, decimals = int(liquidity) * root * (_ANCHOR_BAND - 1), pool["decimals1"]
    else:
        raw, decimals = int(liquidity) / root * (1 - 1 / _ANCHOR_BAND), pool["decimals0"]
    return raw / 10 ** int(decimals)


def _batches(values, size=500):
    for start in range(0, len(values), size):
        yield values[start:start + size]



def _data(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (ValueError, TypeError, OverflowError):
        return None


def _units(raw: Any, decimals: Any) -> float | None:
    if raw is None or decimals is None:
        return None
    try:
        return _number(int(raw) / 10 ** int(decimals))
    except (ValueError, TypeError, OverflowError, ZeroDivisionError):
        return None


def _value(raw: Any, decimals: Any, price: float | None) -> float | None:
    if raw is not None and int(raw) == 0:
        return 0.0
    amount = _units(raw, decimals)
    return _number(amount * price) if amount is not None and price is not None else None


def _basket(raw0, raw1, pool, price0, price1):
    value0 = _value(raw0, pool.get("decimals0"), price0)
    value1 = _value(raw1, pool.get("decimals1"), price1)
    return value0 + value1 if value0 is not None and value1 is not None else None


def _v2_sample_ratio(pool, extra):
    """Token1-per-token0 ratio a V2 reserve sample records for its reserves."""
    reserve0 = _units(extra["reserve0"], pool["decimals0"])
    reserve1 = _units(extra["reserve1"], pool["decimals1"])
    return _number(reserve1 / reserve0) if reserve0 and reserve1 is not None else None


def _sqrt_sample_ratio(pool, kind, sqrt):
    """Token1-per-token0 ratio a price sample records for a sqrtPriceX96."""
    # An initialize price nobody has traded against is geometry, not
    # a mark: launchpad templates created 100+ pools at 60k USDG per
    # token and their single-sided seeds valued at 5.5T USD each.
    # State keeps the sqrt; the sample and state price stay None
    # until the first swap.
    if kind == "create":
        return None
    return _price_from_sqrt(int(sqrt), pool["decimals0"], pool["decimals1"])


def _static_pool_fee(pool):
    try:
        fee = int(pool.get("fee_ppm")) if pool.get("fee_ppm") is not None else None
    except (TypeError, ValueError):
        return None, "unavailable"
    if fee is None:
        return None, "dynamic_or_unavailable"
    if str(pool.get("protocol") or "").lower() == "v4" and fee & 0x800000:
        return None, "dynamic_fee_flag_not_a_rate"
    if not 0 <= fee <= 1_000_000:
        return None, "invalid_or_unavailable"
    return fee, "verified_static_pool_fee"


def _swap_inputs(event, pool, extra):
    raw0, raw1 = int(event.get("amount0") or 0), int(event.get("amount1") or 0)
    protocol = str(event.get("protocol") or pool.get("protocol") or "").lower()
    if protocol == "v4":
        input0, input1 = max(0, -raw0), max(0, -raw1)
    else:
        input0, input1 = max(0, raw0), max(0, raw1)
    if "input0" in extra and "input1" in extra:
        input0, input1 = int(extra["input0"]), int(extra["input1"])
    return input0, input1


def _value_fees(event, pool, price0, price1, extra):
    """Value only attributable event fees; transaction settlement is never a fee."""
    event["fees_usd"] = None
    kind = str(event.get("kind") or "")
    protocol = str(event.get("protocol") or pool.get("protocol") or "").lower()
    if kind == "swap":
        input0, input1 = _swap_inputs(event, pool, extra)
        fee = event.get("fee_ppm")
        if fee is None and protocol != "v4":
            fee = pool.get("fee_ppm")
        try:
            fee = int(fee) if fee is not None else None
        except (TypeError, ValueError):
            fee = None
        if fee is not None and 0 <= fee <= 1_000_000:
            input_value = _basket(input0, input1, pool, price0, price1)
            if input_value is not None:
                event["fees_usd"] = input_value * fee / 1_000_000
                extra["fees_scope"] = "gross_swap"
                extra["fees_qualification"] = (
                    "observed_input_delta_x_event_fee"
                    if event.get("fee_ppm") is not None
                    else "observed_input_delta_x_verified_pool_fee"
                )
                extra["fees_basis"] = (
                    "gross swap-input fee estimate; protocol and hook cuts not deducted"
                )
        elif fee is None:
            extra["fees_qualification"] = "swap_fee_unavailable"
        else:
            extra["fees_qualification"] = "swap_fee_out_of_range"

    fee0, fee1 = event.get("fee_amount0"), event.get("fee_amount1")
    exact_position = (
        fee0 is not None and fee1 is not None
        and event.get("position_key") is not None
        and extra.get("fees_accrued_exact") is True
    )
    exact_pool_event = (
        fee0 is not None and fee1 is not None
        and (
            kind == "donate"
            or event.get("accounting_basis") == "flash_paid_exact_fee_and_overpayment"
        )
    )
    if exact_position or exact_pool_event:
        event["fees_usd"] = _basket(fee0, fee1, pool, price0, price1)
        if exact_position:
            extra["fees_scope"] = "position_event"
            extra["fees_qualification"] = (
                "observed_signed_position_fee_delta"
            )
            extra.setdefault(
                "fees_basis",
                "exact position fee delta; V4 value may include donated fees",
            )
        else:
            extra["fees_scope"] = "pool_event_unallocated"
            extra["fees_qualification"] = "observed_signed_pool_fee_amounts"
            extra.setdefault("fees_basis", "exact pool fee event; not position earnings")
    elif kind in {"add", "remove", "collect"}:
        extra.setdefault(
            "fees_qualification",
            "unavailable_without_position_fee_attribution",
        )

    for key in ("fees_scope", "fees_qualification", "fees_basis"):
        if extra.get(key) is not None:
            event[key] = extra[key]
    return event["fees_usd"]


def _order(event):
    return (int(event["block_number"]), int(event["tx_index"]), int(event["log_index"]))


class PriceProjection:
    """Block-ordered marks and minute/hour buckets, committed with canonical logs."""

    def __init__(self, store):
        self.store = store
        fields = ",".join(f"{name} REAL NOT NULL DEFAULT 0" for name in BUCKET_FIELDS)
        window_columns = ",".join(BUCKET_FIELDS)
        schema = f"""
        CREATE TABLE IF NOT EXISTS lp_pool_state (
            pool_id TEXT PRIMARY KEY, block_number INTEGER NOT NULL, tx_index INTEGER NOT NULL,
            log_index INTEGER NOT NULL, timestamp INTEGER NOT NULL, sqrt_price_x96 TEXT,
            tick INTEGER, liquidity TEXT, price0_usd REAL, price1_usd REAL, price REAL,
            fee_ppm INTEGER, pricing_basis TEXT
        );
        CREATE TABLE IF NOT EXISTS lp_price_samples (
            event_id INTEGER PRIMARY KEY, pool_id TEXT NOT NULL, block_number INTEGER NOT NULL,
            tx_index INTEGER NOT NULL, log_index INTEGER NOT NULL, timestamp INTEGER NOT NULL,
            sqrt_price_x96 TEXT NOT NULL, price REAL, price0_usd REAL, price1_usd REAL
        );
        CREATE INDEX IF NOT EXISTS lp_samples_order ON lp_price_samples
            (pool_id,block_number,tx_index,log_index);
        CREATE TABLE IF NOT EXISTS lp_v2_reserve_samples (
            event_id INTEGER PRIMARY KEY,pool_id TEXT NOT NULL,block_number INTEGER NOT NULL,
            tx_index INTEGER NOT NULL,log_index INTEGER NOT NULL,timestamp INTEGER NOT NULL,
            reserve0 TEXT NOT NULL,reserve1 TEXT NOT NULL,price REAL
        );
        CREATE INDEX IF NOT EXISTS lp_v2_samples_order ON lp_v2_reserve_samples
            (pool_id,block_number,tx_index,log_index);
        CREATE INDEX IF NOT EXISTS lp_state_order ON lp_pool_state(block_number,tx_index,log_index);
        CREATE TABLE IF NOT EXISTS lp_price_marks (
            token TEXT NOT NULL,event_id INTEGER NOT NULL,pool_id TEXT NOT NULL,
            block_number INTEGER NOT NULL,tx_index INTEGER NOT NULL,log_index INTEGER NOT NULL,
            timestamp INTEGER NOT NULL,price_usd REAL NOT NULL,basis TEXT NOT NULL,
            PRIMARY KEY(token,event_id)
        );
        CREATE INDEX IF NOT EXISTS lp_marks_order ON lp_price_marks
            (token,block_number,tx_index,log_index);
        CREATE TABLE IF NOT EXISTS lp_pool_buckets (
            resolution INTEGER NOT NULL,bucket INTEGER NOT NULL,pool_id TEXT NOT NULL,
            {fields},max_block INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(resolution,bucket,pool_id)
        );
        CREATE INDEX IF NOT EXISTS lp_buckets_pool ON lp_pool_buckets(pool_id,resolution,bucket);
        CREATE INDEX IF NOT EXISTS lp_buckets_hour_window ON lp_pool_buckets
            (resolution,bucket,pool_id,{window_columns}) WHERE resolution=3600;
        CREATE INDEX IF NOT EXISTS lp_buckets_day_window ON lp_pool_buckets
            (resolution,bucket,pool_id,{window_columns}) WHERE resolution=86400;
        CREATE INDEX IF NOT EXISTS lp_events_time ON events(timestamp,block_number,tx_index,log_index);
        CREATE INDEX IF NOT EXISTS lp_pools_pair ON pools(token0,token1);
        CREATE INDEX IF NOT EXISTS lp_events_pool_order ON events(pool_id,block_number,tx_index,log_index);
        CREATE TABLE IF NOT EXISTS lp_bucket_restore (
            resolution INTEGER NOT NULL,bucket INTEGER NOT NULL,pool_id TEXT NOT NULL,
            generation INTEGER NOT NULL,dirty_at REAL NOT NULL,first_dirty_at REAL,
            PRIMARY KEY(resolution,bucket,pool_id)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS lp_bucket_restore_due ON lp_bucket_restore(dirty_at);
        """
        with store.transaction() as conn:
            for statement in schema.split(";"):
                if statement.strip():
                    conn.execute(statement)
            # Instant on the small queue table; earlier builds lacked the column.
            if "first_dirty_at" not in {
                row[1] for row in conn.execute("PRAGMA table_info(lp_bucket_restore)")
            }:
                conn.execute("ALTER TABLE lp_bucket_restore ADD COLUMN first_dirty_at REAL")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS lp_bucket_restore_overdue "
                "ON lp_bucket_restore(first_dirty_at)"
            )
            # Any write to an hour or day row invalidates a restore computed
            # from an older snapshot of that key (see restore_pending_rollups).
            for operation, row in (("INSERT", "NEW"), ("UPDATE", "NEW"), ("DELETE", "OLD")):
                conn.execute(
                    f"CREATE TRIGGER IF NOT EXISTS lp_bucket_restore_{operation.lower()} "
                    f"AFTER {operation} ON lp_pool_buckets WHEN {row}.resolution<>60 BEGIN "
                    "UPDATE lp_bucket_restore SET generation=generation+1 "
                    f"WHERE resolution={row}.resolution AND bucket={row}.bucket "
                    f"AND pool_id={row}.pool_id; END"
                )
            if int(store._metadata(conn, "price_projection_version", 0)) < PRICE_PROJECTION_VERSION:
                zero_depth = (
                    "p.protocol IN ('v3','v4') AND (p.token0=? OR p.token1=?) AND "
                    "CAST(COALESCE(e.liquidity,"
                    "json_extract(e.data,'$.pool_state_before.liquidity'),0) AS INTEGER)<=0"
                )
                queued = conn.execute(
                    "INSERT OR IGNORE INTO pending_reprojection"
                    "(event_id,block_number,tx_index,log_index) "
                    "SELECT e.id,e.block_number,e.tx_index,e.log_index "
                    "FROM events e JOIN pools p ON p.id=e.pool_id "
                    f"WHERE {zero_depth}",
                    (USDG, USDG),
                ).rowcount
                if queued:
                    store._bump(conn, "pending_reprojection", queued)
                store._set_metadata(
                    conn, "price_projection_version", PRICE_PROJECTION_VERSION,
                )
            if int(store._metadata(conn, "day_buckets_backfilled", 0)) < 1:
                columns = ",".join(BUCKET_FIELDS)
                conn.execute(
                    "INSERT OR REPLACE INTO lp_pool_buckets"
                    f"(resolution,bucket,pool_id,{columns},max_block) "
                    "SELECT 86400,bucket/86400*86400,pool_id,"
                    + ",".join(f"SUM({name})" for name in BUCKET_FIELDS)
                    + ",MAX(max_block) FROM lp_pool_buckets "
                    "WHERE resolution=3600 GROUP BY bucket/86400,pool_id"
                )
                store._set_metadata(conn, "day_buckets_backfilled", 1)
        store.register_projection(
            self.apply, self.rollback, persists_events=True,
        )

    @staticmethod
    def _anchor(conn, token, event, heads=None):
        if token == USDG:
            return 1.0
        if token == NATIVE:
            token = WETH
        if heads is not None and token in heads:
            head = heads[token]
            if head is None or _order(event) > _order(head):
                if head is not None and _anchor_fresh(
                    token, head["timestamp"], event["timestamp"],
                ):
                    return head["price_usd"]
                return None
        row = conn.execute(
            "SELECT price_usd,timestamp FROM lp_price_marks WHERE token=? AND "
            "(block_number,tx_index,log_index)<=(?,?,?) ORDER BY block_number DESC,"
            "tx_index DESC,log_index DESC LIMIT 1", (token, *_order(event)),
        ).fetchone()
        if row is not None and _anchor_fresh(token, row["timestamp"], event["timestamp"]):
            return row["price_usd"]
        return None

    def _quote(self, conn, pool, event, ratio, heads=None):
        token0, token1 = pool["token0"], pool["token1"]
        basis = "at-or-before USDG anchor (max age 300s)"
        if USDG in (token0, token1):
            other = token1 if token0 == USDG else token0
            spot = _plausible_usd(
                _number(1.0 / ratio) if token0 == USDG else ratio,
            ) if ratio else None
            price = spot if spot is not None else self._anchor(conn, other, event, heads)
            if spot is not None:
                basis = "direct USDG pool spot"
            return (1.0, price, basis) if token0 == USDG else (price, 1.0, basis)
        price0 = self._anchor(conn, token0, event, heads)
        price1 = self._anchor(conn, token1, event, heads)
        if ratio and price0 is not None and price1 is None:
            price1 = _plausible_usd(_number(price0 / ratio))
        elif ratio and price1 is not None and price0 is None:
            price0 = _plausible_usd(_number(price1 * ratio))
        return price0, price1, basis

    @staticmethod
    def _anchor_token(pool):
        if pool["protocol"] != "v3" or USDG not in (pool["token0"], pool["token1"]):
            return None
        if pool.get("factory") != UNISWAP_V3_FACTORY and pool["id"] != WETH_USDG_POOL:
            return None
        token = pool["token1"] if pool["token0"] == USDG else pool["token0"]
        return None if token == WETH and pool["id"] != WETH_USDG_POOL else token

    @classmethod
    def _anchor_depth(cls, conn, pool, liquidity, sqrt, block_number):
        depth = _usdg_depth(pool, liquidity, sqrt)
        if depth is None:
            return None
        balance = conn.execute(
            "SELECT balance0,balance1 FROM pool_balances INDEXED BY pool_balances_latest_idx "
            "WHERE pool_id=? AND block_number<=? ORDER BY block_number DESC LIMIT 1",
            (pool["id"], int(block_number)),
        ).fetchone()
        if balance is None:
            return None
        side = 0 if pool["token0"] == USDG else 1
        held = int(balance[side]) / 10 ** int(pool[f"decimals{side}"])
        return min(depth, held)

    @classmethod
    def _anchor_source(cls, conn, pool, token, event, liquidity, sqrt):
        """True when this pool may set ``token``'s dollar mark at ``event``."""
        if pool["id"] == WETH_USDG_POOL:
            return True
        block = int(event["block_number"])
        depth = cls._anchor_depth(conn, pool, liquidity, sqrt, block)
        if depth is None or depth < MIN_ANCHOR_DEPTH_USD:
            return False
        siblings = conn.execute(
            "SELECT p.*,s.liquidity AS state_liquidity,s.sqrt_price_x96 AS state_sqrt "
            "FROM pools p JOIN lp_pool_state s ON s.pool_id=p.id "
            "WHERE p.protocol='v3' AND p.id<>? AND "
            "((p.token0=? AND p.token1=?) OR (p.token0=? AND p.token1=?))",
            (pool["id"], USDG, token, token, USDG),
        ).fetchall()
        for row in siblings:
            sibling = dict(row)
            if cls._anchor_token(sibling) != token:
                continue
            other = cls._anchor_depth(
                conn, sibling, sibling["state_liquidity"], sibling["state_sqrt"], block,
            )
            if other is not None and other > depth:
                return False
        return True

    @staticmethod
    def _sample_prune_block(conn):
        row = conn.execute(
            "SELECT value FROM metadata WHERE key='sample_prune_block'"
        ).fetchone()
        return int(json.loads(row[0])) if row is not None else 0

    @staticmethod
    def _sample_event(conn, pool, order, *, after):
        """Nearest canonical event a sample of this pool was projected from.

        Returns ``(row, reserves)``; ``reserves`` is the V2 reserve mapping, or
        ``None`` for a sqrtPriceX96 sample. ``(None, None)`` when there is none.
        """
        v2 = pool["protocol"] == "v2"
        direction = "" if after else " DESC"
        rows = conn.execute(
            "SELECT block_number,tx_index,log_index,timestamp,kind,sqrt_price_x96"
            + (",data" if v2 else "")
            + " FROM events INDEXED BY lp_events_pool_order WHERE pool_id=? AND "
            f"(block_number,tx_index,log_index){'>' if after else '<='}(?,?,?)"
            + ("" if v2 else " AND sqrt_price_x96 IS NOT NULL")
            + f" ORDER BY block_number{direction},tx_index{direction},log_index{direction}",
            (pool["id"], *order),
        )
        try:
            for row in rows:
                if not v2:
                    return row, None
                extra = _data(row["data"])
                if extra.get("reserve0") is not None and extra.get("reserve1") is not None:
                    return row, extra
        finally:
            rows.close()
        return None, None

    def sample_at_or_before(self, conn, pool, order):
        """Return the price (or V2 reserve) sample a pool had at ``order``.

        Retention keeps every sample from ``sample_prune_block`` on plus each
        pool's first sample and its newest one below that block, so the table
        answers any lookup at or above it exactly. Older lookups rebuild the
        sample from the canonical event it was projected from.
        """
        if order[0] >= self._sample_prune_block(conn):
            if pool["protocol"] == "v2":
                return conn.execute(
                    "SELECT reserve0,reserve1,price,timestamp FROM lp_v2_reserve_samples "
                    "WHERE pool_id=? AND (block_number,tx_index,log_index)<=(?,?,?) "
                    "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1",
                    (pool["id"], *order),
                ).fetchone()
            return conn.execute(
                "SELECT sqrt_price_x96,price,timestamp FROM lp_price_samples "
                "WHERE pool_id=? AND (block_number,tx_index,log_index)<=(?,?,?) "
                "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1",
                (pool["id"], *order),
            ).fetchone()
        row, extra = self._sample_event(conn, pool, order, after=False)
        if row is None:
            return None
        if extra is not None:
            return {
                "reserve0": extra["reserve0"], "reserve1": extra["reserve1"],
                "price": _v2_sample_ratio(pool, extra), "timestamp": row["timestamp"],
            }
        return {
            "sqrt_price_x96": row["sqrt_price_x96"],
            "price": _sqrt_sample_ratio(pool, row["kind"], row["sqrt_price_x96"]),
            "timestamp": row["timestamp"],
        }

    def _sample_after(self, conn, pool, order):
        """Order of the first price (or V2 reserve) sample after ``order``."""
        if order[0] >= self._sample_prune_block(conn):
            table = "lp_v2_reserve_samples" if pool["protocol"] == "v2" else "lp_price_samples"
            row = conn.execute(
                f"SELECT block_number,tx_index,log_index FROM {table} WHERE pool_id=? AND "
                "(block_number,tx_index,log_index)>(?,?,?) "
                "ORDER BY block_number,tx_index,log_index LIMIT 1",
                (pool["id"], *order),
            ).fetchone()
            return tuple(row) if row is not None else None
        row, _extra = self._sample_event(conn, pool, order, after=True)
        return _order(row) if row is not None else None

    @staticmethod
    def _active_liquidity(conn, pool, event, pool_state=_MISSING):
        if pool["protocol"] not in {"v3", "v4"}:
            return None
        if event.get("liquidity") is not None:
            return int(event["liquidity"])
        order = _order(event)
        if pool_state is _MISSING:
            old = conn.execute(
                "SELECT block_number,tx_index,log_index,tick,liquidity "
                "FROM lp_pool_state WHERE pool_id=? AND "
                "(block_number,tx_index,log_index)<=(?,?,?)",
                (pool["id"], *order),
            ).fetchone()
        else:
            old = pool_state
            if old is not None and (
                int(old["block_number"]), int(old["tx_index"]), int(old["log_index"])
            ) > order:
                old = None
        old_order = (
            (old["block_number"], old["tx_index"], old["log_index"])
            if old is not None else None
        )
        if old_order == order and old["liquidity"] is not None:
            return int(old["liquidity"])
        before = _data(event.get("data")).get("pool_state_before") or {}
        pinned = before.get("pinned_block")
        if pinned is not None:
            # pool_state_before is a block-(N-1) view. State from an earlier
            # log in this block already reflects that block's swaps; trusting
            # the pinned view priced removes after a full drain at the
            # pre-drain depth and the post-drain (floor) price. Live
            # projection sees that state in lp_pool_state; reprojection, whose
            # lp_pool_state has moved on, reads it back from the swap itself.
            newer = old if (
                old is not None and int(old["block_number"]) > int(pinned)
            ) else conn.execute(
                "SELECT tick,liquidity FROM events INDEXED BY lp_events_pool_order "
                "WHERE pool_id=? AND block_number>? AND "
                "(block_number,tx_index,log_index)<=(?,?,?) AND liquidity IS NOT NULL "
                "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1",
                (pool["id"], int(pinned), *order),
            ).fetchone()
            if newer is not None:
                before = {"liquidity": newer["liquidity"], "tick": newer["tick"]}
        liquidity = before.get("liquidity")
        if liquidity is None and old is not None:
            liquidity = old["liquidity"]
        if liquidity is None:
            return None
        tick = event.get("tick")
        if tick is None:
            tick = before.get("tick")
        if tick is None and old is not None:
            tick = old["tick"]
        if (
            tick is not None
            and event.get("liquidity_delta") is not None
            and event.get("tick_lower") is not None
            and event.get("tick_upper") is not None
            and int(event["tick_lower"]) <= int(tick) < int(event["tick_upper"])
            and (old_order is None or order > old_order)
        ):
            liquidity = max(0, int(liquidity) + int(event["liquidity_delta"]))
        return int(liquidity)

    def _price(
        self, conn, pool, event, *, persist=True, persist_event=True,
        pool_state=_MISSING, old_anchor=_MISSING, anchor_heads=None,
        sample_rows=None, reserve_rows=None, mark_rows=None,
    ):
        extra = dict(_data(event.get("data")))
        sqrt = event.get("sqrt_price_x96")
        ratio = None
        valuation_ratio = None
        if pool["protocol"] == "v2":
            if extra.get("reserve0") is not None and extra.get("reserve1") is not None:
                ratio = _v2_sample_ratio(pool, extra)
                if int(extra["reserve0"]) > 0 and int(extra["reserve1"]) > 0:
                    valuation_ratio = ratio
                if persist:
                    reserve_row = (
                        event["id"], pool["id"], *_order(event), event["timestamp"],
                        extra["reserve0"], extra["reserve1"], ratio,
                    )
                    if reserve_rows is None:
                        conn.execute(
                            "INSERT OR REPLACE INTO lp_v2_reserve_samples "
                            "VALUES(?,?,?,?,?,?,?,?,?)",
                            reserve_row,
                        )
                    else:
                        reserve_rows.append(reserve_row)
            else:
                cached = pool_state if (
                    pool_state is not _MISSING
                    and pool_state is not None
                    and _order(pool_state) <= _order(event)
                    and pool_state.get("price") is not None
                ) else None
                sample = cached or self.sample_at_or_before(conn, pool, _order(event))
                if sample is not None:
                    ratio = sample["price"]
                    if cached is not None or (
                        int(sample["reserve0"]) > 0 and int(sample["reserve1"]) > 0
                    ):
                        valuation_ratio = ratio
        elif sqrt is not None:
            ratio = _sqrt_sample_ratio(pool, event["kind"], sqrt)
        else:
            cached = pool_state if (
                pool_state is not _MISSING
                and pool_state is not None
                and _order(pool_state) <= _order(event)
                and pool_state.get("sqrt_price_x96") is not None
            ) else None
            sample = cached or self.sample_at_or_before(conn, pool, _order(event))
            sample_is_current = sample is not None and (
                persist or 0 <= int(event["timestamp"]) - int(sample["timestamp"]) <= 300
            )
            if sample_is_current:
                sqrt, ratio = sample["sqrt_price_x96"], sample["price"]
            else:
                before = extra.get("pool_state_before") or {}
                sqrt = before.get("sqrt_price_x96") or before.get("sqrt")
                if sqrt:
                    ratio = _price_from_sqrt(int(sqrt), pool["decimals0"], pool["decimals1"])
        if pool["protocol"] in {"v3", "v4"}:
            active_liquidity = self._active_liquidity(
                conn, pool, event, pool_state,
            )
            if (
                active_liquidity is not None and active_liquidity > 0
                and _tradeable_sqrt(sqrt)
            ):
                valuation_ratio = ratio
        anchor_token = (
            self._anchor_token(pool)
            if event.get("sqrt_price_x96") is not None else None
        )
        if (
            persist and anchor_token is not None
            and (old_anchor is _MISSING or old_anchor is not None)
        ):
            # Never let a prior rendering of this event anchor its own rebuild.
            conn.execute(
                "DELETE FROM lp_price_marks WHERE token=? AND event_id=?",
                (anchor_token, event["id"]),
            )
            if (
                anchor_heads is not None
                and anchor_token in anchor_heads
                and anchor_heads[anchor_token] is not None
                and int(anchor_heads[anchor_token]["event_id"]) == int(event["id"])
            ):
                row = conn.execute(
                    "SELECT event_id,block_number,tx_index,log_index,timestamp,price_usd "
                    "FROM lp_price_marks WHERE token=? ORDER BY block_number DESC,"
                    "tx_index DESC,log_index DESC LIMIT 1",
                    (anchor_token,),
                ).fetchone()
                anchor_heads[anchor_token] = dict(row) if row is not None else None
        price0, price1, basis = self._quote(
            conn, pool, event, valuation_ratio, anchor_heads,
        )
        event["price0_usd"], event["price1_usd"] = price0, price1
        event["pricing_basis"] = basis if price0 is not None or price1 is not None else None
        event["volume_usd"] = None
        event["deposit_usd"] = event["withdrawal_usd"] = None
        if event["kind"] == "swap":
            raw0, raw1 = int(event.get("amount0") or 0), int(event.get("amount1") or 0)
            input0, input1 = _swap_inputs(event, pool, extra)
            if pool["token0"] == USDG:
                turnover = max(input0, input0 - raw0) if pool["protocol"] == "v2" else abs(raw0)
                event["volume_usd"] = _units(turnover, pool["decimals0"])
            elif pool["token1"] == USDG:
                turnover = max(input1, input1 - raw1) if pool["protocol"] == "v2" else abs(raw1)
                event["volume_usd"] = _units(turnover, pool["decimals1"])
            else:
                event["volume_usd"] = _basket(input0, input1, pool, price0, price1)
        _value_fees(event, pool, price0, price1, extra)
        if event.get("cashflow0") is not None and event.get("cashflow1") is not None:
            raw0, raw1 = int(event["cashflow0"]), int(event["cashflow1"])
            event["deposit_usd"] = _basket(max(-raw0, 0), max(-raw1, 0), pool, price0, price1)
            event["withdrawal_usd"] = _basket(max(raw0, 0), max(raw1, 0), pool, price0, price1)
        event["data"] = extra
        if persist and persist_event:
            conn.execute(
                "UPDATE events SET price0_usd=?,price1_usd=?,volume_usd=?,fees_usd=?,deposit_usd=?,"
                "withdrawal_usd=?,pricing_basis=?,data=? WHERE id=?",
                (price0, price1, event["volume_usd"], event["fees_usd"], event["deposit_usd"],
                 event["withdrawal_usd"], event["pricing_basis"],
                 json.dumps(extra, separators=(",", ":")), event["id"]),
            )
        new_anchor = None
        if persist and event.get("sqrt_price_x96") is not None:
            sample_row = (
                event["id"], pool["id"], *_order(event), event["timestamp"],
                str(sqrt), ratio, price0, price1,
            )
            if sample_rows is None:
                conn.execute(
                    "INSERT OR REPLACE INTO lp_price_samples VALUES(?,?,?,?,?,?,?,?,?,?)",
                    sample_row,
                )
            else:
                sample_rows.append(sample_row)
            # Only the deepest active direct USDG pool of a token, above the
            # depth floor, seeds cross-pair marks. Arbitrary graph cycles,
            # empty-pool geometry and dust side pools never become dollar
            # oracles.
            if anchor_token is not None and valuation_ratio is not None:
                price = price0 if anchor_token == pool["token0"] else price1
                if _plausible_usd(price) is not None and self._anchor_source(
                    conn, pool, anchor_token, event, active_liquidity, sqrt,
                ):
                    mark_row = (
                        anchor_token, event["id"], pool["id"], *_order(event),
                        event["timestamp"], price, basis,
                    )
                    if mark_rows is None:
                        conn.execute(
                            "INSERT OR REPLACE INTO lp_price_marks VALUES(?,?,?,?,?,?,?,?,?)",
                            mark_row,
                        )
                    else:
                        mark_rows.append(mark_row)
                    new_anchor = (price, basis)
                    if anchor_heads is not None and anchor_token in anchor_heads:
                        head = anchor_heads[anchor_token]
                        if head is None or _order(event) >= _order(head):
                            anchor_heads[anchor_token] = {
                                "event_id": event["id"],
                                "block_number": _order(event)[0],
                                "tx_index": _order(event)[1],
                                "log_index": _order(event)[2],
                                "timestamp": event["timestamp"],
                                "price_usd": price,
                            }
        return sqrt, ratio, new_anchor

    def value_current(self, raw, pool):
        """Value a provisional current event without mutating durable projections."""
        event = dict(raw)
        flows = (event.get("transaction_flow0"), event.get("transaction_flow1"))
        exact_flows = flows if event.get("flow_scope") == "transaction" else (
            event.get("cashflow0"), event.get("cashflow1"),
        )
        for side in (0, 1):
            decimals = pool.get(f"decimals{side}")
            if (
                pool.get(f"token{side}") == USDG
                and exact_flows[side] is not None
                and decimals is not None
            ):
                event["usdg_flow_usd"] = _units(exact_flows[side], decimals)
        required = ("id", "protocol", "token0", "token1", "decimals0", "decimals1")
        if any(pool.get(key) is None for key in required):
            extra = dict(_data(event.get("data")))
            price0 = 1.0 if (
                pool.get("token0") == USDG and pool.get("decimals0") is not None
            ) else _number(event.get("price0_usd"))
            price1 = 1.0 if (
                pool.get("token1") == USDG and pool.get("decimals1") is not None
            ) else _number(event.get("price1_usd"))
            event["price0_usd"], event["price1_usd"] = price0, price1
            if (
                event.get("pricing_basis") is None
                and (price0 is not None or price1 is not None)
            ):
                event["pricing_basis"] = (
                    "direct USDG leg only; countertoken price unavailable"
                )
            _value_fees(event, pool, price0, price1, extra)
            event["data"] = extra
            return event
        conn = self.store.read()
        self._price(conn, pool, event, persist=False)
        if all(value is not None for value in flows):
            raw0, raw1 = int(flows[0]), int(flows[1])
            event["deposit_usd"] = _basket(
                max(-raw0, 0), max(-raw1, 0), pool,
                event.get("price0_usd"), event.get("price1_usd"),
            )
            event["withdrawal_usd"] = _basket(
                max(raw0, 0), max(raw1, 0), pool,
                event.get("price0_usd"), event.get("price1_usd"),
            )
            if event["deposit_usd"] is not None and event["withdrawal_usd"] is not None:
                event["cashflow_usd"] = event["withdrawal_usd"] - event["deposit_usd"]
        return event

    @staticmethod
    def _state(conn, pool, event, sqrt, ratio, old=_MISSING, *, persist=True):
        if old is _MISSING:
            row = conn.execute(
                "SELECT * FROM lp_pool_state WHERE pool_id=?", (pool["id"],),
            ).fetchone()
            old = dict(row) if row is not None else None
        if old is not None and _order(event) < (
            old["block_number"], old["tx_index"], old["log_index"],
        ):
            return old
        if sqrt is None and not (pool["protocol"] == "v2" and ratio is not None):
            return old
        extra = _data(event.get("data"))
        before = extra.get("pool_state_before") or {}
        tick = event.get("tick")
        if tick is None:
            tick = old["tick"] if old else before.get("tick")
        liquidity = event.get("liquidity")
        if liquidity is None:
            liquidity = old["liquidity"] if old else before.get("liquidity")
            if (liquidity is not None and tick is not None and event.get("liquidity_delta") is not None
                    and event.get("tick_lower") is not None and event.get("tick_upper") is not None
                    and int(event["tick_lower"]) <= int(tick) < int(event["tick_upper"])
                    and (old is None or _order(event) > (
                        old["block_number"], old["tx_index"], old["log_index"],
                    ))):
                liquidity = str(max(0, int(liquidity) + int(event["liquidity_delta"])))
        fee = event.get("fee_ppm")
        if fee is None:
            fee = old["fee_ppm"] if old else pool["fee_ppm"]
        state = {
            "pool_id": pool["id"],
            "block_number": _order(event)[0],
            "tx_index": _order(event)[1],
            "log_index": _order(event)[2],
            "timestamp": event["timestamp"],
            "sqrt_price_x96": str(sqrt) if sqrt is not None else None,
            "tick": tick,
            "liquidity": liquidity,
            "price0_usd": event.get("price0_usd"),
            "price1_usd": event.get("price1_usd"),
            "price": ratio,
            "fee_ppm": fee,
            "pricing_basis": event.get("pricing_basis"),
        }
        if persist:
            conn.execute(
                "INSERT OR REPLACE INTO lp_pool_state VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                tuple(state[name] for name in (
                    "pool_id", "block_number", "tx_index", "log_index", "timestamp",
                    "sqrt_price_x96", "tick", "liquidity", "price0_usd",
                    "price1_usd", "price", "fee_ppm", "pricing_basis",
                )),
            )
        return state

    @staticmethod
    def _restore_old_rollups(conn, pool_id, minute, ancestor=None):
        columns = ",".join("?" for _ in range(len(BUCKET_FIELDS) + 4))
        for resolution in (3600, 86400):
            bucket = minute // resolution * resolution
            row = conn.execute(
                f"SELECT {_BUCKET_EVENT_SUMS} FROM events e INDEXED BY events_pool_time_idx "
                "WHERE e.pool_id=? AND e.timestamp>=? AND e.timestamp<?"
                + (" AND e.block_number<=?" if ancestor is not None else ""),
                (pool_id, bucket, bucket + resolution)
                + ((ancestor,) if ancestor is not None else ()),
            ).fetchone()
            if row["events"]:
                conn.execute(
                    f"INSERT OR REPLACE INTO lp_pool_buckets VALUES({columns})",
                    (resolution, bucket, pool_id,
                     *(row[name] or 0 for name in BUCKET_FIELDS),
                     row["max_block"] or 0),
                )
            else:
                conn.execute(
                    "DELETE FROM lp_pool_buckets "
                    "WHERE resolution=? AND bucket=? AND pool_id=?",
                    (resolution, bucket, pool_id),
                )

    @staticmethod
    def _bucket(conn, pool_id, minute, ancestor=None):
        old = conn.execute("SELECT * FROM lp_pool_buckets WHERE resolution=60 AND bucket=? AND pool_id=?",
                           (minute, pool_id)).fetchone()
        row = conn.execute(
            "SELECT COUNT(*) AS events,SUM(kind='swap') AS swaps,SUM(kind='add') AS adds,"
            "SUM(kind='remove') AS removes,SUM(kind='collect') AS collects,"
            "SUM(CASE WHEN kind='swap' THEN volume_usd ELSE 0 END) AS volume_usd,"
            "SUM(CASE WHEN kind='swap' THEN fees_usd ELSE 0 END) AS fees_usd,"
            "SUM(deposit_usd) AS deposit_usd,SUM(withdrawal_usd) AS withdrawal_usd,"
            "SUM(kind='swap' AND volume_usd IS NOT NULL) AS priced_swaps,"
            "SUM(kind='swap' AND fees_usd IS NOT NULL) AS priced_fees,"
            "SUM((kind IN ('add','remove','collect') OR (kind='checkpoint' AND position_key IS NOT NULL)) "
            "AND deposit_usd IS NOT NULL AND withdrawal_usd IS NOT NULL) AS priced_flows,"
            "SUM(kind IN ('add','remove','collect') OR (kind='checkpoint' AND position_key IS NOT NULL)) "
            "AS flows,MAX(block_number) AS max_block "
            "FROM events WHERE pool_id=? AND timestamp>=? AND timestamp<?"
            + (" AND block_number<=?" if ancestor is not None else ""),
            (pool_id, minute, minute + 60, ancestor) if ancestor is not None else (pool_id, minute, minute + 60),
        ).fetchone()
        values = [row[name] or 0 for name in BUCKET_FIELDS]
        max_block = row["max_block"] or 0
        delta = None
        if row["events"]:
            placeholders = ",".join("?" for _ in range(len(values) + 4))
            conn.execute(f"INSERT OR REPLACE INTO lp_pool_buckets VALUES({placeholders})",
                         (60, minute, pool_id, *values, max_block))
            delta = [value - (old[name] if old else 0) for name, value in zip(BUCKET_FIELDS, values)]
        else:
            conn.execute("DELETE FROM lp_pool_buckets WHERE resolution=60 AND bucket=? AND pool_id=?",
                         (minute, pool_id))
            if old is not None:
                delta = [-old[name] for name in BUCKET_FIELDS]
        prune_row = conn.execute(
            "SELECT value FROM metadata WHERE key='bucket_prune_before'"
        ).fetchone()
        pruned = prune_row is not None and minute < json.loads(prune_row[0])
        if delta is None:
            if pruned:
                PriceProjection._restore_old_rollups(conn, pool_id, minute, ancestor)
            return
        columns = ",".join(BUCKET_FIELDS)
        update = ",".join(f"{name}={name}+excluded.{name}" for name in BUCKET_FIELDS)
        placeholders = ",".join("?" for _ in range(len(delta) + 4))
        for resolution, key in ((3600, minute // 3600 * 3600), (86400, minute // 86400 * 86400)):
            conn.execute(
                f"INSERT INTO lp_pool_buckets(resolution,bucket,pool_id,{columns},max_block) "
                f"VALUES({placeholders}) ON CONFLICT(resolution,bucket,pool_id) DO UPDATE SET "
                f"{update},max_block=MAX(max_block,excluded.max_block)",
                (resolution, key, pool_id, *delta, max_block),
            )
            conn.execute(
                "DELETE FROM lp_pool_buckets WHERE resolution=? AND bucket=? AND pool_id=? AND events<=0",
                (resolution, key, pool_id),
            )
        if pruned:
            PriceProjection._restore_old_rollups(conn, pool_id, minute, ancestor)

    def _buckets(self, conn, keys):
        ordered = sorted(keys)
        if not ordered:
            return
        old_rows = {}
        aggregates = {}
        for batch in _batches(ordered, 200):
            values = ",".join("(?,?)" for _ in batch)
            args = tuple(value for key in batch for value in key)
            for row in conn.execute(
                f"WITH affected(pool_id,minute) AS (VALUES {values}) "
                "SELECT b.* FROM affected a JOIN lp_pool_buckets b "
                "ON b.resolution=60 AND b.pool_id=a.pool_id AND b.bucket=a.minute",
                args,
            ).fetchall():
                old_rows[(row["pool_id"], row["bucket"])] = row
            for row in conn.execute(
                f"WITH affected(pool_id,minute) AS (VALUES {values}) "
                f"SELECT a.pool_id,a.minute AS bucket,{_BUCKET_EVENT_SUMS}"
                "FROM affected a JOIN events e INDEXED BY events_pool_time_idx "
                "ON e.pool_id=a.pool_id "
                "AND e.timestamp>=a.minute AND e.timestamp<a.minute+60 "
                "GROUP BY a.pool_id,a.minute",
                args,
            ).fetchall():
                aggregates[(row["pool_id"], row["bucket"])] = row
        prune_row = conn.execute(
            "SELECT value FROM metadata WHERE key='bucket_prune_before'"
        ).fetchone()
        prune_before = json.loads(prune_row[0]) if prune_row else 0
        minute_rows = []
        missing = []
        rollup_deltas = {}
        rollup_max = {}
        restores = set()
        for pool_id, minute in ordered:
            row = aggregates.get((pool_id, minute))
            values = [row[name] or 0 for name in BUCKET_FIELDS] if row else [
                0 for _name in BUCKET_FIELDS
            ]
            max_block = row["max_block"] or 0 if row else 0
            if row and row["events"]:
                minute_rows.append((60, minute, pool_id, *values, max_block))
            else:
                missing.append((minute, pool_id))
            if minute < prune_before:
                # A pruned minute has no materialized row to diff against, so
                # its day is recomputed from events in the background. Its hour
                # is restored only if it straddles the cutoff: wholly pruned
                # hours have no reader and the prune job deletes them anyway.
                hour = minute // 3600 * 3600
                if hour + 3600 > prune_before:
                    restores.add((3600, hour, pool_id))
                restores.add((86400, minute // 86400 * 86400, pool_id))
                continue
            old = old_rows.get((pool_id, minute))
            delta = [
                value - (old[name] if old else 0)
                for name, value in zip(BUCKET_FIELDS, values)
            ]
            for resolution in (3600, 86400):
                key = (resolution, pool_id, minute // resolution * resolution)
                totals = rollup_deltas.setdefault(key, [0 for _name in BUCKET_FIELDS])
                for index, value in enumerate(delta):
                    totals[index] += value
                rollup_max[key] = max(rollup_max.get(key, 0), max_block)
        placeholders = ",".join("?" for _ in range(len(BUCKET_FIELDS) + 4))
        conn.executemany(
            f"INSERT OR REPLACE INTO lp_pool_buckets VALUES({placeholders})",
            minute_rows,
        )
        conn.executemany(
            "DELETE FROM lp_pool_buckets WHERE resolution=60 AND bucket=? AND pool_id=?",
            missing,
        )
        columns = ",".join(BUCKET_FIELDS)
        update = ",".join(f"{name}={name}+excluded.{name}" for name in BUCKET_FIELDS)
        conn.executemany(
            f"INSERT INTO lp_pool_buckets(resolution,bucket,pool_id,{columns},max_block) "
            f"VALUES({placeholders}) ON CONFLICT(resolution,bucket,pool_id) DO UPDATE SET "
            f"{update},max_block=MAX(max_block,excluded.max_block)",
            (
                (resolution, bucket, pool_id, *delta, rollup_max[(resolution, pool_id, bucket)])
                for (resolution, pool_id, bucket), delta in rollup_deltas.items()
            ),
        )
        conn.executemany(
            "DELETE FROM lp_pool_buckets WHERE resolution=? AND bucket=? AND pool_id=? "
            "AND events<=0",
            ((resolution, bucket, pool_id) for resolution, pool_id, bucket in rollup_deltas),
        )
        if restores:
            self._queue_rollup_restores(conn, sorted(restores))

    def _queue_rollup_restores(self, conn, keys):
        """Mark pruned hour/day totals for restore_pending_rollups()."""
        now = time.time()
        inserted = conn.executemany(
            "INSERT OR IGNORE INTO lp_bucket_restore"
            "(resolution,bucket,pool_id,generation,dirty_at,first_dirty_at) "
            "VALUES(?,?,?,0,?,?)",
            ((resolution, bucket, pool_id, now, now) for resolution, bucket, pool_id in keys),
        ).rowcount
        # A restore computed from a snapshot before this change must not land.
        conn.executemany(
            "UPDATE lp_bucket_restore SET generation=generation+1,dirty_at=? "
            "WHERE resolution=? AND bucket=? AND pool_id=?",
            ((now, *key) for key in keys),
        )
        if inserted:
            self.store._bump(conn, "pending_rollup_restore", inserted)

    def restore_pending_rollups(
        self, limit=ROLLUP_RESTORE_BATCH, settle_seconds=ROLLUP_RESTORE_SETTLE_SECONDS,
        max_defer_seconds=ROLLUP_RESTORE_MAX_DEFER_SECONDS,
    ):
        """Recompute queued pruned hour/day totals from canonical events.

        Events are summed one pool-hour per reader snapshot, outside the writer
        turn; the writer is taken only to store one pool-day's finished totals.
        Every later event change in a queued key, and every write to its bucket
        row, bumps the key's generation, so a total read from an older snapshot
        is discarded and the key is retried. A key is due once writers have
        left it alone for ``settle_seconds``, or ``max_defer_seconds`` after it
        was first queued. Returns the number of keys stored.
        """
        now = time.time()
        due = {}
        with self.store.reader_snapshot() as reader:
            for index, column, cutoff in (
                ("lp_bucket_restore_overdue", "first_dirty_at", now - max_defer_seconds),
                ("lp_bucket_restore_due", "dirty_at", now - settle_seconds),
            ):
                for row in reader.execute(
                    "SELECT resolution,bucket,pool_id FROM lp_bucket_restore "
                    f"INDEXED BY {index} WHERE {column}<=? ORDER BY {column} LIMIT ?",
                    (cutoff, limit - len(due)),
                ).fetchall():
                    due.setdefault((row["resolution"], row["bucket"], row["pool_id"]), None)
                if len(due) >= limit:
                    break
        groups = {}
        for resolution, bucket, pool_id in due:
            groups.setdefault((pool_id, bucket // 86400 * 86400), set()).add(
                (resolution, bucket),
            )
        stored = 0
        for (pool_id, day), wanted in groups.items():
            # One commit per pool-day: a later failure cannot discard this work.
            stored += self._store_rollup_restores(
                *self._sum_rollup_restores(pool_id, day, wanted),
            )
        return stored

    def _sum_rollup_restores(self, pool_id, day, wanted):
        hours = (
            range(day, day + 86400, 3600) if (86400, day) in wanted
            else sorted(bucket for resolution, bucket in wanted if resolution == 3600)
        )
        generations = {}
        totals = {key: [0] * (len(BUCKET_FIELDS) + 1) for key in wanted}
        stale = set()
        try:
            for hour in hours:
                with self.store.reader_snapshot(_ROLLUP_RESTORE_SNAPSHOT_SECONDS) as reader:
                    current = {
                        (row["resolution"], row["bucket"]): row["generation"]
                        for row in reader.execute(
                            "SELECT resolution,bucket,generation FROM lp_bucket_restore "
                            "WHERE (resolution=3600 AND bucket=? AND pool_id=?) "
                            "OR (resolution=86400 AND bucket=? AND pool_id=?)",
                            (hour, pool_id, day, pool_id),
                        ).fetchall()
                    }
                    sums = reader.execute(
                        f"SELECT {_BUCKET_EVENT_SUMS} FROM events e "
                        "INDEXED BY events_pool_time_idx "
                        "WHERE e.pool_id=? AND e.timestamp>=? AND e.timestamp<?",
                        (pool_id, hour, hour + 3600),
                    ).fetchone()
                for key in ((3600, hour), (86400, day)):
                    if key not in wanted:
                        continue
                    generation = current.get(key)
                    if generation is None or generations.setdefault(key, generation) != generation:
                        stale.add(key)
                        continue
                    total = totals[key]
                    for index, name in enumerate(BUCKET_FIELDS):
                        total[index] += sums[name] or 0
                    total[-1] = max(total[-1], sums["max_block"] or 0)
        except (MarketStoreError, sqlite3.OperationalError) as exc:
            # A lease expiry or WAL drain interrupts the snapshot (SQLite raises
            # "interrupted" mid-statement). Requeue this pool-day behind newer
            # work instead of retrying it first forever; other groups proceed.
            if isinstance(exc, sqlite3.OperationalError) and "interrupt" not in str(exc):
                raise
            return [], [(resolution, bucket, pool_id) for resolution, bucket in wanted]
        return [
            (resolution, bucket, pool_id, generations[resolution, bucket], total)
            for (resolution, bucket), total in totals.items()
            if (resolution, bucket) not in stale
        ], []

    def _store_rollup_restores(self, results, retry):
        if not results and not retry:
            return 0
        store = self.store
        stored = 0
        placeholders = ",".join("?" for _ in range(len(BUCKET_FIELDS) + 4))
        with store.transaction(priority="background") as conn:
            for resolution, bucket, pool_id, generation, total in results:
                current = conn.execute(
                    "SELECT generation FROM lp_bucket_restore "
                    "WHERE resolution=? AND bucket=? AND pool_id=?",
                    (resolution, bucket, pool_id),
                ).fetchone()
                if current is None or current[0] != generation:
                    continue
                if total[0]:
                    conn.execute(
                        f"INSERT OR REPLACE INTO lp_pool_buckets VALUES({placeholders})",
                        (resolution, bucket, pool_id, *total),
                    )
                else:
                    conn.execute(
                        "DELETE FROM lp_pool_buckets "
                        "WHERE resolution=? AND bucket=? AND pool_id=?",
                        (resolution, bucket, pool_id),
                    )
                conn.execute(
                    "DELETE FROM lp_bucket_restore "
                    "WHERE resolution=? AND bucket=? AND pool_id=?",
                    (resolution, bucket, pool_id),
                )
                stored += 1
            if stored:
                store._bump(conn, "pending_rollup_restore", -stored)
                # Revision-keyed aggregate caches must see the restored totals.
                store._next_revision(conn)
            requeued = time.time()
            conn.executemany(
                "UPDATE lp_bucket_restore SET dirty_at=?,first_dirty_at=? "
                "WHERE resolution=? AND bucket=? AND pool_id=?",
                ((requeued, requeued, *key) for key in retry),
            )
        return stored

    def _queue_successors(self, conn, sources, revision):
        """Repair old consumers, never rows just priced in this delivery."""
        token_bounds = {}
        for pool, changes in sources.values():
            for change in changes:
                low = _order(change)
                following = self._sample_after(conn, pool, low)
                upper = following or (2**63 - 1, 0, 0)
                queued = conn.execute(
                    "INSERT OR IGNORE INTO pending_reprojection"
                    "(event_id,block_number,tx_index,log_index) "
                    "SELECT id,block_number,tx_index,log_index FROM events "
                    "WHERE pool_id=? AND (block_number,tx_index,log_index)>(?,?,?) "
                    "AND (block_number,tx_index,log_index)<(?,?,?) AND revision<>?",
                    (pool["id"], *low, *upper, revision),
                ).rowcount
                if queued:
                    self.store._bump(conn, "pending_reprojection", queued)
            token = self._anchor_token(pool)
            if token is not None:
                token_bounds.setdefault(token, []).extend(changes)
        for token, changes in token_bounds.items():
            # WETH anchors also value gas on pools with neither native token leg.
            gas_clause = (" OR EXISTS(SELECT 1 FROM transactions t WHERE t.tx_hash=e.tx_hash "
                          "AND t.gas_native IS NOT NULL)") if token == WETH else ""
            for change in changes:
                low = _order(change)
                following = conn.execute(
                    "SELECT block_number,tx_index,log_index,timestamp FROM lp_price_marks WHERE token=? AND "
                    "(block_number,tx_index,log_index)>(?,?,?) ORDER BY block_number,tx_index,log_index LIMIT 1",
                    (token, *low),
                ).fetchone()
                upper = tuple(following[:3]) if following else (2**63 - 1, 0, 0)
                timestamp = int(change["timestamp"])
                expiry = anchor_expiry(token, timestamp, _ANCHOR_MAX_AGE_S)
                until = min(expiry, int(following[3])) if following else expiry
                # A USD anchor expires after 300 seconds. Seek that time window
                # rather than scanning from an old block to the chain tip while
                # holding the sole writer. Separate marks must not bridge an
                # unaffected historical gap into one enormous repair range.
                queued = conn.execute(
                    "INSERT OR IGNORE INTO pending_reprojection"
                    "(event_id,block_number,tx_index,log_index) "
                    "SELECT e.id,e.block_number,e.tx_index,e.log_index "
                    "FROM events e INDEXED BY lp_events_time "
                    "JOIN pools p ON p.id=e.pool_id WHERE e.timestamp>=? AND e.timestamp<=? "
                    "AND (e.block_number,e.tx_index,e.log_index)>(?,?,?) "
                    "AND (e.block_number,e.tx_index,e.log_index)<(?,?,?) AND e.revision<>? "
                    "AND ((p.token0<>? AND p.token1<>? AND (p.token0 IN (?,?) OR p.token1 IN (?,?)))"
                    + gas_clause + ")",
                    (timestamp, until, *low, *upper, revision, USDG, USDG,
                     token, NATIVE if token == WETH else token, token, NATIVE if token == WETH else token),
                ).rowcount
                if queued:
                    self.store._bump(conn, "pending_reprojection", queued)

    def apply(self, conn, events):
        ordered = sorted(events, key=_order)
        revision = int(events[0]["revision"])
        prior = conn.execute(
            "SELECT block_number,tx_index,log_index FROM events WHERE revision<>? "
            "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1",
            (revision,),
        ).fetchone()
        forward = prior is None or _order(ordered[0]) > tuple(prior)
        pool_ids = list(dict.fromkeys(
            str(event["pool_id"]) for event in ordered if event.get("pool_id")
        ))
        pools = {}
        for batch in _batches(pool_ids):
            marks = ",".join("?" for _ in batch)
            pools.update({
                str(row["id"]): dict(row)
                for row in conn.execute(
                    f"SELECT * FROM pools WHERE id IN ({marks})", batch,
                ).fetchall()
            })
        state_heads = {pool_id: None for pool_id in pool_ids}
        for batch in _batches(pool_ids):
            marks = ",".join("?" for _ in batch)
            for row in conn.execute(
                f"SELECT * FROM lp_pool_state WHERE pool_id IN ({marks})", batch,
            ).fetchall():
                state_heads[str(row["pool_id"])] = dict(row)

        event_info = []
        source_ids = {"lp_price_samples": [], "lp_v2_reserve_samples": []}
        anchor_ids = {}
        transaction_events = {}
        anchor_uses = {}
        for event in ordered:
            pool_id = event.get("pool_id")
            pool = pools.get(str(pool_id)) if pool_id else None
            if pool is None:
                continue
            extra = _data(event.get("data"))
            source = event.get("sqrt_price_x96") is not None or (
                pool["protocol"] == "v2"
                and extra.get("reserve0") is not None
                and extra.get("reserve1") is not None
            )
            table = "lp_v2_reserve_samples" if pool["protocol"] == "v2" else "lp_price_samples"
            token = self._anchor_token(pool) if source else None
            event_info.append((event, pool, source, table, token))
            if source:
                source_ids[table].append(int(event["id"]))
            if token is not None:
                anchor_ids.setdefault(token, []).append(int(event["id"]))
            for candidate in (pool["token0"], pool["token1"]):
                if candidate != USDG:
                    candidate = WETH if candidate == NATIVE else candidate
                    anchor_uses[candidate] = anchor_uses.get(candidate, 0) + 1
            transaction_events[str(event["tx_hash"])] = event

        old_sources = {}
        for table, ids in source_ids.items():
            for batch in _batches(ids):
                marks = ",".join("?" for _ in batch)
                old_sources.update({
                    (table, int(row["event_id"])): row["price"]
                    for row in conn.execute(
                        f"SELECT event_id,price FROM {table} "
                        f"WHERE event_id IN ({marks})", batch,
                    ).fetchall()
                })
        old_anchors = {}
        for token, ids in anchor_ids.items():
            for batch in _batches(ids):
                marks = ",".join("?" for _ in batch)
                old_anchors.update({
                    (token, int(row["event_id"])): (row["price_usd"], row["basis"])
                    for row in conn.execute(
                        "SELECT event_id,price_usd,basis FROM lp_price_marks "
                        f"WHERE token=? AND event_id IN ({marks})",
                        (token, *batch),
                    ).fetchall()
                })

        gas_rows = {}
        transaction_hashes = list(transaction_events)
        for batch in _batches(transaction_hashes):
            marks = ",".join("?" for _ in batch)
            gas_rows.update({
                str(row["tx_hash"]): row["gas_native"]
                for row in conn.execute(
                    "SELECT tx_hash,gas_native FROM transactions "
                    f"WHERE gas_native IS NOT NULL AND tx_hash IN ({marks})", batch,
                ).fetchall()
            })
        if gas_rows:
            anchor_uses[WETH] = anchor_uses.get(WETH, 0) + len(gas_rows)
        anchor_heads = {}
        for token, uses in anchor_uses.items():
            if uses <= 1:
                continue
            row = conn.execute(
                "SELECT event_id,block_number,tx_index,log_index,timestamp,price_usd "
                "FROM lp_price_marks WHERE token=? ORDER BY block_number DESC,"
                "tx_index DESC,log_index DESC LIMIT 1",
                (token,),
            ).fetchone()
            anchor_heads[token] = dict(row) if row is not None else None

        buckets = set()
        sources = {}
        dirty_states = set()
        event_updates = []
        sample_rows = [] if forward else None
        reserve_rows = [] if forward else None
        mark_rows = [] if forward else None
        for event, pool, source, table, token in event_info:
            pool_id = str(pool["id"])
            old_anchor = old_anchors.get((token, int(event["id"]))) if token else None
            sqrt, ratio, new_anchor = self._price(
                conn, pool, event, persist_event=False,
                # Backfilled samples can invalidate the cached current price.
                pool_state=state_heads[pool_id] if forward else _MISSING,
                old_anchor=old_anchor,
                anchor_heads=anchor_heads, sample_rows=sample_rows,
                reserve_rows=reserve_rows, mark_rows=mark_rows,
            )
            old_state = state_heads[pool_id]
            new_state = self._state(
                conn, pool, event, sqrt, ratio, old_state, persist=False,
            )
            if new_state is not old_state:
                state_heads[pool_id] = new_state
                dirty_states.add(pool_id)
            old_source_key = (table, int(event["id"]))
            if source and (
                old_source_key not in old_sources
                or old_sources[old_source_key] != ratio
                or old_anchor != new_anchor
            ):
                sources.setdefault(pool_id, (pool, []))[1].append(event)
            buckets.add((pool_id, int(event["timestamp"]) // 60 * 60))
            event_updates.append((
                event.get("price0_usd"), event.get("price1_usd"),
                event.get("volume_usd"), event.get("fees_usd"),
                event.get("deposit_usd"), event.get("withdrawal_usd"),
                event.get("pricing_basis"),
                self.store._event_data(event),
                int(event["id"]),
            ))
        if sample_rows is not None:
            _insert_rows(
                conn, "INSERT OR REPLACE INTO lp_price_samples",
                sample_rows, columns=10,
            )
        if reserve_rows is not None:
            _insert_rows(
                conn, "INSERT OR REPLACE INTO lp_v2_reserve_samples",
                reserve_rows, columns=9,
            )
        if mark_rows is not None:
            _insert_rows(
                conn, "INSERT OR REPLACE INTO lp_price_marks",
                mark_rows, columns=9,
            )
        conn.executemany(
            "UPDATE events SET price0_usd=?,price1_usd=?,volume_usd=?,fees_usd=?,"
            "deposit_usd=?,withdrawal_usd=?,pricing_basis=?,data=? WHERE id=?",
            event_updates,
        )
        _insert_rows(
            conn, "INSERT OR REPLACE INTO lp_pool_state",
            (
                tuple(state_heads[pool_id][name] for name in (
                    "pool_id", "block_number", "tx_index", "log_index",
                    "timestamp", "sqrt_price_x96", "tick", "liquidity",
                    "price0_usd", "price1_usd", "price", "fee_ppm",
                    "pricing_basis",
                ))
                for pool_id in dirty_states
            ),
            columns=13,
        )
        if sources and not forward:
            self._queue_successors(conn, sources, revision)
        self._buckets(conn, buckets)
        gas_updates = [
            (
                _value(gas_native, 18, self._anchor(
                    conn, WETH, transaction_events[tx_hash], anchor_heads,
                )),
                tx_hash,
            )
            for tx_hash, gas_native in gas_rows.items()
        ]
        conn.executemany(
            "UPDATE transactions SET gas_usd=? WHERE tx_hash=?",
            gas_updates,
        )

    def rollback(self, conn, ancestor):
        buckets = conn.execute(
            "SELECT bucket,pool_id FROM lp_pool_buckets WHERE resolution=60 AND max_block>?", (ancestor,),
        ).fetchall()
        prune_row = conn.execute(
            "SELECT value FROM metadata WHERE key='bucket_prune_before'"
        ).fetchone()
        if prune_row:
            buckets.extend(conn.execute(
                "SELECT DISTINCT timestamp/60*60 AS bucket,pool_id FROM events "
                "INDEXED BY events_block_idx WHERE block_number>? "
                "AND timestamp<? AND pool_id IS NOT NULL",
                (ancestor, json.loads(prune_row[0])),
            ).fetchall())
        affected = conn.execute("SELECT pool_id FROM lp_pool_state WHERE block_number>?", (ancestor,)).fetchall()
        conn.execute("DELETE FROM lp_price_marks WHERE block_number>?", (ancestor,))
        conn.execute("DELETE FROM lp_price_samples WHERE block_number>?", (ancestor,))
        conn.execute("DELETE FROM lp_v2_reserve_samples WHERE block_number>?", (ancestor,))
        conn.execute("DELETE FROM lp_pool_state WHERE block_number>?", (ancestor,))
        for row in buckets:
            self._bucket(conn, row["pool_id"], row["bucket"], ancestor)
        for row in affected:
            event = conn.execute(
                "SELECT * FROM events WHERE pool_id=? AND block_number<=? AND "
                "(sqrt_price_x96 IS NOT NULL OR (protocol='v2' AND kind='checkpoint')) "
                "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1", (row["pool_id"], ancestor),
            ).fetchone()
            pool = conn.execute("SELECT * FROM pools WHERE id=?", (row["pool_id"],)).fetchone()
            if event and pool:
                event = dict(event)
                pool = dict(pool)
                sqrt, ratio, _anchor = self._price(conn, pool, event)
                self._state(conn, pool, event, sqrt, ratio)
                following = conn.execute(
                    "SELECT * FROM events WHERE pool_id=? AND block_number<=? "
                    "AND (block_number,tx_index,log_index)>(?,?,?) "
                    "ORDER BY block_number,tx_index,log_index", (pool["id"], ancestor, *_order(event)),
                ).fetchall()
                for change in following:
                    self._state(conn, pool, dict(change), sqrt, ratio)


class LPMarketService:
    """Cached, bounded HTTP read surface over one durable event index."""

    def __init__(self, market, rpc_url, path: str | Path, *, history_days=30,
                 history_disk_reserve_bytes=4 * 1024**3, start=True, deferred_start=True,
                 rollup_replica_dir: str | Path | None = None,
                 rollup_replica_reserve_bytes: int | None = None,
                 retention_days: int = 7, sample_retention_days: int | None = None):
        from .lp_market_store import MarketStore
        from .lp_market_index import DEFAULT_SAMPLE_RETENTION_DAYS, MarketIndexer
        from .lp_market_accounting import AccountBook
        from .lp_market_claims import PositionClaims
        self.market = market
        self.store = MarketStore(path, checkpoint_on_commit=not start)
        self.prices = PriceProjection(self.store)
        self.book = AccountBook(
            self.store, deferred=start, preparation_workers=3 if start else 0,
            storage_reserve_bytes=history_disk_reserve_bytes,
            rollup_replica_dir=rollup_replica_dir,
            rollup_replica_reserve_bytes=rollup_replica_reserve_bytes,
        )
        self.book.install()
        self._current_activity_lock = threading.RLock()
        self._current_activity_headers: OrderedDict[int, dict[str, Any]] = OrderedDict()
        self._current_activity_events: OrderedDict[
            tuple[str, str, int], dict[str, Any]
        ] = OrderedDict()
        self._current_activity_keys_by_hash: dict[
            str, set[tuple[str, str, int]]
        ] = {}
        self._current_activity_revision = 0
        self._current_activity_epoch = 0
        self._current_owner_snapshots: OrderedDict[
            tuple[Any, ...], dict[str, Any]
        ] = OrderedDict()
        self.indexer = MarketIndexer(
            self.store, market, rpc_url, history_days=history_days,
            history_disk_reserve_bytes=history_disk_reserve_bytes, v3_balances=True,
            retention_days=retention_days,
            sample_retention_days=(
                DEFAULT_SAMPLE_RETENTION_DAYS if sample_retention_days is None
                else sample_retention_days
            ),
            current_observer=self,
            accounting_projector=self.book.project_pending if start else None,
            accounting_recovery=(
                self.book.recover_pending_identities if start else None
            ),
            rollup_restorer=self.prices.restore_pending_rollups if start else None,
        )
        self.claims = PositionClaims(
            self.store, self.book, self.prices, self.indexer._worker_rpc,
        )
        # Restore as much of the durable catalog as a short budget allows
        # before serving requests; the metadata lane finishes the walk. Exact
        # cold inspectors can then reuse an already-qualified stored identity
        # even when the workbench checkpoint is absent and no new event arrives.
        try:
            self.indexer.publish_stored_pools(seconds=_STORED_POOL_RESTORE_SECONDS)
        finally:
            self.store.close_reader()
        self._cache = OrderedDict()
        self._query_cache = OrderedDict()
        self._cache_lock = threading.Lock()
        self._cache_futures: dict[tuple[Any, ...], tuple[Future, bool]] = {}
        self._cache_refreshing: set[tuple[Any, ...]] = set()
        self._bucket_frames: OrderedDict[tuple[int, str], _BucketFrame] = OrderedDict()
        self._bucket_futures: dict[tuple[Any, ...], Future] = {}
        self._summary_executor = ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="lp-market-summary",
        )
        self._cache_executor = ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="lp-market-cache",
        )
        self._status_cache_lock = threading.Lock()
        self._status_refresh_lock = threading.Lock()
        self._status_cache_at = 0.0
        self._status_cache_value: dict[str, Any] | None = None
        self._status_cache_token = self.store.change_token
        self._search_stop = threading.Event()
        self._search_error: str | None = None
        self._search_thread: threading.Thread | None = None
        self._catalog_source_cache = None
        self._catalog_discovered_ids: set[str] = set()
        self._catalog_discovery_marker = None
        self._frame_lock = threading.Lock()
        self._frame_futures: dict[tuple[Any, ...], Future] = {}
        self._frame_executor = ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="lp-market-frame",
        )
        self._owner_results: OrderedDict[
            tuple[Any, ...], tuple[
                tuple[int, int, int, int], float | None, dict[str, Any]
            ]
        ] = OrderedDict()
        self._owner_last_started: dict[tuple[Any, ...], float] = {}
        self._owner_result_revision = 0
        self._warm_stop = threading.Event()
        self._warm_thread: threading.Thread | None = None
        self._warm_error: str | None = None
        self._warm_cursor = 0
        self._current_view_lock = threading.Lock()
        # Direct-mapped publication makes the overwhelmingly common feed-cache
        # hit lock-free while retaining a strict memory bound. A miss is still
        # serialized so only one SSE worker opens a temporary SQLite reader.
        self._current_view_cache: list[
            tuple[tuple[str, int, int], tuple[dict[str, Any], ...]] | None
        ] = [None] * 1024
        if start:
            self.indexer.start(deferred=deferred_start)
            self.claims.start()
            self._search_thread = threading.Thread(
                target=self._search_index_run,
                name="lp-market-search-index",
                daemon=True,
            )
            self._search_thread.start()
            self._warm_thread = threading.Thread(
                target=self._warm_run, name="lp-market-warm", daemon=True,
            )
            self._warm_thread.start()
        else:
            self.store.ensure_search_index()

    @staticmethod
    def _observer_integer(value: Any) -> int:
        if isinstance(value, str) and value.startswith("0x"):
            return int(value, 16)
        return int(value)

    @staticmethod
    def _observer_address(value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        address = value.lower()
        if (
            len(address) != 42 or not address.startswith("0x")
            or address == "0x" + "0" * 40
        ):
            return None
        try:
            int(address[2:], 16)
        except ValueError:
            return None
        return address

    def _drop_current_activity_hash_locked(self, block_hash: str) -> bool:
        changed = False
        for key in self._current_activity_keys_by_hash.pop(block_hash, ()):
            changed = self._current_activity_events.pop(key, None) is not None or changed
        return changed

    def _clear_current_activity_locked(self) -> bool:
        changed = bool(self._current_activity_events)
        self._current_activity_headers.clear()
        self._current_activity_events.clear()
        self._current_activity_keys_by_hash.clear()
        return changed

    def observe_current_block(self, raw: Mapping[str, Any]) -> None:
        """Track only a continuous canonical suffix of current headers in memory."""
        number = self._observer_integer(raw["number"])
        block_hash = str(raw["hash"]).lower()
        parent_hash = str(raw.get("parentHash") or raw.get("parent_hash") or "").lower()
        timestamp = self._observer_integer(raw["timestamp"])
        header = {
            "number": number, "hash": block_hash,
            "parent_hash": parent_hash, "timestamp": timestamp,
        }
        with self._current_activity_lock:
            content_changed = False
            canonical_reset = False
            prior = next(reversed(self._current_activity_headers.values()), None)
            if prior is not None:
                prior_number = int(prior["number"])
                existing = self._current_activity_headers.get(number)
                if existing is not None and existing["hash"] == block_hash:
                    return
                if number <= prior_number:
                    canonical_reset = True
                    for orphan_number in tuple(self._current_activity_headers):
                        if orphan_number >= number:
                            orphan = self._current_activity_headers.pop(orphan_number)
                            content_changed = (
                                self._drop_current_activity_hash_locked(
                                    str(orphan["hash"])
                                )
                                or content_changed
                            )
                    retained_parent = next(
                        reversed(self._current_activity_headers.values()), None,
                    )
                    if (
                        retained_parent is not None
                        and (
                            int(retained_parent["number"]) != number - 1
                            or str(retained_parent["hash"]) != parent_hash
                        )
                    ):
                        content_changed = (
                            self._clear_current_activity_locked() or content_changed
                        )
                elif (
                    number != prior_number + 1
                    or parent_hash != str(prior["hash"])
                ):
                    canonical_reset = True
                    # Without a verified continuous parent, retaining older
                    # activity would claim coverage across an unknown gap.
                    content_changed = (
                        self._clear_current_activity_locked() or content_changed
                    )
            self._current_activity_headers[number] = header
            self._current_activity_headers.move_to_end(number)
            while len(self._current_activity_headers) > 2048:
                _, expired = self._current_activity_headers.popitem(last=False)
                content_changed = (
                    self._drop_current_activity_hash_locked(str(expired["hash"]))
                    or content_changed
                )
            if content_changed:
                self._current_activity_revision += 1
            if canonical_reset:
                self._current_activity_epoch += 1

    def observe_current_events(
            self, raw_header: Mapping[str, Any],
            events: tuple[Mapping[str, Any], ...] | list[Mapping[str, Any]],
    ) -> None:
        """Coalesce canonical current events and late enrichment by log identity."""
        number = self._observer_integer(raw_header["number"])
        block_hash = str(raw_header["hash"]).lower()
        timestamp = self._observer_integer(raw_header["timestamp"])
        changed = False
        with self._current_activity_lock:
            canonical = self._current_activity_headers.get(number)
            if canonical is None or canonical["hash"] != block_hash:
                return
            for raw in events:
                event = dict(raw)
                event_hash = str(event.get("block_hash") or block_hash).lower()
                event_number = int(event.get("block_number") or number)
                event_timestamp = int(event.get("timestamp") or timestamp)
                if (
                    event_hash != block_hash or event_number != number
                    or event_timestamp != timestamp
                ):
                    continue
                kind = str(event.get("kind") or "").lower()
                if kind not in {
                    "add", "remove", "collect", "checkpoint",
                    "donate", "fee", "transfer",
                }:
                    continue
                tx_hash = str(event.get("tx_hash") or "").lower()
                if not tx_hash:
                    continue
                key = (block_hash, tx_hash, int(event.get("log_index") or 0))
                previous = self._current_activity_events.get(key)
                if previous is not None:
                    previous_data = previous.get("data")
                    incoming_data = event.get("data")
                    event["data"] = {
                        **(dict(previous_data) if isinstance(previous_data, Mapping) else {}),
                        **(dict(incoming_data) if isinstance(incoming_data, Mapping) else {}),
                    }
                    previous_pool = previous.get("pool")
                    incoming_pool = event.get("pool")
                    if isinstance(previous_pool, Mapping) or isinstance(incoming_pool, Mapping):
                        event["pool"] = {
                            **(dict(previous_pool) if isinstance(previous_pool, Mapping) else {}),
                            **(dict(incoming_pool) if isinstance(incoming_pool, Mapping) else {}),
                        }
                    merged = {**previous, **event}
                else:
                    merged = event
                merged.update({
                    "block_number": number, "block_hash": block_hash,
                    "tx_hash": tx_hash, "timestamp": timestamp, "kind": kind,
                })
                if previous == merged:
                    continue
                self._current_activity_events[key] = merged
                self._current_activity_keys_by_hash.setdefault(block_hash, set()).add(key)
                changed = True
            if changed:
                self._current_activity_revision += 1


    def _current_pool_metadata(
            self, event: Mapping[str, Any],
            cache: dict[str, dict[str, Any] | None] | None = None,
    ) -> dict[str, Any]:
        embedded = event.get("pool")
        pool = dict(embedded) if isinstance(embedded, Mapping) else {}
        pool_id = str(event.get("pool_id") or pool.get("id") or "").lower()
        if not pool_id:
            return pool
        incomplete = any(
            pool.get(key) is None
            for key in (
                "token0", "token1", "symbol0", "symbol1",
                "decimals0", "decimals1",
            )
        )
        if not incomplete and (
            pool.get("protocol") != "v3" or pool.get("factory") is not None
        ):
            return pool
        if cache is not None and pool_id in cache:
            stored = cache[pool_id]
        else:
            stored = self.store.pool(pool_id)
            if cache is not None:
                cache[pool_id] = stored
        if not isinstance(stored, Mapping):
            return pool
        # Never join token metadata across disagreeing identities. The durable
        # row may enrich only the exact pool referenced by the observed event.
        if any(
            pool.get(key) is not None
            and stored.get(key) is not None
            and str(pool[key]).lower() != str(stored[key]).lower()
            for key in ("id", "protocol", "token0", "token1")
        ):
            return pool
        for key in (
            "id", "protocol", "token0", "token1", "symbol0", "symbol1",
            "decimals0", "decimals1", "fee_ppm", "factory",
        ):
            if pool.get(key) is None:
                pool[key] = stored.get(key)
        return pool

    @staticmethod
    def _observer_pair(
            event: Mapping[str, Any], metadata: Mapping[str, Any] | None = None,
    ) -> str:
        pool = metadata if metadata is not None else event.get("pool")
        pool = pool if isinstance(pool, Mapping) else {}
        symbol0 = event.get("symbol0") or pool.get("symbol0")
        symbol1 = event.get("symbol1") or pool.get("symbol1")
        token0 = event.get("token0") or pool.get("token0")
        token1 = event.get("token1") or pool.get("token1")
        if token0 is None or token1 is None:
            return str(event.get("pool_id") or pool.get("id") or "unresolved pool")
        return f"{symbol0 or token0} / {symbol1 or token1}"

    def _current_activity_status(self, revision: int | None = None) -> dict[str, Any]:
        with self._current_activity_lock:
            headers = self._current_activity_headers
            head = next(reversed(headers.values()), None)
            observed_from = next(iter(headers.values()), None)
            content_revision = self._current_activity_revision
            activity_epoch = self._current_activity_epoch
            head_number = head["number"] if head is not None else None
            observed_number = (
                observed_from["number"] if observed_from is not None else None
            )
        return {
            "revision": content_revision if revision is None else int(revision),
            "epoch": activity_epoch,
            "head": head_number,
            "observed_from": observed_number,
            "qualification": "provisional_canonical",
        }

    def _current_owner_snapshot(self, params: Mapping[str, Any]) -> dict[str, Any]:
        protocol = str(params.get("protocol") or "").lower()
        if protocol and protocol not in {"v2", "v3", "v4"}:
            raise ValueError("protocol must be v2, v3 or v4")
        pool_id = str(params.get("pool") or params.get("pool_id") or "").lower()
        query = str(params.get("q") or "").strip().lower()[:128]
        window = str(params.get("window") or "24h").lower()
        if window not in WINDOWS:
            raise ValueError("window must be 1h, 24h, 7d, 30d or all")
        seconds = WINDOWS[window]
        snapshot_key = (window, protocol, pool_id, query)
        now = time.time()
        metadata_revision = self.store.pool_metadata_token
        with self._current_activity_lock:
            revision = self._current_activity_revision
            cached = self._current_owner_snapshots.get(snapshot_key)
            if (
                cached is not None
                and cached["revision"] == revision
                and cached["status"]["epoch"] == self._current_activity_epoch
                and cached.get("metadata_revision") == metadata_revision
                and (
                    cached["valid_until"] is None
                    or now < cached["valid_until"]
                )
            ):
                self._current_owner_snapshots.move_to_end(snapshot_key)
                return cached
            events = tuple(self._current_activity_events.values())
            activity_status = self._current_activity_status(revision)
        cutoff = int(now) - seconds if seconds is not None else None
        retention_at: float | None = None
        grouped: dict[tuple[str | None, str | None], dict[str, Any]] = {}
        pool_cache: dict[str, dict[str, Any] | None] = {}
        for event in events:
            event_timestamp = int(event.get("timestamp") or 0)
            if cutoff is not None and event_timestamp < cutoff:
                continue
            pool = self._current_pool_metadata(event, pool_cache)
            data = event.get("data") if isinstance(event.get("data"), Mapping) else {}
            raw_protocol = str(event.get("protocol") or "").lower()
            event_protocol = str(
                (
                    data.get("manager_protocol")
                    if raw_protocol == "nft" else raw_protocol
                )
                or pool.get("protocol") or raw_protocol
            ).lower()
            if protocol and event_protocol != protocol:
                continue
            event_pool = str(
                event.get("pool_id") or pool.get("id") or ""
            ).lower()
            if pool_id and event_pool != pool_id:
                continue
            pair = self._observer_pair(event, pool)
            owner = self._observer_address(event.get("owner"))
            custody = self._observer_address(event.get("custody"))
            owners = {owner} if owner is not None else set()
            if str(event.get("kind") or "").lower() == "transfer":
                prior_owner = self._observer_address(
                    data.get("prior_owner") or data.get("previous_owner")
                    or data.get("from") or data.get("from_address")
                )
                if prior_owner is not None:
                    owners.add(prior_owner)
            haystack = " ".join(str(value or "").lower() for value in (
                event_pool, pair, pair.replace(" ", ""), event_protocol,
                owner, custody, event.get("tx_hash"), event.get("position_key"),
                event.get("token_id"), event.get("token0"), event.get("token1"),
                pool.get("token0"), pool.get("token1"), *owners,
            ))
            if query and query not in haystack:
                continue
            identities = [
                ((identity, None), "beneficial_owner") for identity in owners
            ]
            if custody is not None:
                identities.append(((None, custody), "custody"))
            if not identities:
                continue
            if seconds is not None:
                expires = float(event_timestamp + seconds + 1)
                retention_at = (
                    expires if retention_at is None else min(retention_at, expires)
                )
            order = (
                int(event.get("block_number") or 0),
                int(event.get("tx_index") or 0),
                int(event.get("log_index") or 0),
            )
            for identity_key, identity_match in identities:
                current = grouped.get(identity_key)
                if current is None:
                    current = {
                        "order": order, "event_count": 0,
                        "owner": identity_key[0], "custody": identity_key[1],
                        "identity_match": identity_match, "event": event, "pair": pair,
                    }
                    grouped[identity_key] = current
                current["event_count"] += 1
                if order >= current["order"]:
                    current.update(
                        order=order, identity_match=identity_match,
                        event=event, pair=pair,
                    )
        rows: list[dict[str, Any]] = []
        for item in grouped.values():
            event = item["event"]
            rows.append({
                "owner": item["owner"], "custody": item["custody"],
                "identity_basis": (
                    "verified_owner" if item["owner"] is not None
                    else "custody_aggregate"
                ),
                "activity": {
                    "block_number": event.get("block_number"),
                    "timestamp": event.get("timestamp"),
                    "pool_id": event.get("pool_id") or (
                        event.get("pool", {}).get("id")
                        if isinstance(event.get("pool"), Mapping) else None
                    ),
                    "pair": item["pair"],
                    "kind": event.get("kind"),
                    "tx_hash": event.get("tx_hash"),
                    "event_count": item["event_count"],
                    "qualification": "provisional_canonical",
                    "identity_match": item["identity_match"],
                },
                "_activity_order": item["order"],
            })
        if query:
            identity_matches = [
                row for row in rows
                if query in str(
                    row.get("owner") or row.get("custody") or ""
                ).lower()
            ]
            if identity_matches:
                rows = identity_matches
        snapshot = {
            "revision": revision,
            "metadata_revision": metadata_revision,
            "valid_until": retention_at,
            "status": activity_status,
            "rows": tuple(rows),
        }
        with self._current_activity_lock:
            if revision == self._current_activity_revision:
                self._current_owner_snapshots[snapshot_key] = snapshot
                self._current_owner_snapshots.move_to_end(snapshot_key)
                while len(self._current_owner_snapshots) > 64:
                    self._current_owner_snapshots.popitem(last=False)
        return snapshot

    def _catalog_source(self):
        if self._catalog_source_cache is not None:
            return self._catalog_source_cache
        universe = getattr(self.market, "universe", None)
        if universe is None:
            return None
        lock = getattr(self.market, "_lock", None)
        if lock is not None:
            with lock:
                universe = self.market.universe
                discovered = tuple(getattr(self.market, "_discovered", {}).values())
                marker = (
                    int(getattr(self.market, "_checkpoint_revision", 0)),
                    len(discovered),
                )
        else:
            discovered = ()
            marker = (0, 0)
        pools = universe.pools + discovered
        counts = dict(universe.counts)
        for pool in discovered:
            counts[pool.kind] = counts.get(pool.kind, 0) + 1
        self._catalog_discovered_ids = {str(pool.id).lower() for pool in discovered}
        self._catalog_discovery_marker = marker
        signature = json.dumps(
            {"format": 3, "census_counts": universe.counts, "sources": universe.sources},
            sort_keys=True, separators=(",", ":"),
        )
        self._catalog_source_cache = (pools, universe.tokens, counts, signature)
        return self._catalog_source_cache
    def _sync_catalog_discovery(self) -> None:
        source = self._catalog_source_cache
        lock = getattr(self.market, "_lock", None)
        if source is None or lock is None:
            return
        with lock:
            published = getattr(self.market, "_discovered", {})
            marker = (
                int(getattr(self.market, "_checkpoint_revision", 0)),
                len(published),
            )
            if marker == self._catalog_discovery_marker:
                return
            tokens = self.market.universe.tokens
            discovered = tuple(published.values())
        additions = tuple(
            pool for pool in discovered
            if str(pool.id).lower() not in self._catalog_discovered_ids
        )
        for offset in range(0, len(additions), 250):
            if self._search_stop.is_set():
                return
            batch = additions[offset:offset + 250]
            self.store.upsert_catalog_pools(batch, tokens)
            self._catalog_discovered_ids.update(str(pool.id).lower() for pool in batch)
            pools, cached_tokens, counts, signature = self._catalog_source_cache
            updated_counts = dict(counts)
            for pool in batch:
                updated_counts[pool.kind] = updated_counts.get(pool.kind, 0) + 1
            self._catalog_source_cache = (pools, cached_tokens, updated_counts, signature)
            self._search_stop.wait(0.02)
        self._catalog_discovery_marker = marker


    def _search_index_run(self):
        while not self._search_stop.is_set():
            try:
                migration = self.store.search_index_status()
                if not migration["ready"]:
                    self.store.build_search_index(self._search_stop)
                    self._search_error = None
                    continue
                source = self._catalog_source()
                if source is not None:
                    pools, tokens, _counts, signature = source
                    catalog = self.store.catalog_search_status(signature)
                    if not catalog["ready"]:
                        self.store.build_catalog_search(
                            self._search_stop, pools, tokens, signature,
                        )
                        self._search_error = None
                        continue
                    self._sync_catalog_discovery()
                self._search_error = None
                self._search_stop.wait(1.0)
            except Exception as exc:
                self._search_error = str(exc)[:500]
                self._search_stop.wait(1.0)

    def _warming(self) -> bool:
        return threading.current_thread() is self._warm_thread

    def _writer_idle(self) -> bool:
        if not self.store.lock.acquire(blocking=False):
            return False
        self.store.lock.release()
        return True

    def _warm_allowed(self) -> bool:
        status = self.status()
        if status.get("bulk_work") == "paused":
            return False
        latency = status.get("latency") or {}
        if float(latency.get("accounting") or 0.0) > _WARM_ACCOUNTING_LATENCY_LIMIT_SECONDS:
            return False
        with self._cache_lock:
            if self._cache_refreshing or self._cache_futures:
                return False
        with self._frame_lock:
            if any(not future.done() for future in self._frame_futures.values()):
                return False
        return self._writer_idle()

    def _warm_cycle(self) -> int:
        """Fill missing default terminal keys one at a time; bail while busy."""
        warmed = 0
        for _ in _WARM_KEYS:
            if self._warm_stop.is_set() or not self._warm_allowed():
                break
            cursor = self._warm_cursor
            route, params = _WARM_KEYS[cursor]
            started = time.monotonic()
            try:
                getattr(self, route)(dict(params))
            finally:
                try:
                    self.store.close_reader()
                finally:
                    # Advance after every attempted key. An interrupted cycle
                    # resumes here, while a failed key is retried after wrap.
                    self._warm_cursor = (cursor + 1) % len(_WARM_KEYS)
            warmed += 1
            self._warm_stop.wait(
                max(_WARM_PAUSE_SECONDS, time.monotonic() - started),
            )
        return warmed

    def _warm_startup(self) -> None:
        pending = [key for key in _WARM_KEYS if key[1].get("window", "24h") == "24h"]
        give_up = time.monotonic() + _STARTUP_WARM_BUDGET_SECONDS
        while pending and not self._warm_stop.is_set() and time.monotonic() < give_up:
            route, params = pending.pop(0)
            try:
                with self.store.patient_reads(_STARTUP_WARM_READ_SECONDS):
                    getattr(self, route)(dict(params))
            except Exception as exc:
                self._warm_error = str(exc)[:500]
                pending.append((route, params))
                self._warm_stop.wait(_WARM_PAUSE_SECONDS)
            finally:
                self.store.close_reader()

    def _warm_run(self):
        self._warm_startup()
        while not self._warm_stop.is_set():
            try:
                self._warm_cycle()
                self._warm_error = None
            except Exception as exc:
                self._warm_error = str(exc)[:500]
            self._warm_stop.wait(_WARM_IDLE_SECONDS)

    def close(self):
        self._search_stop.set()
        self._warm_stop.set()
        self.book.cancel_preparation()
        if self._search_thread is not None:
            self._search_thread.join()
        self.claims.close()
        self.indexer.close()
        self.book.close()
        self.store.close()
        if self._warm_thread is not None:
            self._warm_thread.join()
        self._frame_executor.shutdown(wait=True, cancel_futures=True)
        self._summary_executor.shutdown(wait=True, cancel_futures=True)
        self._cache_executor.shutdown(wait=True, cancel_futures=True)

    def _load_status(self) -> dict[str, Any]:
        out = dict(self.store.status())
        out.update(self.indexer.runtime_status())
        feed = self.indexer.feed_status()
        if feed.get("observed_head") is not None:
            out["head"] = feed["observed_head"]
            out["head_hash"] = feed.get("observed_head_hash")
            out["head_timestamp"] = feed.get("observed_head_timestamp")
        out.update(feed)
        head, indexed_head = out.get("head"), out.get("indexed_head")
        if isinstance(head, int) and isinstance(indexed_head, int):
            out["lag_blocks"] = max(0, head - indexed_head)
        head_timestamp, history_to = out.get("head_timestamp"), out.get("history_to")
        if isinstance(head_timestamp, (int, float)) and isinstance(history_to, (int, float)):
            out["lag_s"] = max(0, head_timestamp - history_to)
        out.setdefault("chain_id", 4663)
        out.setdefault("state", "warming")
        if out["state"] == "live" and (out.get("lag_s") or 0) > 2:
            out["state"] = "catching_up"
        out.setdefault("revision", 0)
        out.setdefault("events_revision", 0)
        out.setdefault("live_revision", 0)
        out.setdefault("epoch", 0)
        out["pricing_basis"] = PRICING_BASIS
        out["fees_basis"] = "Pool trading fees estimated before unknown protocol/hook cuts; not realized LP returns"
        out["as_of"] = time.time()
        providers = self.indexer.source_status()
        out["providers"] = providers
        out["current_claims"] = self.claims.status()
        out["warm_error"] = self._warm_error
        trace = providers.get("trace") or {}
        out["source_coverage"] = {
            "head": "independent newHeads subscription with bounded public-RPC gap reconciliation",
            "state": "independent RPC failover with block-pinned reads",
            "logs": "independent RPC failover; bounded log ranges",
            "receipts": "separate receipt/body providers",
            "trace": (
                "available"
                if trace.get("active")
                else (
                    "configured but unavailable; trace-dependent LP accounting remains pending/null"
                    if trace.get("configured")
                    else "unavailable; trace-dependent LP accounting remains pending/null"
                )
            ),
        }
        return out

    def status(self):
        now = time.monotonic()
        change_token = self.store.change_token
        with self._status_cache_lock:
            cached = self._status_cache_value
            if (
                cached is not None
                and self._status_cache_token == change_token
                and now - self._status_cache_at < 0.20
            ):
                return {**cached, "as_of": time.time()}
        # Only a cache miss serializes. Hits never queue on the refresh lock.
        with self._status_refresh_lock:
            now = time.monotonic()
            change_token = self.store.change_token
            with self._status_cache_lock:
                cached = self._status_cache_value
                if (
                    cached is not None
                    and self._status_cache_token == change_token
                    and now - self._status_cache_at < 0.20
                ):
                    return {**cached, "as_of": time.time()}
            out = self._load_status()
            with self._status_cache_lock:
                self._status_cache_at = time.monotonic()
                self._status_cache_value = dict(out)
                self._status_cache_token = change_token
            return out

    def _cached(self, key, loader, ttl=3.0, *, epoch=None, executor=None):
        now = time.monotonic()
        if epoch is None:
            epoch = self.status()["epoch"]
        key = (epoch, *key)
        with self._cache_lock:
            cached = self._cache.get(key)
            if cached is not None and now - cached[0] < ttl:
                self._cache.move_to_end(key)
                return cached[1]
            stale = cached[1] if cached is not None else _MISSING
            refresh = (
                stale is not _MISSING and key not in self._cache_refreshing
                and not self._warming()
            )
            if refresh:
                self._cache_refreshing.add(key)
        if refresh:
            (executor or self._cache_executor).submit(
                self._revalidate_cache_entry, key, loader, ttl,
            )
        if stale is not _MISSING:
            return stale
        return self._load_cached(key, loader)

    def _revalidate_cache_entry(self, key, loader, ttl):
        try:
            now = time.monotonic()
            with self._cache_lock:
                cached = self._cache.get(key)
                fresh = cached is not None and now - cached[0] < ttl
            if not fresh:
                self._load_cached(key, loader)
        except BaseException:
            # A stale value keeps being served; the next request past ttl retries.
            pass
        finally:
            with self._cache_lock:
                self._cache_refreshing.discard(key)

    def _cached_query(self, key, loader, *, epoch):
        # Snapshot-versioned query intermediates churn with live ingestion.
        # Keep them separate so obsolete revisions cannot evict terminal frames.
        key = (epoch, *key)
        with self._cache_lock:
            cached = self._query_cache.get(key)
            if cached is not None:
                self._query_cache.move_to_end(key)
                return cached[1]
        return self._load_cached(key, loader, cache=self._query_cache)

    def _load_cached(self, key, loader, *, cache=None):
        cache = self._cache if cache is None else cache
        leader = False
        with self._cache_lock:
            pending = self._cache_futures.get(key)
            if pending is None and len(self._cache_futures) < 64:
                pending = (Future(), self.store.reader_snapshot_active)
                self._cache_futures[key] = pending
                leader = True
        future = pending[0] if pending is not None else None
        if future is not None and not leader:
            if (
                not pending[1] and self.store.reader_snapshot_active
                and not future.done()
            ):
                # A producer without a snapshot may be waiting for admission.
                # Holding our snapshot while waiting for it pins the very drain
                # that must finish before it can run. Read our own snapshot
                # instead; do not publish over the other producer's result.
                return loader()
            return future.result()
        try:
            value = loader()
        except BaseException as exc:
            if future is not None:
                with self._cache_lock:
                    if self._cache_futures.get(key) is pending:
                        self._cache_futures.pop(key, None)
                future.set_exception(exc)
            raise
        completed_at = time.monotonic()
        with self._cache_lock:
            cache[key] = (completed_at, value)
            cache.move_to_end(key)
            limit = 16 if cache is self._query_cache else 64
            while len(cache) > limit:
                cache.popitem(last=False)
            if future is not None and self._cache_futures.get(key) is pending:
                self._cache_futures.pop(key, None)
        if future is not None:
            future.set_result(value)
        return value

    def _window(self, params, status=None):
        name = str(params.get("window") or "24h")
        if name not in WINDOWS:
            raise ValueError("window must be 1h, 24h, 7d, 30d or all")
        if status is None:
            status = self.status()
        end = int(status.get("history_to") or time.time())
        start = max(0, end - WINDOWS[name]) if WINDOWS[name] else 0
        floor = status.get("history_from")
        observed = max(start, int(floor or end))
        coverage = {
            "window": name, "requested_from": start or floor, "from": floor, "to": status.get("history_to"),
            "observed_s": max(0, end - observed), "complete": bool(floor is not None and start and int(floor) <= start),
            "basis": "all indexed history" if name == "all" else "canonical indexed interval; partial until backfill completes",
            "pricing_basis": PRICING_BASIS, "bucket_seconds": 60,
        }
        return name, start, end, coverage

    @staticmethod
    def _bucket_source(start, end, by_pool=False):
        # Full hours plus only the boundary minutes: bounded read amplification.
        # UNION ALL rather than OR: the OR optimizer resolves rowids and then
        # reads table rows, so the hourly arm could never stay inside its
        # covering index and cold multi-day scans became random page reads.
        # Without ANALYZE statistics the planner prefers that covering range
        # scan even under an outer pool_id filter, so page totals pin the
        # per-pool index. Multi-day windows roll whole days up front and keep
        # hours only at the boundaries.
        columns = "pool_id," + ",".join(BUCKET_FIELDS)
        table = "lp_pool_buckets" + (" INDEXED BY lp_buckets_pool" if by_pool else "")
        low_minute, high_minute = start // 60 * 60, end // 60 * 60
        low_hour = (low_minute + 3599) // 3600 * 3600
        high_hour = high_minute // 3600 * 3600
        minutes = (
            f"SELECT {columns} FROM {table} "
            "WHERE resolution=60 AND bucket>=? AND bucket<=?"
        )
        if low_hour >= high_hour:
            return f"({minutes})", [low_minute, high_minute]
        hours = f"SELECT {columns} FROM {table} WHERE resolution=3600 AND bucket>=? AND bucket<?"
        low_day = (low_hour + 86399) // 86400 * 86400
        high_day = high_hour // 86400 * 86400
        if high_day - low_day < 2 * 86400:
            return (
                f"({hours} UNION ALL {minutes} UNION ALL {minutes})",
                [low_hour, high_hour, low_minute, low_hour - 60, high_hour, high_minute],
            )
        return (
            f"(SELECT {columns} FROM {table} WHERE resolution=86400 AND bucket>=? AND bucket<? "
            f"UNION ALL {hours} UNION ALL {hours} "
            f"UNION ALL {minutes} UNION ALL {minutes})",
            [low_day, high_day,
             low_hour, low_day, high_day, high_hour,
             low_minute, low_hour - 60, high_hour, high_minute],
        )

    @staticmethod
    def _bucket_rows(connection, source, args, pool_ids=()):
        # Cross SQLite/Python once, not once per pool while other workers
        # contend for the GIL. Preserve binary64 values through JSON encoding.
        where = (
            " WHERE pool_id IN (SELECT value FROM json_each(?))"
            if pool_ids else ""
        )
        encoded = connection.execute(
            f"SELECT json_group_array(json_array(pool_id,{_BUCKET_JSON_FIELDS})) "
            f"FROM (SELECT pool_id,{_SUM_FIELDS} FROM {source}{where} GROUP BY pool_id)",
            [*args, json.dumps(pool_ids)] if pool_ids else args,
        ).fetchone()[0]
        return (
            (str(row[0]), tuple(row[1:]))
            for row in json.loads(encoded)
        )

    @staticmethod
    def _minute_delta_ranges(old_low, old_high, new_low, new_high):
        def subtract(low, high, other_low, other_high):
            if low > high or other_high < low or other_low > high:
                return [(low, high)] if low <= high else []
            ranges = []
            if low < other_low:
                ranges.append((low, min(high, other_low - 60)))
            if high > other_high:
                ranges.append((max(low, other_high + 60), high))
            return [item for item in ranges if item[0] <= item[1]]

        return [
            *subtract(old_low, old_high, new_low, new_high),
            *subtract(new_low, new_high, old_low, old_high),
        ]

    def _changed_bucket_pools(
        self, connection, previous, events_revision, low_minute, high_minute,
    ):
        if events_revision < previous.events_revision:
            return None
        changed = set()

        def add(source, args):
            encoded = connection.execute(
                f"SELECT json_group_array(pool_id) FROM ({source} LIMIT ?)",
                [*args, _BUCKET_INCREMENTAL_POOL_LIMIT + 1],
            ).fetchone()[0]
            changed.update(json.loads(encoded))
            return len(changed) <= _BUCKET_INCREMENTAL_POOL_LIMIT

        if events_revision > previous.events_revision:
            if not add(
                "SELECT DISTINCT pool_id FROM events INDEXED BY events_revision_id_idx "
                "WHERE revision>? AND revision<=? AND pool_id IS NOT NULL",
                [previous.events_revision, events_revision],
            ):
                return None
        for low, high in self._minute_delta_ranges(
            previous.start_minute, previous.end_minute,
            low_minute, high_minute,
        ):
            if not add(
                "SELECT DISTINCT pool_id FROM lp_pool_buckets "
                "WHERE resolution=60 AND bucket>=? AND bucket<=?",
                [low, high],
            ):
                return None
        return changed

    def _build_bucket_frame(
        self, connection, previous, status, start, end, coverage,
    ):
        epoch = int(status.get("epoch") or 0)
        events_revision = int(status.get("events_revision") or 0)
        low_minute, high_minute = start // 60 * 60, end // 60 * 60
        changed = (
            self._changed_bucket_pools(
                connection, previous, events_revision, low_minute, high_minute,
            )
            if previous is not None and previous.epoch == epoch else None
        )
        source, args = self._bucket_source(low_minute, high_minute)
        if changed is None:
            aggregates = {}
            totals = [0] * len(BUCKET_FIELDS)
            for pool_id, values in self._bucket_rows(connection, source, args):
                aggregates[pool_id] = values
                for index, value in enumerate(values):
                    totals[index] += value
        elif not changed:
            aggregates = previous.aggregates
            totals = previous.totals
        else:
            aggregates = dict(previous.aggregates)
            totals = list(previous.totals)
            for pool_id in changed:
                old = aggregates.pop(pool_id, None)
                if old is not None:
                    for index, value in enumerate(old):
                        totals[index] -= value
            # Sparse updates use pool seeks; dense repairs scan each covering
            # window once rather than rereading it in many small batches.
            pool_source, pool_args = self._bucket_source(
                low_minute, high_minute,
                by_pool=len(changed) <= _BUCKET_INDEXED_POOL_LIMIT,
            )
            for pool_id, values in self._bucket_rows(
                connection, pool_source, pool_args, tuple(changed),
            ):
                aggregates[pool_id] = values
                for index, value in enumerate(values):
                    totals[index] += value
        return _BucketFrame(
            epoch=epoch,
            revision=int(status.get("revision") or 0),
            events_revision=events_revision,
            start=start,
            end=end,
            start_minute=low_minute,
            end_minute=high_minute,
            coverage=coverage,
            as_of=float(status["as_of"]),
            aggregates=aggregates,
            totals=tuple(totals),
        )

    def _bucket_aggregates(self, name, status, start, end):
        """Advance a window from changed canonical pools instead of rescanning it."""
        epoch = int(status.get("epoch") or 0)
        events_revision = int(status.get("events_revision") or 0)
        history_from = status.get("history_from")
        frame_key = (epoch, name)
        while True:
            leader = False
            with self._cache_lock:
                previous = self._bucket_frames.get(frame_key)
                if previous is not None and (
                    previous.events_revision > events_revision
                    or (
                        previous.events_revision == events_revision
                        and (
                            previous.end > end
                            or (
                                previous.end == end
                                and previous.coverage.get("from") == history_from
                            )
                        )
                    )
                ):
                    self._bucket_frames.move_to_end(frame_key)
                    return previous
                pending = self._bucket_futures.get(frame_key)
                if pending is None:
                    pending = Future()
                    self._bucket_futures[frame_key] = pending
                    leader = True
            if leader:
                break
            pending.result()
        try:
            with self.store.reader_snapshot() as connection:
                snapshot_status = self._load_status()
                _snapshot_name, snapshot_start, snapshot_end, coverage = (
                    self._window({"window": name}, snapshot_status)
                )
                frame = self._build_bucket_frame(
                    connection, previous, snapshot_status,
                    snapshot_start, snapshot_end, coverage,
                )
        except BaseException as exc:
            with self._cache_lock:
                if self._bucket_futures.get(frame_key) is pending:
                    self._bucket_futures.pop(frame_key, None)
            pending.set_exception(exc)
            raise
        with self._cache_lock:
            actual_key = (frame.epoch, name)
            current = self._bucket_frames.get(actual_key)
            current_version = (
                current.events_revision, current.end, current.revision,
            ) if current is not None else None
            frame_version = (
                frame.events_revision, frame.end, frame.revision,
            )
            if current_version is None or frame_version >= current_version:
                self._bucket_frames[actual_key] = frame
                self._bucket_frames.move_to_end(actual_key)
                while len(self._bucket_frames) > 8:
                    self._bucket_frames.popitem(last=False)
            if self._bucket_futures.get(frame_key) is pending:
                self._bucket_futures.pop(frame_key, None)
        pending.set_result(frame)
        return frame

    @staticmethod
    def _bucket_sort_value(sort, values):
        if values is None:
            return 0 if sort in {"swaps", "adds", "removes", "activity"} else None
        if sort == "volume":
            return (
                values[_BUCKET_INDEX["volume_usd"]]
                if values[_BUCKET_INDEX["priced_swaps"]] > 0 else None
            )
        if sort == "fees":
            return (
                values[_BUCKET_INDEX["fees_usd"]]
                if values[_BUCKET_INDEX["priced_fees"]] > 0 else None
            )
        if sort == "flow":
            return (
                values[_BUCKET_INDEX["deposit_usd"]]
                - values[_BUCKET_INDEX["withdrawal_usd"]]
                if values[_BUCKET_INDEX["priced_flows"]] > 0 else None
            )
        field = "events" if sort == "activity" else sort
        return values[_BUCKET_INDEX[field]]

    @staticmethod
    def _bucket_metric_is_ranked(sort, value):
        if value is None:
            return False
        if sort in {"swaps", "adds", "removes", "activity"}:
            return value != 0
        return True

    def _filtered_bucket_pool_ids(self, connection, frame, where, filters):
        matched = set()
        batch = []
        for pool_id in frame.aggregates:
            batch.append(pool_id)
            if len(batch) < 500:
                continue
            marks = ",".join("?" for _ in batch)
            matched.update(
                str(row["id"]) for row in connection.execute(
                    f"SELECT p.id FROM pools p WHERE p.id IN ({marks}) AND ({where})",
                    [*batch, *filters],
                )
            )
            batch.clear()
        if batch:
            marks = ",".join("?" for _ in batch)
            matched.update(
                str(row["id"]) for row in connection.execute(
                    f"SELECT p.id FROM pools p WHERE p.id IN ({marks}) AND ({where})",
                    [*batch, *filters],
                )
            )
        return matched

    def _pool_total(self, connection, epoch, pool_metadata_token, where, filters):
        return int(self._cached_query(
            ("pool-filter-count", pool_metadata_token, where, *filters),
            lambda: connection.execute(
                f"SELECT COUNT(*) FROM pools p WHERE {where}", filters,
            ).fetchone()[0],
            epoch=epoch,
        ))

    def _fallback_pool_ids(
        self, connection, frame, sort, where, filters, offset, limit,
    ):
        rows = connection.execute(
            f"SELECT p.id FROM pools p WHERE {where} ORDER BY p.id", filters,
        )
        skipped = 0
        selected = []
        while len(selected) < limit:
            batch = rows.fetchmany(512)
            if not batch:
                break
            for row in batch:
                pool_id = str(row["id"])
                value = self._bucket_sort_value(
                    sort, frame.aggregates.get(pool_id),
                )
                if self._bucket_metric_is_ranked(sort, value):
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                selected.append(pool_id)
                if len(selected) == limit:
                    break
        return selected

    def _bucket_page_ids(
        self, connection, frame, pool_metadata_token, where, filters,
        sort, order, offset, limit,
    ):
        total = self._pool_total(
            connection, frame.epoch, pool_metadata_token, where, filters,
        )
        keep = offset + limit
        ranking_key = (
            pool_metadata_token, where, *filters, sort, order, keep,
        )
        with self._cache_lock:
            cached = frame.rankings.get(ranking_key)
            if cached is not None:
                frame.rankings.move_to_end(ranking_key)
        if cached is None:
            pool_ids = self._filtered_bucket_pool_ids(
                connection, frame, where, filters,
            )
            ranked_count = 0

            def ranked():
                nonlocal ranked_count
                for pool_id in pool_ids:
                    value = self._bucket_sort_value(
                        sort, frame.aggregates.get(pool_id),
                    )
                    if not self._bucket_metric_is_ranked(sort, value):
                        continue
                    ranked_count += 1
                    yield pool_id, value

            key = (
                (lambda item: (-item[1], item[0]))
                if order == "desc" else
                (lambda item: (item[1], item[0]))
            )
            ranked_head = tuple(heapq.nsmallest(keep, ranked(), key=key))
            cached = ranked_count, ranked_head
            with self._cache_lock:
                frame.rankings[ranking_key] = cached
                frame.rankings.move_to_end(ranking_key)
                while len(frame.rankings) > 16:
                    frame.rankings.popitem(last=False)
        ranked_count, ranked_head = cached
        fallback_count = max(0, total - ranked_count)
        ranked_first = not (
            sort in {"swaps", "adds", "removes", "activity"} and order == "asc"
        )
        page_ids = []
        if ranked_first:
            ranked_offset = min(offset, ranked_count)
            page_ids.extend(
                pool_id for pool_id, _value
                in ranked_head[ranked_offset:ranked_offset + limit]
            )
            fallback_offset = max(0, offset - ranked_count)
            if len(page_ids) < limit and fallback_offset < fallback_count:
                page_ids.extend(self._fallback_pool_ids(
                    connection, frame, sort, where, filters, fallback_offset,
                    limit - len(page_ids),
                ))
        else:
            fallback_offset = min(offset, fallback_count)
            if fallback_offset < fallback_count:
                page_ids.extend(self._fallback_pool_ids(
                    connection, frame, sort, where, filters, fallback_offset,
                    min(limit, fallback_count - fallback_offset),
                ))
            ranked_offset = max(0, offset - fallback_count)
            if len(page_ids) < limit:
                page_ids.extend(
                    pool_id for pool_id, _value
                    in ranked_head[
                        ranked_offset:ranked_offset + limit - len(page_ids)
                    ]
                )
        return total, page_ids

    @staticmethod
    def _filters(params, prefix="p"):
        conditions, values = [], []
        protocol = str(params.get("protocol") or "").lower()
        if protocol:
            if protocol not in ("v2", "v3", "v4"):
                raise ValueError("protocol must be v2, v3 or v4")
            conditions.append(f"{prefix}.protocol=?")
            values.append(protocol)
        query = str(params.get("q") or "").strip().lower()[:128]
        if query:
            escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            term = "%" + escaped + "%"
            columns = ("id", "token0", "token1", "symbol0", "symbol1")
            conditions.append("(" + " OR ".join(f"{prefix}.{column} LIKE ? ESCAPE '\\'" for column in columns) + ")")
            values.extend([term] * len(columns))
        return " AND ".join(conditions) or "1", values

    @staticmethod
    def _page(params, default=50):
        limit = min(150, max(1, int(params.get("limit") or default)))
        offset = min(100_000, max(0, int(params.get("offset") or 0)))
        return limit, offset

    def overview(self, params):
        request_status = self.status()
        name, _start, _end, _coverage = self._window(params, request_status)

        def load():
            status = self.status()
            execution_name, start, end, _coverage = self._window(params, status)
            frame = self._bucket_aggregates(
                execution_name, status, start, end,
            )
            total = lambda field: frame.totals[_BUCKET_INDEX[field]]
            priced_swaps = int(total("priced_swaps"))
            priced_fees = int(total("priced_fees"))
            priced_flows = int(total("priced_flows"))
            return {
                "window": name,
                "volume_usd": total("volume_usd") if priced_swaps else None,
                "fees_usd": total("fees_usd") if priced_fees else None,
                "swaps": int(total("swaps")), "adds": int(total("adds")),
                "removes": int(total("removes")), "collects": int(total("collects")),
                "active_pools": len(frame.aggregates),
                "active_owners": self.book.owner_count(name),
                "net_deposits_usd": (
                    total("deposit_usd") - total("withdrawal_usd")
                    if priced_flows else None
                ),
                "coverage": {
                    **frame.coverage,
                    "priced_swaps": priced_swaps,
                    "unpriced_swaps": int(total("swaps")) - priced_swaps,
                    "priced_flows": priced_flows,
                    "unpriced_flows": int(total("flows")) - priced_flows,
                },
                "revision": int(status.get("revision") or 0),
                "aggregate_revision": frame.revision,
                "events_revision": frame.events_revision,
                "epoch": frame.epoch,
                "as_of": frame.as_of,
            }

        aggregate = self._cached(
            ("overview", name),
            load,
            ttl=WINDOW_CACHE_TTL[name],
            epoch=int(request_status.get("epoch") or 0),
            executor=self._summary_executor,
        )
        return {**aggregate, "status": request_status}

    def pools(self, params):
        request_status = self.status()
        name, _start, _end, _coverage = self._window(params, request_status)
        limit, offset = self._page(params)
        where, filters = self._filters(params)
        sort = str(params.get("sort") or "fees")
        order = str(params.get("order") or "desc").lower()
        if order not in {"asc", "desc"}:
            raise ValueError("order must be asc or desc")
        v2_tvl = (
            "(SELECT CAST(r.reserve0 AS REAL)/POWER(10,p.decimals0)*s.price0_usd+"
            "CAST(r.reserve1 AS REAL)/POWER(10,p.decimals1)*s.price1_usd "
            "FROM lp_v2_reserve_samples r WHERE r.pool_id=p.id "
            "ORDER BY r.block_number DESC,r.tx_index DESC,r.log_index DESC LIMIT 1)"
        )
        v3_tvl = (
            "(SELECT CAST(b.balance0 AS REAL)/POWER(10,p.decimals0)*s.price0_usd+"
            "CAST(b.balance1 AS REAL)/POWER(10,p.decimals1)*s.price1_usd "
            "FROM pool_balances b JOIN blocks k ON k.number=b.block_number "
            "AND k.hash=b.block_hash WHERE b.pool_id=p.id "
            "ORDER BY b.block_number DESC LIMIT 1)"
        )
        ordering_values = {
            "fee": "COALESCE(s.fee_ppm,p.fee_ppm)",
            "tvl": f"CASE WHEN p.protocol='v2' THEN {v2_tvl} WHEN p.protocol='v3' THEN {v3_tvl} END",
            "active_tvl": f"CASE WHEN p.protocol='v2' THEN {v2_tvl} WHEN a.all_history_complete=1 THEN a.observed_active_tvl_usd END",
            "observed_active_tvl": f"CASE WHEN p.protocol='v2' THEN {v2_tvl} ELSE a.observed_active_tvl_usd END",
            "volume": "CASE WHEN t.priced_swaps>0 THEN t.volume_usd END",
            "fees": "CASE WHEN t.priced_fees>0 THEN t.fees_usd END",
            "flow": "CASE WHEN t.priced_flows>0 THEN (t.deposit_usd-t.withdrawal_usd) END",
            "swaps": "COALESCE(t.swaps,0)",
            "adds": "COALESCE(t.adds,0)",
            "removes": "COALESCE(t.removes,0)",
            "lps": "COALESCE(a.lp_count,0)",
            "price": "s.price",
            "created": "p.created_block",
            "new": "p.created_block",
            "activity": "COALESCE(t.events,0)",
        }
        bucket_sort_fields = {
            "volume": ("priced_swaps", "volume_usd"),
            "fees": ("priced_fees", "fees_usd"),
            "flow": ("priced_flows", "deposit_usd", "withdrawal_usd"),
            "swaps": ("swaps",),
            "adds": ("adds",),
            "removes": ("removes",),
            "activity": ("events",),
        }
        row_bucket_fields = (
            "swaps", "adds", "removes", "volume_usd", "fees_usd",
            "deposit_usd", "withdrawal_usd", "priced_swaps", "priced_fees",
            "priced_flows",
        )
        ordering_value = ordering_values.get(sort)
        if sort == "change":
            ordering_value = (
                "CASE WHEN s.price IS NULL THEN NULL ELSE s.price/"
                "(CASE WHEN p.protocol='v2' THEN COALESCE("
                "(SELECT price FROM lp_v2_reserve_samples b WHERE b.pool_id=p.id "
                "AND b.timestamp<=? ORDER BY b.block_number DESC,b.tx_index DESC,b.log_index DESC LIMIT 1),"
                "(SELECT price FROM lp_v2_reserve_samples b WHERE b.pool_id=p.id "
                "AND b.timestamp>=? ORDER BY b.block_number,b.tx_index,b.log_index LIMIT 1)) ELSE COALESCE("
                "(SELECT price FROM lp_price_samples b WHERE b.pool_id=p.id "
                "AND b.timestamp<=? ORDER BY b.block_number DESC,b.tx_index DESC,b.log_index DESC LIMIT 1),"
                "(SELECT price FROM lp_price_samples b WHERE b.pool_id=p.id "
                "AND b.timestamp>=? ORDER BY b.block_number,b.tx_index,b.log_index LIMIT 1)) END)-1 END"
            )
        if ordering_value is None:
            raise ValueError(
                "sort must be fee, tvl, active_tvl, observed_active_tvl, volume, "
                "fees, flow, swaps, adds, removes, lps, price, change or created"
            )
        aggregate_fields = bucket_sort_fields.get(sort)
        capital_sort = sort in {"active_tvl", "observed_active_tvl", "lps"}

        def materialize(conn, bucket_frame, execution):
            status = execution["status"]
            execution_name = execution["name"]
            start = execution["start"]
            end = execution["end"]
            coverage = execution["coverage"]
            bucket_source = execution["bucket_source"]
            bucket_args = execution["bucket_args"]
            snapshot_revision = execution["revision"]
            snapshot_events_revision = execution["events_revision"]
            snapshot_pool_metadata_token = execution["pool_metadata_token"]
            owner_revision = execution["owner_revision"]
            metric_revision = (
                snapshot_revision, start, end,
                owner_revision if capital_sort else None,
                snapshot_pool_metadata_token,
            )
            ordering_args = [start, start, start, start] if sort == "change" else []
            metric_ctes = []
            if sort == "lps":
                metric_ctes.append(
                    "a AS (SELECT pool_id,"
                    "COUNT(DISTINCT CASE "
                    "WHEN owner IS NOT NULL AND owner<>'' THEN owner "
                    "WHEN custody IS NOT NULL AND custody<>'' THEN custody "
                    "END) AS lp_count "
                    "FROM lp_accounting_positions "
                    "WHERE active_episode_id IS NOT NULL GROUP BY pool_id)"
                )
            elif capital_sort:
                history_complete = (
                    ",MIN(ap.history_complete) AS all_history_complete"
                    if sort == "active_tvl" else ""
                )
                metric_ctes.append(
                    "a AS (SELECT ap.pool_id,"
                    "SUM(CASE WHEN ap.tick_lower IS NULL OR ps.tick IS NULL OR "
                    "(ap.tick_lower<=ps.tick AND ps.tick<ap.tick_upper) "
                    "THEN ap.principal_usd END) AS observed_active_tvl_usd"
                    + history_complete
                    + " FROM lp_accounting_positions ap "
                    "LEFT JOIN lp_pool_state ps ON ps.pool_id=ap.pool_id "
                    "WHERE ap.active_episode_id IS NOT NULL GROUP BY ap.pool_id)"
                )
            metric_prefix = (
                "WITH " + ",".join(metric_ctes) + " " if metric_ctes else ""
            )
            metric_joins = (
                "FROM pools p LEFT JOIN lp_pool_state s ON s.pool_id=p.id "
                + ("LEFT JOIN a ON a.pool_id=p.id " if capital_sort else "")
            )
            if bucket_frame is not None:
                total, page_ids = self._bucket_page_ids(
                    conn, bucket_frame, snapshot_pool_metadata_token,
                    where, filters, sort, order, offset, limit,
                )
            else:
                total = self._pool_total(
                    conn, int(status.get("epoch") or 0),
                    snapshot_pool_metadata_token, where, filters,
                )

                def load_page_ids():
                    direction = "DESC" if order == "desc" else "ASC"
                    base = (
                        f"SELECT p.id,{ordering_value} AS sort_value "
                        + metric_joins + f"WHERE {where}"
                    )
                    return tuple(
                        str(row["id"]) for row in conn.execute(
                            metric_prefix
                            + "SELECT id FROM (" + base + ") ranked "
                            + "ORDER BY (sort_value IS NULL),"
                            + f"sort_value {direction},id LIMIT ? OFFSET ?",
                            [*ordering_args, *filters, limit, offset],
                        )
                    )

                page_ids = self._cached_query(
                    (
                        "pool-sort-page", metric_revision, name, where, *filters,
                        sort, order, limit, offset,
                    ),
                    load_page_ids,
                    epoch=int(status.get("epoch") or 0),
                )
            if page_ids:
                marks = ",".join("?" for _ in page_ids)
                if bucket_frame is not None:
                    raw_rows = conn.execute(
                        "SELECT p.*,s.price,s.price0_usd,s.price1_usd,"
                        "s.timestamp AS last_event_at,"
                        "s.liquidity AS active_liquidity,"
                        "s.fee_ppm AS current_fee,c.timestamp AS created_at "
                        "FROM pools p LEFT JOIN lp_pool_state s ON s.pool_id=p.id "
                        "LEFT JOIN blocks c ON c.number=p.created_block "
                        f"WHERE p.id IN ({marks})",
                        page_ids,
                    ).fetchall()
                else:
                    row_sums = ",".join(
                        f"SUM({field}) AS {field}" for field in row_bucket_fields
                    )
                    page_totals = (
                        f"WITH t AS (SELECT pool_id,{row_sums} FROM {bucket_source} "
                        f"WHERE pool_id IN ({marks}) GROUP BY pool_id) "
                    )
                    raw_rows = conn.execute(
                        page_totals
                        + "SELECT p.*,s.price,s.price0_usd,s.price1_usd,"
                        "s.timestamp AS last_event_at,"
                        "s.liquidity AS active_liquidity,"
                        "s.fee_ppm AS current_fee,c.timestamp AS created_at,"
                        + ",".join(f"t.{field}" for field in row_bucket_fields)
                        + " FROM pools p LEFT JOIN t ON t.pool_id=p.id "
                        "LEFT JOIN lp_pool_state s ON s.pool_id=p.id "
                        "LEFT JOIN blocks c ON c.number=p.created_block "
                        f"WHERE p.id IN ({marks})",
                        [*bucket_args, *page_ids, *page_ids],
                    ).fetchall()
                by_id = {str(row["id"]): row for row in raw_rows}
                rows = [by_id[pool_id] for pool_id in page_ids if pool_id in by_id]
            else:
                rows = []
            capital = self.book.pool_stats([row["id"] for row in rows])
            baseline_row = conn.execute(
                "SELECT block_number FROM events WHERE timestamp<=? "
                "ORDER BY timestamp DESC,block_number DESC,tx_index DESC,log_index DESC LIMIT 1",
                (start,),
            ).fetchone()
            baseline_block = int(baseline_row[0]) if baseline_row is not None else None
            result = []
            for row in rows:
                row = dict(row)
                if bucket_frame is not None:
                    aggregate = bucket_frame.aggregates.get(row["id"])
                    for field in row_bucket_fields:
                        row[field] = (
                            aggregate[_BUCKET_INDEX[field]]
                            if aggregate is not None else 0
                        )
                else:
                    for field in row_bucket_fields:
                        row[field] = row.get(field) or 0
                stats = capital.get(row["id"], {})
                risks = []
                if not coverage["complete"]:
                    risks.append("partial window history")
                if row["priced_swaps"] < row["swaps"]:
                    risks.append("unpriced swaps")
                if row.get("hook") and row["hook"] != NATIVE:
                    risks.append("hook behavior requires review")
                if row["protocol"] == "v4":
                    risks.append("singleton pool; manager balance is not TVL")
                if row.get("factory") not in (UNISWAP_V3_FACTORY,) and row["protocol"] != "v4":
                    risks.append("non-canonical factory; verify token and fee semantics")
                complete_inventory = bool(stats.get("complete_inventory"))
                if row["protocol"] == "v2":
                    reserve = conn.execute(
                        "SELECT reserve0,reserve1 FROM lp_v2_reserve_samples WHERE pool_id=? "
                        "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT 1", (row["id"],),
                    ).fetchone()
                    if reserve is not None:
                        tvl = _basket(reserve["reserve0"], reserve["reserve1"], row, row["price0_usd"], row["price1_usd"])
                        complete_inventory = tvl is not None
                        stats = {**stats, "observed_principal_usd": tvl, "observed_active_tvl_usd": tvl}
                tvl = stats.get("observed_principal_usd") if complete_inventory else None
                tvl_basis = ("canonical V2 Sync reserves" if row["protocol"] == "v2"
                             else "complete indexed position principal; fees excluded") if tvl is not None else None
                tvl_block = None
                if row["protocol"] == "v3":
                    balance = conn.execute(
                        "SELECT b.*,k.timestamp FROM pool_balances b JOIN blocks k "
                        "ON k.number=b.block_number AND k.hash=b.block_hash WHERE b.pool_id=? "
                        "ORDER BY b.block_number DESC LIMIT 1", (row["id"],),
                    ).fetchone()
                    if balance is not None:
                        sample = self.prices.sample_at_or_before(
                            conn, row, (balance["block_number"], 2**63 - 1, 2**63 - 1),
                        )
                        mark = {"block_number": balance["block_number"], "tx_index": 2**63 - 1,
                                "log_index": 2**63 - 1, "timestamp": balance["timestamp"]}
                        price0, price1, _ = self.prices._quote(conn, row, mark, sample["price"] if sample else None)
                        value = _basket(balance["balance0"], balance["balance1"], row, price0, price1)
                        if value is not None:
                            tvl, tvl_block = value, balance["block_number"]
                            tvl_basis = "canonical block-pinned pool token balances; includes unsettled fees"
                sample_table = "lp_v2_reserve_samples" if row["protocol"] == "v2" else "lp_price_samples"
                if baseline_block is None:
                    baseline = conn.execute(
                        f"SELECT price,timestamp FROM {sample_table} WHERE pool_id=? "
                        "ORDER BY block_number,tx_index,log_index LIMIT 1", (row["id"],),
                    ).fetchone()
                else:
                    baseline = self.prices.sample_at_or_before(
                        conn, row, (baseline_block, 2**63 - 1, 2**63 - 1),
                    )
                    if baseline is None:
                        baseline = conn.execute(
                            f"SELECT price,timestamp FROM {sample_table} WHERE pool_id=? AND block_number>=? "
                            "ORDER BY block_number,tx_index,log_index LIMIT 1",
                            (row["id"], baseline_block),
                        ).fetchone()
                change = None
                if baseline and baseline["price"] and row.get("price") is not None:
                    change = _number((row["price"] / baseline["price"] - 1) * 100)
                result.append({
                    "id": row["id"], "pair": self._pair(row), "protocol": row["protocol"],
                    "token0": self._token(row, 0), "token1": self._token(row, 1),
                    "fee_ppm": row.get("current_fee") if row.get("current_fee") is not None else row.get("fee_ppm"),
                    "tvl_usd": tvl, "tvl_basis": tvl_basis, "tvl_block": tvl_block,
                    "active_tvl_usd": stats.get("observed_active_tvl_usd") if complete_inventory else None,
                    "observed_active_tvl_usd": stats.get("observed_active_tvl_usd"),
                    "observed_principal_usd": stats.get("observed_principal_usd"),
                    "active_liquidity": row.get("active_liquidity"),
                    "volume_usd": row["volume_usd"] if row["priced_swaps"] else None,
                    "fees_usd": row["fees_usd"] if row["priced_fees"] else None,
                    "swaps": int(row["swaps"]), "adds": int(row["adds"]), "removes": int(row["removes"]),
                    "net_deposits_usd": row["deposit_usd"] - row["withdrawal_usd"] if row["priced_flows"] else None,
                    "lp_count": stats.get("lp_count"), "price": row.get("price"), "price_change_pct": change,
                    "price_change_from": baseline["timestamp"] if baseline else None,
                    "created_at": row.get("created_at"), "created_block": row.get("created_block"),
                    "last_event_at": row.get("last_event_at"), "risks": risks,

                    "coverage": {**coverage, "inventory_complete": complete_inventory,
                                 "priced_swaps": int(row["priced_swaps"]), "swaps": int(row["swaps"]),
                                 "fees_basis": "gross trading-fee estimate, not LP net earnings"},
                })
            return {
                "rows": result, "total": total, "window": execution_name,
                "sort": sort, "order": order, "coverage": coverage,
                "revision": snapshot_revision,
                "aggregate_revision": (
                    execution.get("aggregate_revision", snapshot_revision)
                ),
                "events_revision": (
                    bucket_frame.events_revision
                    if bucket_frame is not None else snapshot_events_revision
                ),
                "epoch": int(status.get("epoch") or 0),
                "as_of": status["as_of"],
            }

        def execution_for(status, execution_name, start, end, coverage):
            bucket_source, bucket_args = self._bucket_source(
                start, end, by_pool=True,
            )
            revision = int(status.get("revision") or 0)
            return {
                "status": status,
                "name": execution_name,
                "start": start,
                "end": end,
                "coverage": coverage,
                "bucket_source": bucket_source,
                "bucket_args": bucket_args,
                "revision": revision,
                "events_revision": int(status.get("events_revision") or 0),
                "pool_metadata_token": (
                    revision, self.store.pool_metadata_token,
                ),
                "owner_revision": self.book.owners_revision,
            }

        def load():
            if aggregate_fields is not None:
                while True:
                    status = self.status()
                    execution_name, start, end, _coverage = self._window(
                        params, status,
                    )
                    bucket_frame = self._bucket_aggregates(
                        execution_name, status, start, end,
                    )
                    same_epoch = False
                    with self.store.reader_snapshot() as conn:
                        page_status = self._load_status()
                        same_epoch = (
                            int(page_status.get("epoch") or 0)
                            == bucket_frame.epoch
                        )
                        if same_epoch:
                            included_status = {
                                **page_status,
                                "epoch": bucket_frame.epoch,
                                "as_of": bucket_frame.as_of,
                            }
                            execution = execution_for(
                                included_status, execution_name,
                                bucket_frame.start, bucket_frame.end,
                                bucket_frame.coverage,
                            )
                            # The frame is reused while events stand still,
                            # but the page body also carries pool metadata
                            # and balances that bump the store revision on
                            # their own. Publication identity must follow
                            # the page snapshot; the frame stays provenance.
                            execution["aggregate_revision"] = bucket_frame.revision
                            result = materialize(
                                conn, bucket_frame, execution,
                            )
                    if not same_epoch:
                        continue
                    if int(self.status().get("epoch") or 0) == bucket_frame.epoch:
                        return result
            with self.store.reader_snapshot() as conn:
                status = self._load_status()
                execution_name, start, end, coverage = self._window(
                    params, status,
                )
                execution = execution_for(
                    status, execution_name, start, end, coverage,
                )
                return materialize(conn, None, execution)

        return self._cached(
            ("pools", name, where, *filters, sort, order, limit, offset),
            load,
            ttl=WINDOW_CACHE_TTL[name],
            epoch=int(request_status.get("epoch") or 0),
            executor=self._summary_executor,
        )

    @staticmethod
    def _token(row, side):
        address = row.get(f"token{side}")
        symbol = row.get(f"symbol{side}")
        decimals = row.get(f"decimals{side}")
        if symbol is not None and decimals is not None:
            metadata_state = "complete"
        elif symbol is not None or decimals is not None:
            metadata_state = "partial"
        else:
            metadata_state = "unavailable"
        return {
            "address": address,
            "symbol": symbol,
            "decimals": decimals,
            "metadata_state": metadata_state,
        }

    @staticmethod
    def _pair(row):
        token0, token1 = row.get("token0"), row.get("token1")
        if token0 is None or token1 is None:
            return str(row.get("pool_id") or row.get("id") or "unresolved pool")
        return f"{row.get('symbol0') or token0} / {row.get('symbol1') or token1}"

    @staticmethod
    def _block_at(conn, timestamp, low, high):
        while low < high:
            middle = (low + high) // 2
            row = conn.execute("SELECT timestamp FROM blocks WHERE number=?", (middle,)).fetchone()
            if row is None or int(row[0]) < timestamp:
                low = middle + 1
            else:
                high = middle
        return low

    @staticmethod
    def _dislocation_tradeable(row):
        if row["protocol"] == "v2":
            return int(row["reserve0"] or 0) > 0 and int(row["reserve1"] or 0) > 0
        return int(row["liquidity"] or 0) > 0 and _tradeable_sqrt(row["sqrt_price_x96"])

    @staticmethod
    def _dislocation_depth(row, ratio):
        if ratio <= 0:
            return None
        move = math.sqrt(ratio)
        if row["protocol"] == "v2":
            if row.get("reserve0") is None or row.get("reserve1") is None:
                return None
            amount0 = int(row["reserve0"]) * abs(1 / move - 1)
            amount1 = int(row["reserve1"]) * abs(move - 1)
        else:
            liquidity = int(row["liquidity"] or 0)
            sqrt = int(row["sqrt_price_x96"] or 0)
            if liquidity <= 0 or sqrt <= 0:
                return None
            target = sqrt * move
            amount1 = liquidity * abs(target - sqrt) / 2 ** 96
            amount0 = liquidity * 2 ** 96 * abs(sqrt - target) / (sqrt * target)
        for amount, side in ((amount1, 1), (amount0, 0)):
            usd, decimals = row.get(f"price{side}_usd"), row.get(f"decimals{side}")
            if usd and decimals is not None:
                return amount / 10 ** int(decimals) * float(usd)
        return None

    def dislocations(self, params):
        status = self.status()
        try:
            min_bps = float(params.get("min_bps") or 30)
            min_depth_usd = float(params.get("min_depth_usd") or 100)
            max_age_s = int(params.get("max_age_s") or 3600)
            raw_stale = params.get("max_stale_s")
            max_stale_s = 86_400 if raw_stale in (None, "") else int(raw_stale)
        except (TypeError, ValueError) as exc:
            raise ValueError("min_bps and min_depth_usd must be numbers, max_age_s and max_stale_s integers") from exc
        if not 0 <= min_bps <= 100_000:
            raise ValueError("min_bps must be between 0 and 100000")
        if min_depth_usd < 0:
            raise ValueError("min_depth_usd must not be negative")
        max_age_s = min(86_400, max(60, max_age_s))
        max_stale_s = max(0, max_stale_s)
        limit, offset = self._page(params)
        where, filters = self._filters(params)
        token = str(params.get("token") or "").lower()
        if token:
            if len(token) != 42 or not token.startswith("0x"):
                raise ValueError("token must be a 20-byte address")
            where += " AND (p.token0=? OR p.token1=?)"
            filters = [*filters, token, token]
        sort = str(params.get("sort") or "net")
        if sort not in ("net", "spread", "depth"):
            raise ValueError("sort must be net, spread or depth")
        head_block = int(status.get("indexed_head") or 0)
        head_timestamp = int(status.get("history_to") or time.time())
        since = head_timestamp - max_age_s

        def load():
            with self.store.reader_snapshot() as conn:
                oldest = conn.execute("SELECT MIN(number) FROM blocks").fetchone()[0]
                since_block = self._block_at(conn, since, int(oldest or 0), head_block)
                groups: dict[tuple[str, str], list[dict]] = {}
                for row in conn.execute(
                    "WITH active AS (SELECT DISTINCT p.token0,p.token1 FROM lp_pool_state s "
                    "JOIN pools p ON p.id=s.pool_id "
                    f"WHERE s.block_number>=? AND s.price>0 AND {where}) "
                    "SELECT p.*,s.block_number AS state_block,s.timestamp,s.sqrt_price_x96,s.tick,"
                    "s.liquidity,s.price,s.price0_usd,s.price1_usd,"
                    "COALESCE(s.fee_ppm,p.fee_ppm) AS current_fee,"
                    "CASE WHEN p.protocol='v2' THEN (SELECT r.reserve0 FROM lp_v2_reserve_samples r "
                    "WHERE r.pool_id=p.id ORDER BY r.block_number DESC,r.tx_index DESC,r.log_index DESC LIMIT 1) "
                    "END AS reserve0,"
                    "CASE WHEN p.protocol='v2' THEN (SELECT r.reserve1 FROM lp_v2_reserve_samples r "
                    "WHERE r.pool_id=p.id ORDER BY r.block_number DESC,r.tx_index DESC,r.log_index DESC LIMIT 1) "
                    "END AS reserve1 "
                    "FROM active a JOIN pools p ON p.token0=a.token0 AND p.token1=a.token1 "
                    "JOIN lp_pool_state s ON s.pool_id=p.id "
                    f"WHERE s.price>0 AND {where}",
                    [since_block, *filters, *filters],
                ):
                    row = dict(row)
                    if self._dislocation_tradeable(row):
                        groups.setdefault((row["token0"], row["token1"]), []).append(row)
                rows = []
                for pools in groups.values():
                    if max_stale_s:
                        pools = [
                            row for row in pools
                            if head_timestamp - int(row["timestamp"]) <= max_stale_s
                        ]
                    if len(pools) < 2:
                        continue
                    buy = min(pools, key=lambda row: row["price"])
                    sell = max(pools, key=lambda row: row["price"])
                    spread_bps = (sell["price"] / buy["price"] - 1) * 10_000
                    if spread_bps < min_bps:
                        continue
                    mid = math.sqrt(buy["price"] * sell["price"])
                    for row in pools:
                        row["depth_usd"] = self._dislocation_depth(row, mid / row["price"])
                    depths = (buy["depth_usd"], sell["depth_usd"])
                    depth = min(depths) if None not in depths else None
                    if min_depth_usd and (depth is None or depth < min_depth_usd):
                        continue
                    fees = (buy["current_fee"], sell["current_fee"])
                    fee_bps = sum(fees) / 100 if None not in fees else None
                    legs = sorted(
                        (self._dislocation_leg(row, head_timestamp) for row in pools),
                        key=lambda leg: (leg["depth_usd"] is not None, leg["depth_usd"] or 0),
                        reverse=True,
                    )
                    rows.append({
                        "pair": self._pair(buy),
                        "token0": self._token(buy, 0), "token1": self._token(buy, 1),
                        "pool_count": len(pools), "spread_bps": spread_bps,
                        "fee_bps": fee_bps,
                        "net_bps": spread_bps - fee_bps if fee_bps is not None else None,
                        "depth_usd": depth,
                        "buy": self._dislocation_leg(buy, head_timestamp),
                        "sell": self._dislocation_leg(sell, head_timestamp),
                        "pools": legs[:25], "pools_omitted": max(0, len(legs) - 25),
                    })
                keys = {
                    "net": lambda row: (row["net_bps"] is not None, row["net_bps"] or 0, row["spread_bps"]),
                    "spread": lambda row: row["spread_bps"],
                    "depth": lambda row: (row["depth_usd"] is not None, row["depth_usd"] or 0),
                }
                rows.sort(key=keys[sort], reverse=True)
                return {
                    "rows": rows[offset:offset + limit], "total": len(rows),
                    "min_bps": min_bps, "min_depth_usd": min_depth_usd, "max_age_s": max_age_s,
                    "max_stale_s": max_stale_s,
                    "sort": sort, "since_block": since_block, "head_block": head_block,
                    "revision": int(status.get("revision") or 0),
                    "epoch": int(status.get("epoch") or 0), "as_of": status["as_of"],
                    "coverage": {
                        "pairs_scanned": len(groups),
                        "price_basis": "token1 per token0 from the last indexed sqrtPriceX96 or V2 reserves; "
                                       "mid price, not an executable quote",
                        "spread_basis": "max pool price over min pool price across the pair; "
                                        "fee_bps is the two pools' configured fee, net_bps ignores gas and slippage",
                        "depth_basis": "USD needed to move a leg to the geometric mid assuming no tick "
                                       "crossing (V3/V4) or constant product (V2); row depth is the thinner leg",
                        "pricing_basis": PRICING_BASIS,
                        "pair_selection": "pairs with at least one priced pool state since since_block; "
                                          "pools with zero active liquidity or reserves are excluded; "
                                          "legs whose last indexed state is older than max_stale_s "
                                          "(default 86400) are excluded before buy/sell selection",
                    },
                }
        return self._cached(
            (
                "dislocations", min_bps, min_depth_usd,
                max_age_s, max_stale_s, where, *filters, sort, limit, offset,
            ),
            load, ttl=2.0, epoch=int(status.get("epoch") or 0),
        )

    @staticmethod
    def _dislocation_leg(row, head_timestamp):
        return {
            "id": row["id"], "protocol": row["protocol"], "address": row.get("address"),
            "fee_ppm": row.get("current_fee"), "tick_spacing": row.get("tick_spacing"),
            "hook": row.get("hook"), "price": row["price"],
            "sqrt_price_x96": row.get("sqrt_price_x96"), "tick": row.get("tick"),
            "liquidity": row.get("liquidity"),
            "reserve0": row.get("reserve0"), "reserve1": row.get("reserve1"),
            "price0_usd": row.get("price0_usd"), "price1_usd": row.get("price1_usd"),
            "depth_usd": row.get("depth_usd"),
            "block_number": row["state_block"], "timestamp": row["timestamp"],
            "age_s": max(0, head_timestamp - int(row["timestamp"])),
        }

    def search(self, params):
        query = str(params.get("q") or "").strip()[:128]
        try:
            limit = min(30, max(1, int(params.get("limit") or 30)))
        except (TypeError, ValueError) as exc:
            raise ValueError("limit must be an integer from 1 to 30") from exc
        rows, total = self.store.search(query, 30)
        source = self._catalog_source()
        signature = source[3] if source is not None else None
        catalog_rows, catalog_total = self.store.search_catalog(query, 30)
        catalog = self.store.catalog_search_status(signature)
        combined = []
        seen = set()
        for position, row in enumerate([*rows, *catalog_rows]):
            key = (str(row.get("kind") or ""), str(row.get("id") or ""))
            if key in seen:
                continue
            seen.add(key)
            combined.append((position, row))
        duplicate_count = len(rows) + len(catalog_rows) - len(seen)
        exact = query.strip().lower()
        label_shape = "".join(character for character in exact if character.isalnum())
        kind_rank = {
            "pool": 0, "transaction": 0, "token": 1, "position": 2,
            "protocol": 3, "owner": 4, "custody": 5,
        }
        combined.sort(key=lambda item: (
            str(item[1].get("id") or "").lower() != exact,
            "".join(character for character in str(item[1].get("label") or "").lower()
                    if character.isalnum()) != label_shape,
            kind_rank.get(str(item[1].get("kind") or ""), 9),
            item[0],
        ))
        status = self.status()
        migration = self.store.search_index_status()
        catalog_ready = catalog["ready"] if source is not None else True
        return {
            "rows": [row for _position, row in combined[:limit]],
            "total": max(len(seen), total + catalog_total - duplicate_count),
            "coverage": {
                "basis": "canonical durable LP index plus verified workbench census",
                "indexed_only": True,
                "complete": False,
                "state": "ready" if migration["ready"] and catalog_ready else "warming",
                "phase": migration["phase"] if not migration["ready"] else catalog["state"],
                "ready": migration["ready"] and catalog_ready,
                "indexed_through_event": migration["indexed_through_event"],
                "events_total": migration["events_total"],
                "catalog_pools_indexed": catalog["indexed_pools"],
                "catalog_pools_total": sum(source[2].values()) if source is not None else 0,
                "error": self._search_error,
                "categories": [
                    "pools", "tokens", "protocols", "owners", "custodies",
                    "transactions", "positions",
                ],
                "indexed_head": status.get("indexed_head"),
                "history_from": status.get("history_from"),
                "history_to": status.get("history_to"),
                "caveat": "Only verified catalog or durably indexed chain entities are returned",
            },
        }

    def _current_event_view(
            self, raw: Mapping[str, Any],
            pool_cache: dict[str, dict[str, Any] | None] | None = None,
    ) -> dict[str, Any]:
        event = dict(raw)
        pool = self._current_pool_metadata(event, pool_cache)
        if pool:
            event = self.prices.value_current(event, pool)
        event.pop("pool", None)
        if pool:
            event["pool_fee_ppm"], event["pool_fee_basis"] = _static_pool_fee(pool)
            for key in (
                "pool_id", "protocol", "token0", "token1", "symbol0", "symbol1",
                "decimals0", "decimals1",
            ):
                source_key = "id" if key == "pool_id" else key
                if event.get(key) is None and pool.get(source_key) is not None:
                    event[key] = pool[source_key]
        event["pair"] = self._pair(event)
        event["token0"], event["token1"] = self._token(event, 0), self._token(event, 1)
        event["data"] = {
            key: value for key, value in _data(event.get("data")).items()
            if (value is None or isinstance(value, (str, int, float, bool)))
            and (not isinstance(value, str) or len(value) <= 512)
        }
        cashflows = (event.get("cashflow0"), event.get("cashflow1"))
        amounts = (event.get("amount0"), event.get("amount1"))
        if event.get("flow_scope") == "transaction":
            event.setdefault("flow_complete", False)
            event.setdefault(
                "flow_qualification",
                "verified_receipt_transfer_logs_not_position_attributed",
            )
        elif all(value is not None for value in cashflows):
            event["flow_scope"] = "position_event"
            event["flow_complete"] = True
            event["flow_qualification"] = (
                event.get("accounting_basis") or "event_exact"
            )
        elif all(value is not None for value in amounts):
            event["flow_scope"] = "pool_event"
            event["flow_complete"] = True
            event["flow_qualification"] = (
                event.get("accounting_basis") or "pool_event_amounts"
            )
        else:
            event["flow_scope"] = "unknown"
            event["flow_complete"] = False
            event["flow_qualification"] = (
                event["data"].get("cashflow_basis")
                or event.get("accounting_basis")
                or "token_amounts_not_emitted_by_event"
            )
        deposit = event.get("deposit_usd")
        withdrawal = event.get("withdrawal_usd")
        event["size_usd"] = (
            deposit + withdrawal
            if deposit is not None and withdrawal is not None
            else event.get("volume_usd")
        )
        event["id"] = "current:" + ":".join((
            str(event.get("block_hash") or ""), str(event.get("tx_hash") or ""),
            str(event.get("log_index") or 0),
        ))
        event["lane"] = "current"
        event["qualification"] = "provisional_canonical"
        return event

    def _current_feed_rows(
            self, item: Mapping[str, Any],
    ) -> tuple[dict[str, Any], ...]:
        data = item.get("data") if isinstance(item.get("data"), Mapping) else {}
        key = (
            str(data.get("feed_epoch") or ""),
            int(item.get("sequence") or data.get("sequence") or 0),
            self.store.pool_metadata_token,
        )
        slot = key[1] % len(self._current_view_cache)
        entry = self._current_view_cache[slot]
        if entry is not None and entry[0] == key:
            return entry[1]
        with self._current_view_lock:
            entry = self._current_view_cache[slot]
            if entry is not None and entry[0] == key:
                return entry[1]
            pool_cache: dict[str, dict[str, Any] | None] = {}
            try:
                cached = tuple(
                    self._current_event_view(row, pool_cache)
                    for row in data.get("rows") or ()
                )
            finally:
                # A cache miss may consult durable price marks. The connection
                # must not then live for the lifetime of an SSE worker thread.
                self.store.close_reader()
            self._current_view_cache[slot] = (key, cached)
            return cached

    def _current_event_matches(self, event: Mapping[str, Any], params) -> bool:
        kind = str(params.get("kind") or "lp")
        if kind == "lp" and event.get("kind") not in {"add", "remove", "collect"}:
            return False
        if kind not in {"lp", "all"}:
            raise ValueError("kind must be lp or all")
        protocol = str(params.get("protocol") or "").lower()
        if protocol and str(event.get("protocol") or "").lower() != protocol:
            return False
        pool = str(params.get("pool") or "").lower()
        if pool and str(event.get("pool_id") or "").lower() != pool:
            return False
        owner = str(params.get("owner") or "").lower()
        if owner and owner not in {
            str(event.get("owner") or "").lower(),
            str(event.get("custody") or "").lower(),
        }:
            return False
        query = str(params.get("q") or "").strip().lower()[:128]
        if query:
            haystack = " ".join(str(event.get(key) or "").lower() for key in (
                "pool_id", "pair", "protocol", "owner", "custody", "tx_hash",
                "position_key", "token_id",
            ))
            if query not in haystack:
                return False
        return True

    def stream_updates(self, params, after=0, feed_epoch=None):
        updates = self.indexer.feed_updates(after, feed_epoch)
        channel = str(params.get("channel") or "both").lower()
        if channel not in {"both", "heads", "activity"}:
            raise ValueError("channel must be heads or activity")
        output = []
        for item in updates["events"]:
            event_name = item.get("event")
            if channel == "heads" and event_name == "activity":
                continue
            if channel == "activity" and event_name == "block":
                continue
            if item.get("event") != "activity":
                output.append(item)
                continue
            data = dict(item["data"])
            rows = self._current_feed_rows(item)
            rows = [row for row in rows if self._current_event_matches(row, params)]
            if rows:
                data["rows"] = rows
                output.append({**item, "data": data})
        return {**updates, "events": output}

    def wait_stream(self, after, timeout=1.0):
        return self.indexer.wait_feed(after, timeout)

    def tape(self, params, *, _status=None):
        status = _status if _status is not None else self.status()
        name, start, end, coverage = self._window(params, status)
        limit, _ = self._page(params, 100)
        where, args = self._filters({**params, "q": ""})
        conditions = [where]
        query = str(params.get("q") or "").strip().lower()[:128]
        if query:
            pool_where, pool_args = self._filters({"q": query})
            term = "%" + query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            columns = ("owner", "custody", "tx_hash", "position_key", "token_id")
            event_where = " OR ".join(f"e.{column} LIKE ? ESCAPE '\\'" for column in columns)
            conditions.append(f"({pool_where} OR {event_where})")
            args.extend([*pool_args, *([term] * len(columns))])
        kind = str(params.get("kind") or "lp")
        if kind == "lp":
            conditions.append("(e.kind IN ('add','remove','collect') OR "
                              "(e.kind='checkpoint' AND e.position_key IS NOT NULL))")
            conditions.append("e.kind<>'checkpoint'")
        elif kind != "all":
            raise ValueError("kind must be lp or all")
        pool = str(params.get("pool") or "").lower()[:66]
        if pool:
            conditions.append("e.pool_id=?")
            args.append(pool)
        owner = str(params.get("owner") or "").lower()[:66]
        before = params.get("before")
        if before:
            # Cursor identifies a row, but chronological order is block/tx/log.
            # A backfilled high insertion id must never jump ahead of live data.
            row = self.store.read().execute("SELECT block_number,tx_index,log_index FROM events WHERE id=?", (int(before),)).fetchone()
            if row is None:
                raise ValueError("tape cursor is no longer canonical; reload the snapshot")
            conditions.append("(e.block_number,e.tx_index,e.log_index)<(?,?,?)")
            args.extend(row)
        snapshot_revision = int(status.get("revision") or 0)
        snapshot_events_revision = int(status.get("events_revision") or 0)
        snapshot_pool_metadata_token = self.store.pool_metadata_token
        snapshot_epoch = int(status.get("epoch") or 0)
        # Canonical-order indexes let LIMIT stop before unrelated history.
        # Owner/custody are separate because COALESCE(owner,custody) means
        # custody participates only when owner is NULL.
        event_source = "events e INDEXED BY events_block_idx"
        if owner:
            event_source = None
        elif pool:
            event_source = "events e INDEXED BY lp_events_pool_order"
        elif kind == "lp":
            event_source = "events e INDEXED BY events_lp_order_idx"
        cache_args = (owner, *args)
        window_floor = None
        if start:
            # Event timestamps come from canonical block headers and increase
            # with block order. Resolve the moving wall-clock boundary to an
            # event block so repeated reads share a stable cache key until an
            # event actually enters or leaves the window. Keep the timestamp
            # predicate as an independent guard on the requested boundary.
            floor = self.store.read().execute(
                "SELECT block_number FROM events INDEXED BY lp_events_time "
                "WHERE timestamp>=? ORDER BY timestamp,block_number LIMIT 1",
                (start,),
            ).fetchone()
            conditions.append("e.timestamp>=?")
            args.append(start)
            if floor is None:
                return {
                    "rows": [], "cursor": None, "coverage": coverage,
                    "revision": snapshot_revision, "epoch": snapshot_epoch,
                }
            window_floor = int(floor["block_number"])
            conditions.append("e.block_number>=?")
            args.append(window_floor)

        def materialize(connection):
            selected_columns = (
                "e.id,e.block_number,e.tx_index,e.log_index "
            )
            selected_where = " AND ".join(conditions)
            if owner:
                selection = (
                    "SELECT " + selected_columns
                    + "FROM events e INDEXED BY events_owner_order_idx "
                    "LEFT JOIN pools p ON p.id=e.pool_id WHERE "
                    + selected_where + " AND e.owner=? UNION ALL "
                    "SELECT " + selected_columns
                    + "FROM events e INDEXED BY events_custody_order_idx "
                    "LEFT JOIN pools p ON p.id=e.pool_id WHERE "
                    + selected_where
                    + " AND e.owner IS NULL AND e.custody=? "
                    "ORDER BY block_number DESC,tx_index DESC,log_index DESC LIMIT ?"
                )
                query_args = [*args, owner, *args, owner, limit]
            else:
                selection = (
                    "SELECT " + selected_columns + f"FROM {event_source} "
                    "LEFT JOIN pools p ON p.id=e.pool_id WHERE "
                    + selected_where
                    + " ORDER BY e.block_number DESC,e.tx_index DESC,"
                    "e.log_index DESC LIMIT ?"
                )
                query_args = [*args, limit]
            rows = connection.execute(
                "WITH selected AS MATERIALIZED (" + selection + ") "
                "SELECT e.*,p.token0,p.token1,p.symbol0,p.symbol1,"
                "p.decimals0,p.decimals1,p.protocol AS pool_protocol,"
                "p.fee_ppm AS pool_fee_raw FROM selected s "
                "JOIN events e ON e.id=s.id "
                "LEFT JOIN pools p ON p.id=e.pool_id "
                "ORDER BY s.block_number DESC,s.tx_index DESC,s.log_index DESC",
                query_args,
            ).fetchall()
            output = []
            for raw in rows:
                event = dict(raw)
                event["pool_fee_ppm"], event["pool_fee_basis"] = _static_pool_fee({
                    "protocol": event.pop("pool_protocol", event.get("protocol")),
                    "fee_ppm": event.pop("pool_fee_raw", None),
                })
                event["pair"] = self._pair(event)
                event["token0"], event["token1"] = self._token(event, 0), self._token(event, 1)
                event["data"] = {
                    key: value for key, value in _data(event["data"]).items()
                    if value is None or isinstance(value, (str, int, float, bool))
                }
                for key in ("fees_scope", "fees_qualification", "fees_basis"):
                    if event.get(key) is None and event["data"].get(key) is not None:
                        event[key] = event["data"][key]
                event["size_usd"] = (
                    event["deposit_usd"] + event["withdrawal_usd"]
                    if event["deposit_usd"] is not None and event["withdrawal_usd"] is not None
                    else event["volume_usd"]
                )
                output.append(event)
            return {"rows": output, "cursor": output[-1]["id"] if output else None}

        def load():
            with self.store.reader_snapshot() as connection:
                return materialize(connection)

        # Durable event and pool-metadata versions identify when these rows can
        # change. The response still carries the current revision and coverage.
        materialized = self._cached_query(
            (
                "tape", snapshot_events_revision, snapshot_pool_metadata_token,
                name, *conditions, *cache_args, window_floor, limit,
            ),
            load, epoch=snapshot_epoch,
        )
        return {
            **materialized, "coverage": coverage, "revision": snapshot_revision,
            "epoch": snapshot_epoch,
        }

    @staticmethod
    def _owners_result_sort(
            rows: list[dict[str, Any]], sort_key: str,
    ) -> None:
        field = {
            "fees": "fees_usd", "gross": "gross_pnl_usd",
            "gas": "gas_usd", "win": "win_rate", "volume": "volume_usd",
            "activity": "_activity_at",
        }.get(sort_key, "net_pnl_usd")
        rows.sort(
            key=lambda row: (
                row.get(field) is not None,
                row.get(field) if row.get(field) is not None else -math.inf,
                row.get("_activity_order") or (0, 0, 0),
                row.get("owner") or row.get("custody") or "",
            ),
            reverse=True,
        )

    @staticmethod
    def _current_only_owner(row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "owner": row.get("owner"), "custody": row.get("custody"),
            "identity_basis": row.get("identity_basis"),
            "positions": None, "open_positions": None, "closed_episodes": None,
            "fees_usd": None, "observed_collected_fees_usd": None,
            "volume_usd": None, "gross_pnl_usd": None,
            "gas_usd": None, "net_pnl_usd": None, "win_rate": None,
            "coverage": {
                "qualified": False, "cost_qualified": False,
                "complete_episodes": None, "episodes": None,
                "reasons": [
                    "current_activity_only", "durable_accounting_pending",
                ],
            },
            "activity": dict(row["activity"]),
            "_activity_at": row["activity"].get("timestamp"),
            "_activity_order": row.get("_activity_order") or (0, 0, 0),
        }

    @staticmethod
    def _owner_projection_params(params: Mapping[str, Any]) -> dict[str, Any]:
        window = str(params.get("window") or "24h").lower()
        if window not in WINDOWS:
            raise ValueError("window must be 1h, 24h, 7d, 30d or all")
        protocol = str(params.get("protocol") or "").lower()
        if protocol and protocol not in {"v2", "v3", "v4"}:
            raise ValueError("protocol must be v2, v3 or v4")
        identity_scope = str(params.get("identity_scope") or "all").lower()
        if identity_scope not in {"all", "wallets", "custody"}:
            raise ValueError("identity_scope must be all, wallets or custody")
        raw_limit = params.get("owner_limit", params.get("limit", 50))
        raw_sort = params.get("owner_sort", params.get("sort", "net_pnl"))
        try:
            limit = max(1, min(200, int(raw_limit or 50)))
            offset = max(0, int(params.get("offset") or 0))
        except (TypeError, ValueError) as exc:
            raise ValueError("owner limit and offset must be integers") from exc
        return {
            "window": window,
            "protocol": protocol,
            "identity_scope": identity_scope,
            "pool": str(
                params.get("pool") or params.get("pool_id") or ""
            ).lower(),
            "q": str(params.get("q") or "").strip().lower()[:128],
            "sort": str(raw_sort or "net_pnl").lower(),
            "limit": limit,
            "offset": offset,
        }

    def _owner_candidates(
            self, params: Mapping[str, Any],
    ) -> tuple[dict[str, Any], int]:
        """Prefer the accounting lane's rollup; fall back to the live aggregate.

        A rollup envelope is versioned by the book revision it was read at,
        not the lagging revision it was built from, so it stays fresh until
        the book publishes again.
        """
        rollup = getattr(self.book, "owner_activity", None)
        if rollup is not None and not params["pool"] and not params["q"]:
            revision = int(self.book.owners_revision)
            candidates = rollup(
                params["window"], protocol=params["protocol"],
                identity_scope=params["identity_scope"],
            )
            if candidates is not None:
                return candidates, revision
        candidates = self.book.owner_candidates(params)
        return candidates, int(candidates["accounting_revision"])

    def _owners_result(
            self, params: Mapping[str, Any],
    ) -> tuple[tuple[int, int, int, int], float | None, dict[str, Any]]:
        candidates, financial_version = self._owner_candidates(params)
        current = self._current_owner_snapshot(params)
        rows = list(candidates["rows"])
        by_identity: dict[
            tuple[str | None, str | None], list[int]
        ] = {}
        for index, row in enumerate(rows):
            by_identity.setdefault(
                (row.get("owner"), row.get("custody")), [],
            ).append(index)
        for current_row in current["rows"]:
            identity = (
                current_row.get("owner"), current_row.get("custody"),
            )
            matches = by_identity.get(identity)
            if not matches:
                added = self._current_only_owner(current_row)
                rows.append(added)
                by_identity[identity] = [len(rows) - 1]
                continue
            current_at = int(current_row["activity"].get("timestamp") or 0)
            for index in matches:
                row = rows[index]
                durable_at = int(row.get("_activity_at") or 0)
                if current_at >= durable_at:
                    rows[index] = {
                        **row,
                        "activity": dict(current_row["activity"]),
                        "_activity_at": current_at,
                        "_activity_order": current_row.get("_activity_order"),
                    }
        identity_scope = params.get("identity_scope", "all")
        if identity_scope == "wallets":
            rows = [row for row in rows if row.get("owner")]
        elif identity_scope == "custody":
            rows = [row for row in rows if not row.get("owner") and row.get("custody")]
        query = str(params.get("q") or "").strip().lower()[:128]
        if query:
            identity_matches = [
                row for row in rows
                if query in str(
                    row.get("owner") or row.get("custody") or ""
                ).lower()
            ]
            if identity_matches:
                rows = identity_matches
        self._owners_result_sort(
            rows, str(params.get("sort") or "net_pnl").lower(),
        )
        limit = int(params["limit"])
        offset = int(params["offset"])
        selected = self.book.decorate_owner_activity(
            rows[offset:offset + limit], params,
        )
        self.book.decorate_owner_financial_state(selected, params)
        accounting_as_of = candidates.get("accounting_as_of")
        for row in selected:
            if not isinstance(row.get("activity"), Mapping):
                row["activity"] = {
                    "block_number": None, "timestamp": row.get("_activity_at"),
                    "pool_id": None, "pair": None, "kind": None,
                    "tx_hash": None, "event_count": 1,
                    "qualification": "durable_canonical_index",
                }
            through_order = row.pop("financial_through_order", None)
            financial_as_of = row.pop("financial_through_as_of", accounting_as_of)
            current_order = row.get("_activity_order")
            pending = bool(row.pop("financial_pending", False)) or (
                row["activity"].get("qualification") == "provisional_canonical"
                and (
                    not isinstance(through_order, Mapping)
                    or not current_order
                    or tuple(current_order) > tuple(
                        int(through_order.get(name) or 0)
                        for name in ("block_number", "tx_index", "log_index")
                    )
                )
            )
            row["coverage"] = {
                **row["coverage"],
                "reasons": list(row["coverage"].get("reasons") or ()),
                "post_accounting_activity": (
                    "pending" if pending else "accounted"
                ),
            }
            if pending and "post_accounting_activity_pending" not in row["coverage"]["reasons"]:
                row["coverage"]["reasons"].append(
                    "post_accounting_activity_pending"
                )
            row["financials"] = {
                "qualification": "durable_canonical_accounting",
                "as_of": financial_as_of,
                "through_order": through_order,
                "current_activity_included": False,
                "pending": pending,
            }
            row.pop("_activity_at", None)
            row.pop("_activity_order", None)
        activity_status = current["status"]
        coverage = dict(candidates["coverage"])
        indexed_head = coverage.get("indexed_head")
        if indexed_head is not None and int(activity_status.get("head") or 0) > int(indexed_head):
            coverage["state"] = "catching_up"
        coverage.update({
            "rows": len(selected),
            "qualified_rows": sum(
                bool(row["coverage"]["qualified"]) for row in selected
            ),
            "accounting_as_of": accounting_as_of,
            "current_activity": activity_status,
            "financials": {
                "qualification": "durable_canonical_accounting",
                "as_of": accounting_as_of,
                "current_stream_combined": False,
                "pending_rows": sum(
                    bool(row["financials"]["pending"]) for row in selected
                ),
            },
        })
        envelope = {
            "rows": selected, "total": len(rows), "coverage": coverage,
            "current_activity": activity_status,
            "accounting_as_of": accounting_as_of,
            "financial_revision": int(candidates["accounting_revision"]),
        }
        valid_until = min(
            (
                float(value) for value in (
                    current.get("valid_until"), candidates.get("valid_until"),
                )
                if value is not None
            ),
            default=None,
        )
        version = (
            financial_version, int(current["revision"]),
            int(activity_status["epoch"]), int(coverage.get("epoch") or 0),
        )
        return version, valid_until, envelope

    @staticmethod
    def _owner_view_key(params: Mapping[str, Any]) -> tuple[Any, ...]:
        return tuple(params.items())

    def _owner_target_revision(self) -> tuple[int, int, int, int]:
        financial_revision = self.book.owners_revision
        with self._current_activity_lock:
            activity_revision = self._current_activity_revision
            activity_epoch = self._current_activity_epoch
        durable_epoch = self.store.cursor_state("live")[1]
        return int(financial_revision), int(activity_revision), int(activity_epoch), durable_epoch

    def _fresh_owner_envelope(
            self, envelope: Mapping[str, Any],
    ) -> dict[str, Any]:
        current_activity = self._current_activity_status()
        captured = envelope["current_activity"]
        if (
            current_activity["revision"] != captured["revision"]
            or current_activity["epoch"] != captured["epoch"]
        ):
            return dict(envelope)
        coverage = {
            **envelope["coverage"],
            "current_activity": current_activity,
        }
        return {
            **envelope,
            "coverage": coverage,
            "current_activity": current_activity,
        }


    def _frame_read_task(self, read: Callable[..., Any], *args, **kwargs):
        """Release worker-owned cursors even when a Future retains an error."""
        try:
            return read(*args, **kwargs)
        except BaseException as exc:
            # Futures retain exception frames. Drop their completed locals so
            # abandoned SQLite cursors cannot keep a closed reader's WAL alive.
            traceback.clear_frames(exc.__traceback__)
            raise
        finally:
            self.store.close_reader()

    def _materialize_owner_projection(
            self, params: Mapping[str, Any],
    ) -> tuple[tuple[int, int, int, int], float | None, dict[str, Any]]:
        with self.store.reader_snapshot(_OWNER_SNAPSHOT_SECONDS):
            version, valid_until, envelope = self._owners_result(params)
        view_key = self._owner_view_key(params)
        with self._frame_lock:
            self._owner_result_revision += 1
            envelope = {**envelope, "revision": self._owner_result_revision}
            ready = (version, valid_until, envelope)
            self._owner_results[view_key] = ready
            self._owner_results.move_to_end(view_key)
            self._owner_last_started[view_key] = time.monotonic()
            while len(self._owner_results) > 64:
                stale_view, _ = self._owner_results.popitem(last=False)
                if ("owners", stale_view) not in self._frame_futures:
                    self._owner_last_started.pop(stale_view, None)
        return ready

    def _owner_projection(
            self, raw_params: Mapping[str, Any], *, wait: bool,
    ) -> dict[str, Any] | None:
        params = self._owner_projection_params(raw_params)
        view_key = self._owner_view_key(params)
        future_key = ("owners", view_key)
        while True:
            target = self._owner_target_revision()
            now = time.monotonic()
            wall_now = time.time()
            ready: tuple[
                tuple[int, int, int, int], float | None, dict[str, Any]
            ] | None = None
            pending: Future | None = None
            delay = 0.0
            leader = False
            failure: BaseException | None = None
            with self._frame_lock:
                pending = self._frame_futures.get(future_key)
                if pending is not None and pending.done():
                    self._frame_futures.pop(future_key, None)
                    try:
                        ready = pending.result()
                    except BaseException as exc:
                        failure = exc
                    pending = None
                cached = self._owner_results.get(view_key)
                if (
                    ready is None and cached is not None
                    and cached[0][2:] == target[2:]
                ):
                    self._owner_results.move_to_end(view_key)
                    ready = cached
                # A completed same-epoch envelope outranks a failed refresh:
                # the caller gets the last good rows and the next pass retries.
                if ready is not None:
                    failure = None
                needs_refresh = (
                    ready is None or ready[0] != target
                    or (ready[1] is not None and wall_now >= ready[1])
                )
                if (
                    needs_refresh and pending is None and failure is None
                    and not (ready is not None and self._warming())
                ):
                    earliest = self._owner_last_started.get(view_key, 0.0) + 1.0
                    delay = max(0.0, earliest - now)
                    if delay == 0.0:
                        if wait and ready is None:
                            pending = Future()
                            leader = True
                        else:
                            pending = self._frame_executor.submit(
                                self._frame_read_task,
                                self._materialize_owner_projection, dict(params),
                            )
                        self._frame_futures[future_key] = pending
                        self._owner_last_started[view_key] = now
            if failure is not None:
                raise failure
            if leader:
                assert pending is not None
                try:
                    pending.set_result(self._materialize_owner_projection(params))
                except BaseException as exc:
                    pending.set_exception(exc)
            if ready is None and wait and pending is not None:
                try:
                    ready = pending.result()
                finally:
                    with self._frame_lock:
                        if self._frame_futures.get(future_key) is pending:
                            self._frame_futures.pop(future_key, None)
            if ready is not None:
                version, _valid_until, envelope = ready
                # Continuous appends cannot starve completed, qualified snapshots.
                # A changed canonical branch still invalidates the whole result.
                if version[2:] != self._owner_target_revision()[2:]:
                    with self._frame_lock:
                        if self._owner_results.get(view_key) is ready:
                            self._owner_results.pop(view_key, None)
                    if not wait:
                        return None
                    continue
                fresh = self._fresh_owner_envelope(envelope)
                self.claims.request([
                    row["owner"] for row in fresh.get("rows", ()) if row.get("owner")
                ])
                return fresh
            if not wait:
                return None
            if delay:
                time.sleep(delay)

    def owners(self, params):
        result = self._owner_projection(params, wait=True)
        assert result is not None
        return result

    def poll_owners(self, params, after_revision=None):
        result = self._owner_projection(params, wait=False)
        if result is None:
            return None
        current = result.get("current_activity") or {}
        result_cursor = (
            int(result["revision"]), int(current.get("epoch") or 0),
        )
        if isinstance(after_revision, tuple):
            if after_revision == result_cursor:
                return None
        elif (
            after_revision is not None
            and int(after_revision) == result_cursor[0]
        ):
            return None
        return result

    def closed(self, params):
        self._window(params)
        return self._cached(
            ("closed", *sorted(params.items())),
            lambda: self.book.closed(params), ttl=15.0,
        )

    def owner(self, params):
        owner = str(params.get("owner") or "").lower()
        if len(owner) != 42 or not owner.startswith("0x"):
            raise ValueError("owner must be a 20-byte address")
        try:
            int(owner[2:], 16)
        except ValueError as exc:
            raise ValueError("owner must be a hexadecimal address") from exc
        self.claims.request([owner], priority=True)
        return self._cached(
            ("owner", *sorted(params.items())),
            lambda: self.book.owner(owner, params), ttl=5.0,
        )

    def poll_frame(self, params, after, epoch):
        current_only = str(params.get("current_only") or "").lower() in {
            "1", "true", "yes",
        }
        if (
            current_only
            or str(params.get("channel") or "").lower() == "heads"
            or str(params.get("view") or "").lower() == "terminal"
        ):
            return None
        status = self.status()
        revision = int(status.get("revision") or 0)
        snapshot_epoch = int(status.get("epoch") or 0)
        if int(after) == revision and int(epoch) == snapshot_epoch:
            return None

        # Transport cursors and channel selection do not change durable tape.
        names = ("window", "protocol", "q", "kind", "pool", "owner", "before")
        params_key = tuple(
            (name, str(params[name])) for name in names if name in params
        )
        key = ("frame", params_key, snapshot_epoch, revision)
        with self._frame_lock:
            stale = [
                candidate for candidate, pending in self._frame_futures.items()
                if (
                    len(candidate) == 4 and candidate[0] == "frame"
                    and candidate[1] == params_key and candidate != key
                    and pending.done()
                )
            ]
            for candidate in stale:
                self._frame_futures.pop(candidate, None)
            future = self._frame_futures.get(key)
            if future is None:
                future = self._frame_executor.submit(
                    self._frame_read_task,
                    self.frame, dict(params), int(after), int(epoch),
                    _status=status,
                )
                self._frame_futures[key] = future
                return None
            if not future.done():
                return None
        try:
            result = dict(future.result())
        except BaseException:
            with self._frame_lock:
                if self._frame_futures.get(key) is future:
                    self._frame_futures.pop(key, None)
            raise
        result["reset"] = (
            int(epoch) != int(result["epoch"])
            or int(after) > int(result["revision"])
        )
        return result

    def frame(self, params, after, epoch, *, _status=None):
        # Bounded canonical snapshots deliberately include enrichment changes.
        # The browser patches keyed rows; it does not rebuild the table.
        status = _status if _status is not None else self.status()
        tape = self.tape({**params, "limit": 150}, _status=status)
        revision = int(status.get("revision") or 0)
        return {"type": "tape", "revision": revision, "epoch": status["epoch"],
                "rows": tape["rows"], "status": status, "coverage": tape["coverage"],
                "reset": epoch != status["epoch"] or after > revision, "snapshot": True,
                "qualification": "durable_canonical_index"}
