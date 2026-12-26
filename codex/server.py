"""Local read-only MCP for anonymous Bybit USDT public market data."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import tempfile
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal, Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field

pa.set_cpu_count(1)
pa.set_io_thread_count(1)
HOME = Path.home()
STATE = HOME / ".local/share/cryptohftdata"
CACHE = STATE / "cache"
SHARED = Path(os.environ["CRYPTOHFTDATA_ARCHIVE"]).expanduser() if os.environ.get("CRYPTOHFTDATA_ARCHIVE") else None
ENDPOINT = "https://api.cryptohftdata.com/v1/download"
START = datetime(2025, 6, 28, tzinfo=UTC)
HOUR = timedelta(hours=1)
BAR = timedelta(minutes=15)
MIB = 1024 ** 2
LIMIT = 16 * MIB
KINDS = ("open_interest", "trades", "liquidations", "mark_price", "ticker")
Dataset = Literal["open_interest", "trades", "liquidations", "mark_price", "ticker"]
Read = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True)
mcp = FastMCP("CryptoHFTData", log_level="WARNING")


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str
    decision_utc: str


def contract(value: str) -> str:
    value = value.strip().upper()
    if not re.fullmatch(r"[\w-]{1,48}USDT", value):
        raise ValueError("Specify a Bybit linear USDT contract, for example BTCUSDT.")
    return value


def instant(text: str, hourly=False) -> datetime:
    if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d(?::00)?(?:Z|\+00:00)", text):
        raise ValueError("Use a UTC time like 2026-09-02T13:00:00Z.")
    when = datetime.fromisoformat(text)
    if when.minute % (60 if hourly else 15):
        raise ValueError("Use an hour boundary." if hourly else "Use a 15-minute boundary.")
    if when > datetime.now(UTC) or (hourly and when + HOUR > datetime.now(UTC)):
        raise ValueError("Only completed UTC intervals are supported.")
    return when


def utc(t):
    return t.isoformat(timespec="seconds").replace("+00:00", "Z")


def number(x):
    if x is None or x == "":
        return None
    d = Decimal(str(x))
    return d if d.is_finite() else None


def relative(symbol, hour, dataset):
    return f"bybit/{hour:%Y-%m-%d/%H}/{symbol}_{dataset}.parquet"


def locations(name):
    for root, label in ((SHARED, "tradejs"), (CACHE, "local")):
        if root is None:
            continue
        path = root / name
        if path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(root.resolve()):
            yield path, label


def download(name):
    """Serialize anonymous GETs across local clients. Never send cookies or API keys."""
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / "last-request").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        def deadline(ts):
            lock.seek(0)
            lock.truncate()
            lock.write(str(ts))
            lock.flush()
        lock.seek(0)
        delay = float(lock.read() or 0) - time.time()
        if delay > 1.5:
            return None, "rate_limited"
        time.sleep(max(0, delay))
        deadline(time.time() + 1.12)
        with httpx.stream("GET", ENDPOINT, params={"file": name}, timeout=9.0,
                          trust_env=False, follow_redirects=False) as response:
            if response.status_code == 429:
                retry = response.headers.get("Retry-After", "")
                deadline(time.time() + max(60, int(retry) if retry.isdigit() else 60))
                return None, "rate_limited"
            if response.status_code != 200:
                return None, "http_" + str(response.status_code)
            buf = bytearray()
            for chunk in response.iter_bytes(65536):
                if len(buf) + len(chunk) > LIMIT:
                    return None, "file_too_large"
                buf.extend(chunk)
    return bytes(buf), "ok"


def decode(raw, symbol, kind):
    if raw.startswith(bytes.fromhex("28b52ffd")):
        raw = pa.CompressedInputStream(pa.BufferReader(raw), "zstd").read(64 * MIB + 1)
    if len(raw) > 64 * MIB or not raw.startswith(b"PAR1") or not raw.endswith(b"PAR1"):
        raise ValueError("Invalid archive")
    pf = pq.ParquetFile(pa.BufferReader(raw), thrift_string_size_limit=2*MIB, thrift_container_size_limit=100000)
    cols = {"received_time", "symbol"}
    cols.update({
        "open_interest": ["timestamp", "sum_open_interest"],
        "mark_price": ["event_time", "mark_price", "index_price", "funding_rate"],
        "ticker": ["event_time", "last_price", "quote_asset_volume", "base_asset_volume"],
        "trades": ["event_time", "trade_time", "is_buyer_maker", "price", "quantity"],
        "liquidations": ["event_time", "trade_time", "side", "price", "quantity"]
    }[kind])
    if not cols.issubset(pf.schema_arrow.names) or pf.metadata.num_rows > 600000:
        raise ValueError("Unsupported schema or hourly size")
    if sum(pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups)) > 96*MIB:
        raise ValueError("Oversized parquet")
    table = pf.read(columns=sorted(cols), use_threads=False)
    if any(v != symbol for v in table["symbol"].unique().to_pylist()):
        raise ValueError("Symbol mismatch")
    return table


def save(name, raw):
    dest = CACHE / name
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.parent.resolve().is_relative_to(CACHE.resolve()):
        raise ValueError("Invalid cache directory")
    with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
        tmp.write(raw)
    try:
        try:
            os.link(tmp.name, dest)
        except FileExistsError:
            pass
    finally:
        Path(tmp.name).unlink(missing_ok=True)


class Request:
    def __init__(self, cache_only):
        self.cache_only = cache_only
        self.memo = {}
        self.sources = []
        self.remaining = 12
        self.blocked = None

    def load(self, symbol, hour, kind):
        name = relative(symbol, hour, kind)
        if name in self.memo:
            return self.memo[name]
        info = {"file": name}
        self.sources.append(info)
        self.memo[name] = (None, info)
        if hour < START:
            info["status"] = "before_archive"
            return self.memo[name]
        try:
            path, label = next(locations(name), (None, None))
            if path:
                if path.stat().st_size > LIMIT:
                    raise ValueError("Oversized cache file")
                raw = path.read_bytes()
            elif self.cache_only or self.blocked or not self.remaining:
                info["status"] = self.blocked or ("not_cached" if self.cache_only else "request_budget")
                return self.memo[name]
            else:
                self.remaining -= 1
                raw, status = download(name)
                label = "public_api"
                if status != "ok":
                    if status in ("http_403", "http_401", "rate_limited"):
                        self.blocked = status
                    info.update(status=status, source=label)
                    return self.memo[name]
            table = decode(raw, symbol, kind)
            if label == "public_api":
                save(name, raw)
            info.update(status="ok", source=label, rows=table.num_rows, sha256=hashlib.sha256(raw).hexdigest())
            self.memo[name] = (table, info)
        except httpx.HTTPError:
            self.blocked = "network_error"
            info["status"] = "network_error"
        except (ValueError, OSError, pa.ArrowException, ArithmeticError, TypeError) as err:
            info["status"] = "invalid_data_or_io"
            info["error"] = type(err).__name__
        return self.memo[name]


def snapshot(req, symbol, edge):
    lo = edge - BAR
    hour = lo.replace(minute=0)
    tab, info = req.load(symbol, hour, "open_interest")
    result = {"edge": utc(edge), "oi": None}
    if tab is None:
        return dict(result, status=info["status"])
    start_ms, end_ms = int(lo.timestamp()) * 1000, int(edge.timestamp()) * 1000
    best, values = (0, 0), set()
    for row in tab.to_pylist():
        try:
            ts, rx = int(row["timestamp"]), int(row["received_time"])
            if not (start_ms <= ts < end_ms and ts * 1000000 <= rx < end_ms * 1000000):
                continue
            value = number(row["sum_open_interest"])
            if value is None or value < 0:
                continue
        except (ValueError, TypeError, ArithmeticError):
            continue
        if (ts, rx) > best:
            best, values = (ts, rx), {value}
        elif (ts, rx) == best:
            values.add(value)
    if len(values) != 1:
        return dict(result, status="ambiguous" if values else "no_observation")
    ts, rx = best
    return dict(result, status="ok", oi=str(values.pop()), exchange_ms=ts,
                received_ns=str(rx), age_ms=end_ms-ts, feed_delay_ms=(rx-ts*1000000)/1000000)


def oi_batch(events, lag_minutes, cache_only):
    validated = [(contract(e.symbol), instant(e.decision_utc)) for e in events]
    req = Request(cache_only)
    data, valid = [], 0
    for symbol, when in validated:
        edge = when - timedelta(minutes=lag_minutes)
        prev, cur = snapshot(req, symbol, edge-HOUR), snapshot(req, symbol, edge)
        item = dict(symbol=symbol, decision_utc=utc(when), previous=prev, current=cur,
                    available=False, delta=None, percent=None, sign=None)
        if prev["oi"] is not None and cur["oi"] is not None:
            base = Decimal(prev["oi"])
            diff = Decimal(cur["oi"]) - base
            item.update(available=True, delta=str(diff), sign="up" if diff > 0 else "nonpositive",
                        percent=float(round(100*diff/base, 8)) if base else None)
            valid += 1
        data.append(item)
    return dict(provider="CryptoHFTData", venue="Bybit linear", unit="base asset",
                lag_minutes=lag_minutes, interval_minutes=15, change_minutes=60, valid=valid,
                missing=len(data)-valid, observations=data, files=req.sources,
                timing="Both exchange and provider receive timestamps must precede the interval end. TradeJS receipt is unknown.")


@mcp.tool(annotations=Read)
def bybit_oi(symbol: str, decision_utc: str, points: Annotated[int, Field(ge=1,le=32)]=1,
             lag_minutes: Literal[0,15]=0, cache_only: bool=False) -> dict[str, Any]:
    """Bybit USDT open interest and 1h change at one or more closed 15m UTC boundaries, ending at decision_utc (e.g. 2026-09-02T13:00Z). Gaps return null. Cached first, then free public archive."""
    when = instant(decision_utc)
    events = [Event(symbol=symbol, decision_utc=utc(when-i*BAR)) for i in reversed(range(points))]
    return oi_batch(events, lag_minutes, cache_only)


@mcp.tool(annotations=Read)
def bybit_oi_events(events: Annotated[list[Event], Field(min_length=1,max_length=32)],
                    lag_minutes: Literal[0,15]=0, cache_only: bool=False) -> dict[str, Any]:
    """Get 1h OI changes for a list of {symbol, decision_utc} on Bybit. Use for matched controls. Preserve input order. At most 12 remote files per call, otherwise request_budget. Missing rows must be excluded."""
    return oi_batch(events, lag_minutes, cache_only)


def hour_summary(table, hour, kind):
    start = int(hour.timestamp())*1000
    end = start+3600000
    scalars = {"ticker": ["last_price", "quote_asset_volume", "base_asset_volume"],
               "mark_price": ["mark_price", "index_price", "funding_rate"],
               "open_interest": ["sum_open_interest"]}
    latest, counts, units, notional = {}, Counter(), Counter(), Counter()
    accepted = skipped = 0
    for batch in table.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            try:
                exchange = int(row["timestamp" if kind=="open_interest" else "event_time"])
                received = int(row["received_time"])
                event = int(row["trade_time"]) if kind in ("trades","liquidations") else exchange
                if not (start <= event < end and start <= exchange < end
                        and max(exchange,event)*1000000 <= received < end*1000000):
                    skipped += 1
                    continue
                if kind in scalars:
                    for col in scalars[kind]:
                        val = number(row[col])
                        if val is None or (col!="funding_rate" and val<0):
                            continue
                        if col not in latest or (exchange, received) > latest[col][:2]:
                            latest[col] = (exchange, received, str(val))
                else:
                    if kind=="trades":
                        maker = row["is_buyer_maker"]
                        side = ("SELL" if maker else "BUY") if isinstance(maker, bool) else None
                    else:
                        side = row["side"]
                    qty, px = number(row["quantity"]), number(row["price"])
                    if side not in ("BUY","SELL") or qty is None or px is None or qty <= 0 or px <= 0:
                        skipped += 1
                        continue
                    counts[side] += 1
                    units[side] += qty
                    notional[side] += px*qty
                accepted += 1
            except (TypeError, ValueError, ArithmeticError):
                skipped += 1
    summary = dict(accepted_rows=accepted, excluded_rows=skipped)
    if kind in scalars:
        summary["last_observed"] = {
            k: dict(value=latest[k][2], exchange_ms=latest[k][0], received_ns=str(latest[k][1]),
                    age_ms=end-latest[k][0]) if k in latest else None for k in scalars[kind]}
        summary["note"] = {
            "ticker":"Rolling ticker fields, not one-hour trade totals.",
            "open_interest":"Last in-hour observation in base units. Use bybit_oi for strict 15m endpoints.",
            "mark_price":"Last field updates during this hour. Funding is indicative, not a settled payment."
        }[kind]
    else:
        summary["observed_sides"] = {side:dict(records=counts[side], base_quantity=str(units[side]),
                         price_times_qty_usdt=str(notional[side])) for side in sorted(counts)}
        summary["note"] = ("Aggressor side from is_buyer_maker." if kind=="trades" else
                           "Bybit reported side and price. These are liquidation events, not verified fills or account losses.")
    return summary


@mcp.tool(annotations=Read)
def bybit_hour(symbol: str, hour_utc: str, dataset: Dataset, cache_only: bool=False) -> dict[str, Any]:
    """Summarize one finished UTC hour starting at hour_utc for a Bybit USDT contract. Choose trades, liquidations, ticker, mark_price (incl. indicative funding), or open_interest. The archive may have gaps."""
    s, hour = contract(symbol), instant(hour_utc, hourly=True)
    req = Request(cache_only)
    table, info = req.load(s, hour, dataset)
    summary = None if table is None else hour_summary(table, hour, dataset)
    status = info["status"]
    if summary is not None and not summary["accepted_rows"]:
        status, summary = "no_observation", None
    return dict(provider="CryptoHFTData", venue="Bybit linear", symbol=s, start_utc=utc(hour),
                end_exclusive_utc=utc(hour+HOUR), dataset=dataset, status=status,
                summary=summary, file=info)


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False,
                                      idempotentHint=True, openWorldHint=False))
def bybit_coverage(symbol: str, start_utc: str, hours: Annotated[int, Field(ge=1,le=24*730)]=24,
                   dataset: Dataset="open_interest") -> dict[str, Any]:
    """Inspect local Bybit hourly file inventory, without downloading anything. Counts cached files, not validated observations or remote coverage. Up to 730 days. Times in UTC."""
    s, start = contract(symbol), instant(start_utc, hourly=True)
    end = start+hours*HOUR
    if end > datetime.now(UTC):
        raise ValueError("Choose completed hours only.")
    counts = Counter()
    runs = []
    for i in range(hours):
        when = start+i*HOUR
        name = relative(s, when, dataset)
        source = next(locations(name), (None,"not_cached"))[1]
        counts[source] += 1
        if not runs or runs[-1]["source"] != source:
            runs.append(dict(source=source, start_utc=utc(when)))
        runs[-1]["end_exclusive_utc"] = utc(when+HOUR)
    return dict(provider="CryptoHFTData", venue="Bybit linear", symbol=s, dataset=dataset,
                start_utc=utc(start), end_exclusive_utc=utc(end), hours=hours, counts=dict(counts),
                segments=runs[:100], omitted_segments=max(0,len(runs)-100),
                note="File inventory only. Local absence does not establish a gap at the provider.")


if __name__ == "__main__":
    mcp.run(transport="stdio")
