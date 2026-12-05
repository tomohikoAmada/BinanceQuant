"""M-NT4 Frozen 72h Nautilus Sandbox Runner, Hourly UTC Sealing, Replay Auditor & Soak Verifier."""

from __future__ import annotations

import asyncio
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Any, Sequence
import uuid

from nautilus_trader.adapters.binance import (
    BinanceDataClientConfig,
    BinanceDataClientFactory,
    BinanceEnvironment,
    BinanceInstrumentProviderConfig,
    BinanceProductType,
    BinanceSpotMarketDataMode,
)
from nautilus_trader.adapters.sandbox import (
    SandboxExecutionClientConfig,
    SandboxExecutionClientFactory,
)
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.common import Environment, LogLevel
from nautilus_trader.config import BacktestEngineConfig, LoggerConfig, StrategyConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.model import (
    AccountId,
    AccountType,
    BookType,
    ClientId,
    Currency,
    InstrumentId,
    Money,
    OmsType,
    OrderSide,
    Price,
    Quantity,
    QuoteTick,
    TraderId,
    Venue,
)
from nautilus_trader.trading import Strategy

from .custom_data import BMD_STREAM_QUALITY_DATATYPE, BmdStreamQualityData
from .mnt4_latency import recalculate_soak_latency
from .mnt4_risk import (
    Mnt4RiskConfig,
    PersistentUtcRiskStateStore,
    RiskGuardedStrategyMixin,
    SingleKeyedProcessLock,
    SynchronousRiskGate,
)

VENUE = Venue("BINANCE")
USDT = Currency.from_str("USDT")
AUDIT_SCHEMA_VERSION = "mnt4r-soak-audit.v2"
MANIFEST_SCHEMA_VERSION = "mnt4r-soak-manifest.v2"
MAX_RETAINED_EVENT_TRACE = 5000


def _utc_hour_bucket(ts_ns: int | None = None) -> str:
    sec = (ts_ns / 1_000_000_000.0) if ts_ns is not None else time.time()
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y%m%dT%H")


def _utc_day(ts_ns: int | None = None) -> str:
    sec = (ts_ns / 1_000_000_000.0) if ts_ns is not None else time.time()
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%d")


def _utc_iso(ts_ns: int | None = None) -> str:
    sec = (ts_ns / 1_000_000_000.0) if ts_ns is not None else time.time()
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_rss_mib() -> float | None:
    p = Path("/proc/self/status")
    if p.is_file():
        for ln in p.read_text(encoding="utf-8").splitlines():
            if ln.startswith("VmRSS:"):
                return round(int(ln.split()[1]) / 1024.0, 2)
    try:
        import resource

        div = (1024.0 * 1024.0) if sys.platform == "darwin" else 1024.0
        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / div, 2)
    except Exception:
        return None


def _read_cpu_secs() -> float | None:
    try:
        import resource

        ru = resource.getrusage(resource.RUSAGE_SELF)
        return round(ru.ru_utime + ru.ru_stime, 3)
    except Exception:
        return None


def _read_disk_free_gib(path: Path) -> float | None:
    try:
        usage = shutil.disk_usage(path)
        return round(usage.free / (1024.0**3), 3)
    except Exception:
        return None


def _git_sha(repo_root: Path) -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except Exception:
        sha_file = Path(repo_root) / ".git_sha"
        if sha_file.is_file():
            return sha_file.read_text(encoding="utf-8").strip() or "unknown"
        return "unknown"


def _nautilus_pkg_version() -> str:
    import importlib.metadata

    try:
        return importlib.metadata.version("nautilus_trader")
    except Exception:
        return "unknown"


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> bytes:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(payload, indent=2) + "\n").encode("utf-8")
    tmp = path.parent / f".tmp_{path.name}.{os.getpid()}"
    tmp.write_bytes(raw)
    tmp.replace(path)
    return raw


def reset_hourly_window_metrics(metrics: dict[str, Any]) -> None:
    """Reset ONLY per-hour reporting window counters while NEVER resetting cumulative schedule_quote_count."""
    if isinstance(metrics.get("vis_latencies_ms"), list):
        metrics["vis_latencies_ms"].clear()
    else:
        metrics["vis_latencies_ms"] = []
    metrics["latency_samples_total"] = 0
    metrics["effective_market_ns"] = 0
    metrics["gaps_count"] = 0
    metrics["callbacks"] = 0
    metrics["spot_callbacks"] = 0
    metrics["fills_count"] = 0
    metrics["intents_hasher"] = hashlib.sha256()
    metrics["hour_intents_count"] = 0
    metrics["hour_intent_events"] = []
    metrics["hour_fill_events"] = []
    metrics["hour_order_reports"] = []


class SandboxHourlyAuditStrategyConfig(StrategyConfig):
    """Config for M-NT4 frozen zero-credential Sandbox runner with synchronous risk gate & hourly event capture."""

    def __init__(
        self,
        *,
        spot_symbol: str = "BTCUSDT",
        factor_usdm_symbol: str = "SOLUSDT",
        order_qty: str = "0.00020",
        max_pos_qty: str = "0.00060",
        trade_every_n_quotes: int = 250,
        risk_gate: SynchronousRiskGate,
        hourly_writer: Any | None,
        metrics: dict[str, Any],
        online: bool = True,
        subscribe_factor_usdm: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.spot_symbol = spot_symbol
        self.factor_usdm_symbol = factor_usdm_symbol
        self.order_qty = order_qty
        self.max_pos_qty = max_pos_qty
        self.trade_every_n_quotes = int(trade_every_n_quotes)
        self.risk_gate = risk_gate
        self.hourly_writer = hourly_writer
        self.metrics = metrics
        self.online = online
        self.subscribe_factor_usdm = subscribe_factor_usdm


class SandboxHourlyAuditStrategy(RiskGuardedStrategyMixin, Strategy):
    """Zero-credential Nautilus Sandbox strategy shared identically between Live Sandbox & Replay Auditor."""

    def __init__(self, config: SandboxHourlyAuditStrategyConfig) -> None:
        super().__init__(config)
        self._cfg = config
        self._init_risk_gate(config.risk_gate, market="SPOT", symbol=config.spot_symbol)
        self.spot_id = InstrumentId.from_str(f"{config.spot_symbol}.BINANCE")
        self.usdm_id = InstrumentId.from_str(f"{config.factor_usdm_symbol}-PERP.BINANCE")
        self.metrics = config.metrics
        self._last_spot_quote_ns: int | None = None
        self._seen_fills: set[tuple[str, str, str]] = set()
        self._stream_quality_status: str = "LIVE"
        self.metrics.setdefault("callbacks", 0)
        self.metrics.setdefault("spot_callbacks", 0)
        self.metrics.setdefault("schedule_quote_count", config.risk_gate.store.get_schedule_quote_count())
        self.metrics.setdefault("gaps_count", 0)
        self.metrics.setdefault("packet_drops", None)
        self.metrics.setdefault("vis_latencies_ms", [])
        self.metrics.setdefault("latency_samples_total", 0)
        self.metrics.setdefault("fills_count", 0)
        self.metrics.setdefault("unprotected_exposure_ns", 0)
        self.metrics.setdefault("effective_market_ns", 0)
        self.metrics.setdefault("intents_hasher", hashlib.sha256())
        self.metrics.setdefault("hour_intents_count", 0)
        self.metrics.setdefault("hour_intent_events", [])
        self.metrics.setdefault("hour_fill_events", [])
        self.metrics.setdefault("hour_order_reports", [])

    def on_start(self) -> None:
        if self._cfg.online:
            init_day = _utc_day()
            self._risk_gate.complete_reconciliation(utc_day=init_day, ts_ns=time.time_ns())
            sc = ClientId("BINANCE-SPOT")
            self.subscribe_quotes(self.spot_id, client_id=sc)
            if self._cfg.subscribe_factor_usdm:
                uc = ClientId("BINANCE-USDM")
                self.subscribe_quotes(self.usdm_id, client_id=uc)
        else:
            meta = self._risk_gate.store.get_meta()
            self._risk_gate.complete_reconciliation(
                utc_day=meta["utc_day"],
                ts_ns=meta.get("last_reconcile_ts_ns") or int(self.clock.timestamp_ns()),
            )
            self.subscribe_quotes(self.spot_id)

    def on_data(self, data: Any) -> None:
        payload = getattr(data, "data", data)
        if isinstance(payload, BmdStreamQualityData):
            self._stream_quality_status = str(payload.status)
            if payload.status != "LIVE":
                self.metrics["gaps_count"] += 1

    def on_quote(self, quote: QuoteTick) -> None:
        now_ns = time.time_ns() if self._cfg.online else int(self.clock.timestamp_ns())
        if quote.instrument_id == self.spot_id:
            if self._last_spot_quote_ns is not None:
                dt = max(0, now_ns - self._last_spot_quote_ns)
                if dt <= 10_000_000_000:
                    self.metrics["effective_market_ns"] += dt
                else:
                    self.metrics["gaps_count"] += 1
            self._last_spot_quote_ns = now_ns

        if self._cfg.hourly_writer is not None:
            self._cfg.hourly_writer.record_quote(
                quote,
                wall_ns=now_ns,
                quality_status=self._stream_quality_status,
            )

        self.metrics["callbacks"] += 1
        if self._cfg.online:
            self.metrics["latency_samples_total"] = self.metrics.get("latency_samples_total", 0) + 1
            if len(self.metrics["vis_latencies_ms"]) < 200_000:
                self.metrics["vis_latencies_ms"].append(max(0.0, (now_ns - int(quote.ts_init)) / 1_000_000.0))

        if quote.instrument_id != self.spot_id:
            return

        self.metrics["spot_callbacks"] += 1
        sched_seq = self._risk_gate.store.increment_schedule_quote_count(1)
        self.metrics["schedule_quote_count"] = sched_seq

        bid = Decimal(str(quote.bid_price))
        ask = Decimal(str(quote.ask_price))
        mid = (bid + ask) / Decimal(2)
        cur_pos, avg_px = self._risk_gate.store.get_position("SPOT", self._cfg.spot_symbol)
        if cur_pos != 0 and avg_px > 0:
            self._risk_gate.store.update_mark_unrealized_pnl((mid - avg_px) * cur_pos)
        else:
            self._risk_gate.store.update_mark_unrealized_pnl(Decimal(0))

        if self._cfg.trade_every_n_quotes > 0 and sched_seq % self._cfg.trade_every_n_quotes == 0:
            exec_route = ClientId("BINANCE") if self._cfg.online else None
            evt_day = _utc_day(int(quote.ts_init))
            if self._risk_gate.store.get_meta()["utc_day"] != evt_day:
                if not self.cache.orders_open(instrument_id=self.spot_id) and not self._risk_gate.store.list_open_orders(
                    symbol=self._cfg.spot_symbol
                ):
                    self._risk_gate.complete_reconciliation(utc_day=evt_day, ts_ns=int(quote.ts_init))
                    self.metrics["utc_rollovers_reconciled"] = self.metrics.get("utc_rollovers_reconciled", 0) + 1
            inst = self.cache.instrument(self.spot_id)
            s_dp = int(inst.size_precision) if inst is not None else 5
            qty = Decimal(self._cfg.order_qty)
            if cur_pos == 0:
                side_str = "BUY"
                ord_qty_dec = qty
                ref_px = ask
                is_reduce_only = False
                order = self.order_factory.market(self.spot_id, OrderSide.BUY, Quantity.from_decimal_dp(qty, s_dp))
                dec = self.submit_guarded_order(
                    order,
                    reference_price=ask,
                    exec_client_id=exec_route,
                    now_utc_day=evt_day,
                )
            else:
                side_str = "SELL"
                sell_qty = min(qty, cur_pos)
                ord_qty_dec = sell_qty
                ref_px = bid
                is_reduce_only = True
                order = self.order_factory.market(self.spot_id, OrderSide.SELL, Quantity.from_decimal_dp(sell_qty, s_dp))
                dec = self.submit_guarded_order(
                    order,
                    reference_price=bid,
                    reduce_only=True,
                    exec_client_id=exec_route,
                    now_utc_day=evt_day,
                )
            self.metrics["intents_hasher"].update(
                f"{sched_seq}|{int(quote.ts_event)}|{side_str}|{ord_qty_dec}|{dec.allowed}|{dec.reason}\n".encode("utf-8")
            )
            self.metrics["hour_intents_count"] = self.metrics.get("hour_intents_count", 0) + 1
            if len(self.metrics["hour_intent_events"]) < MAX_RETAINED_EVENT_TRACE:
                self.metrics["hour_intent_events"].append(
                    {
                        "schedule_quote_count": sched_seq,
                        "ts_event": int(quote.ts_event),
                        "ts_init": int(quote.ts_init),
                        "client_order_id": str(order.client_order_id),
                        "side": side_str,
                        "qty": str(ord_qty_dec),
                        "reference_price": str(ref_px),
                        "reduce_only": is_reduce_only,
                        "allowed": bool(dec.allowed),
                        "reason": str(dec.reason),
                    }
                )

    def _record_order_report(self, kind: str, event: Any) -> None:
        if len(self.metrics["hour_order_reports"]) < MAX_RETAINED_EVENT_TRACE:
            self.metrics["hour_order_reports"].append(
                {
                    "kind": kind,
                    "client_order_id": str(event.client_order_id),
                    "reason": str(getattr(event, "reason", "")),
                    "ts_init": int(getattr(event, "ts_init", 0)),
                }
            )

    def on_order_denied(self, event: Any) -> None:
        self._risk_gate.store.remove_open_order(str(event.client_order_id))
        self._record_order_report("DENIED", event)

    def on_order_rejected(self, event: Any) -> None:
        self._risk_gate.store.remove_open_order(str(event.client_order_id))
        self._record_order_report("REJECTED", event)

    def on_order_canceled(self, event: Any) -> None:
        self._risk_gate.store.remove_open_order(str(event.client_order_id))
        self._record_order_report("CANCELED", event)

    def on_order_filled(self, event: Any) -> None:
        cid = str(event.client_order_id)
        vid = str(getattr(event, "venue_order_id", ""))
        tid = str(getattr(event, "trade_id", ""))
        fkey = (cid, vid, tid)
        if tid and fkey in self._seen_fills:
            return
        if tid:
            self._seen_fills.add(fkey)
        side = "BUY" if "BUY" in str(event.order_side) else "SELL"
        qty = Decimal(str(event.last_qty))
        px = Decimal(str(event.last_px))
        fee_parts = str(event.commission).split()
        fee_amt = Decimal(fee_parts[0]) if fee_parts else Decimal(0)
        fee_ccy = fee_parts[1] if len(fee_parts) > 1 else "USDT"
        recorded = self._risk_gate.store.record_fill_idempotent(
            market="SPOT",
            symbol=self._cfg.spot_symbol,
            trade_id=tid or cid,
            client_order_id=cid,
            side=side,
            qty=qty,
            price=px,
            fee=fee_amt,
            fee_asset=fee_ccy,
            ts_ns=int(event.ts_init),
        )
        if recorded:
            self.metrics["fills_count"] = self.metrics.get("fills_count", 0) + 1
            if len(self.metrics["hour_fill_events"]) < MAX_RETAINED_EVENT_TRACE:
                self.metrics["hour_fill_events"].append(
                    {
                        "client_order_id": cid,
                        "trade_id": tid or cid,
                        "side": side,
                        "qty": str(qty),
                        "price": str(px),
                        "fee": str(fee_amt),
                        "fee_asset": fee_ccy,
                        "ts_init": int(event.ts_init),
                    }
                )


class HourlySanitizedWriter:
    """Rotates sanitized quote JSONL.GZ files on UTC hour boundaries via segment files & chained checkpoint hashes."""

    def __init__(
        self,
        *,
        state_dir: Path,
        risk_gate: SynchronousRiskGate,
        metrics: dict[str, Any],
        spot_symbol: str,
        metadata: dict[str, Any],
    ) -> None:
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.risk_gate = risk_gate
        self.metrics = metrics
        self.spot_symbol = spot_symbol
        self.metadata = metadata
        self.cur_hour: str | None = None
        self.cur_path: Path | None = None
        self._cur_tmp_path: Path | None = None
        self._gz: Any = None
        self._hour_rows = 0
        self.sealed_paths: list[Path] = []
        self.sealed_audit_records: list[dict[str, Any]] = []
        self._delivery_seq: int = 0
        self._segment_index: int = 0
        self._t_hour_start = time.monotonic()
        self._hour_start_utc_ns: int = time.time_ns()
        self._hour_start_monotonic_ns: int = time.monotonic_ns()
        self._hour_first_event_ts_ns: int | None = None
        self._hour_last_event_ts_ns: int | None = None
        self._hour_schedule_quote_start: int = 0
        self._hour_risk_rejections_start: int = 0
        self._prev_audit_sha256: str | None = None
        self._hour_checkpoint_start: dict[str, Any] | None = None
        self.run_totals: dict[str, int] = {
            "total_callbacks": 0,
            "total_spot_callbacks": 0,
            "total_event_rows": 0,
            "total_fills": 0,
            "total_intents": 0,
            "total_gaps": 0,
        }

    def _allocate_hour_paths(self, h: str) -> tuple[Path, Path]:
        base = self.state_dir / f"events_{h}.jsonl.gz"
        if not base.exists() and not (self.state_dir / f".tmp_events_{h}.jsonl.gz").exists():
            return self.state_dir / f".tmp_events_{h}.jsonl.gz", base
        seg = 1
        while True:
            final = self.state_dir / f"events_{h}_seg{seg:04d}.jsonl.gz"
            tmp = self.state_dir / f".tmp_events_{h}_seg{seg:04d}.jsonl.gz"
            if not final.exists() and not tmp.exists():
                return tmp, final
            seg += 1

    def _open_new_hour(self, h: str) -> None:
        self.cur_hour = h
        self._cur_tmp_path, self.cur_path = self._allocate_hour_paths(h)
        self._gz = gzip.open(self._cur_tmp_path, "wt", encoding="utf-8")
        self._hour_rows = 0
        self._t_hour_start = time.monotonic()
        self._hour_start_utc_ns = time.time_ns()
        self._hour_start_monotonic_ns = time.monotonic_ns()
        self._hour_first_event_ts_ns = None
        self._hour_last_event_ts_ns = None
        self._hour_checkpoint_start = self.risk_gate.store.snapshot_state()
        self._hour_schedule_quote_start = self.risk_gate.store.get_schedule_quote_count()
        self._hour_risk_rejections_start = self.risk_gate.store.total_risk_rejections_count()

    def _ensure_open_for_hour(self, h: str) -> None:
        if self.cur_hour is None:
            self._open_new_hour(h)
            return
        if h != self.cur_hour:
            self.seal_current_hour(reason="utc_hour_rollover", reset_window_counters=True)
            self._open_new_hour(h)

    def check_wall_clock_hour_boundary(self, *, now_ns: int | None = None) -> Path | None:
        """Seal an idle/silent UTC hour cleanly from an independent timer."""
        cur = _utc_hour_bucket(now_ns)
        if self.cur_hour is not None and cur != self.cur_hour:
            sealed = self.seal_current_hour(reason="utc_hour_rollover", reset_window_counters=True)
            self._open_new_hour(cur)
            return sealed
        return None

    def record_quote(self, q: QuoteTick, *, wall_ns: int, quality_status: str = "LIVE") -> None:
        self._ensure_open_for_hour(_utc_hour_bucket(wall_ns))
        self._delivery_seq += 1
        ts_init = int(q.ts_init)
        if self._hour_first_event_ts_ns is None or ts_init < self._hour_first_event_ts_ns:
            self._hour_first_event_ts_ns = ts_init
        if self._hour_last_event_ts_ns is None or ts_init > self._hour_last_event_ts_ns:
            self._hour_last_event_ts_ns = ts_init
        row = {
            "delivery_seq": self._delivery_seq,
            "run_id": self.metadata.get("run_id"),
            "stream": "book_ticker",
            "quality_status": quality_status,
            "wall_receive_ns": int(wall_ns),
            "instrument_id": str(q.instrument_id),
            "bid": str(q.bid_price),
            "ask": str(q.ask_price),
            "bid_sz": str(q.bid_size),
            "ask_sz": str(q.ask_size),
            "ts_event": int(q.ts_event),
            "ts_init": ts_init,
        }
        self._gz.write(json.dumps(row) + "\n")
        self._hour_rows += 1

    def seal_current_hour(self, *, reason: str = "manual_seal", reset_window_counters: bool = False) -> Path:
        if self.cur_hour is None:
            self._ensure_open_for_hour(_utc_hour_bucket())
        if self._gz is not None:
            self._gz.close()
            self._gz = None
        assert self.cur_path is not None and self.cur_hour is not None
        if self._cur_tmp_path is not None and self._cur_tmp_path.is_file():
            self._cur_tmp_path.replace(self.cur_path)
            self._cur_tmp_path = None
        sha = hashlib.sha256(self.cur_path.read_bytes()).hexdigest() if self.cur_path.is_file() else ""
        lats = sorted(self.metrics.get("vis_latencies_ms") or [])
        total_lat_samples = int(self.metrics.get("latency_samples_total", len(lats)))
        pos_qty, _ = self.risk_gate.store.get_position("SPOT", self.spot_symbol)
        meta = self.risk_gate.store.get_meta()
        checkpoint_end = self.risk_gate.store.snapshot_state()
        wall = max(1e-6, time.monotonic() - self._t_hour_start)
        pkg_drops = self.metrics.get("packet_drops")
        cum_rejections = self.risk_gate.store.total_risk_rejections_count()
        hour_rejections = cum_rejections - self._hour_risk_rejections_start
        sched_end = self.risk_gate.store.get_schedule_quote_count()
        open_orders_end = self.risk_gate.store.list_open_orders()
        hour_callbacks = int(self.metrics.get("callbacks", 0))
        hour_spot_callbacks = int(self.metrics.get("spot_callbacks", 0))
        hour_fills = int(self.metrics.get("fills_count", 0))
        hour_intents = int(self.metrics.get("hour_intents_count", 0))
        hour_gaps = int(self.metrics.get("gaps_count", 0))

        audit = {
            "audit_schema_version": AUDIT_SCHEMA_VERSION,
            "run_id": self.metadata.get("run_id"),
            "segment_index": self._segment_index,
            "hour_utc": self.cur_hour,
            "seal_reason": reason,
            "metadata": self.metadata,
            "prev_audit_sha256": self._prev_audit_sha256,
            "checkpoint_start": self._hour_checkpoint_start,
            "checkpoint_end": checkpoint_end,
            "start_wall_utc_ns": self._hour_start_utc_ns,
            "end_wall_utc_ns": time.time_ns(),
            "start_monotonic_ns": self._hour_start_monotonic_ns,
            "end_monotonic_ns": time.monotonic_ns(),
            "first_event_ts_ns": self._hour_first_event_ts_ns,
            "last_event_ts_ns": self._hour_last_event_ts_ns,
            "wall_secs": round(wall, 3),
            "effective_market_secs": round(self.metrics.get("effective_market_ns", 0) / 1e9, 3),
            "gaps_count": hour_gaps,
            "packet_drops": pkg_drops,
            "packet_drops_source": "unavailable_on_native_sandbox_adapter" if pkg_drops is None else "observed",
            "callbacks": hour_callbacks,
            "spot_callbacks": hour_spot_callbacks,
            "schedule_quote_count_start": self._hour_schedule_quote_start,
            "schedule_quote_count_end": sched_end,
            "fills_count": hour_fills,
            "hour_intents_count": hour_intents,
            "hour_intent_events": list(self.metrics.get("hour_intent_events") or []),
            "hour_fill_events": list(self.metrics.get("hour_fill_events") or []),
            "hour_order_reports": list(self.metrics.get("hour_order_reports") or []),
            "open_orders_end": open_orders_end,
            "hour_event_rows": self._hour_rows,
            "visibility_latency_ms": {
                "p50": round(lats[len(lats) // 2], 3) if lats else None,
                "p95": round(lats[int(0.95 * (len(lats) - 1))], 3) if lats else None,
                "p99": round(lats[int(0.99 * (len(lats) - 1))], 3) if lats else None,
                "samples_retained": len(lats),
                "samples_total": total_lat_samples,
                "sample_truncated": total_lat_samples > len(lats),
            },
            "process_rss_mib": _read_rss_mib(),
            "cpu_user_plus_sys_secs": _read_cpu_secs(),
            "position_qty": str(pos_qty),
            "marked_equity_usdt": str(self.risk_gate.store.marked_equity_usdt()),
            "daily_loss_usdt": str(self.risk_gate.store.daily_loss_usdt()),
            "fees_by_asset": {k: str(v) for k, v in self.risk_gate.store.fees_by_asset().items()},
            "kill_switch_active": bool(meta["kill_switch_active"]),
            "hour_risk_rejections_count": hour_rejections,
            "risk_rejections_count": cum_rejections,
            "intents_sha256": (
                self.metrics["intents_hasher"].hexdigest()
                if self.metrics.get("intents_hasher") is not None
                else hashlib.sha256().hexdigest()
            ),
            "hourly_events_path": str(self.cur_path),
            "hourly_events_sha256": sha,
            "unprotected_exposure_secs": round(self.metrics.get("unprotected_exposure_ns", 0) / 1e9, 3),
        }
        out_path = self.state_dir / f"audit_{self.cur_hour}_{reason}.hour-audit.json"
        if out_path.exists():
            seg = 1
            while (self.state_dir / f"audit_{self.cur_hour}_{reason}_seg{seg:04d}.hour-audit.json").exists():
                seg += 1
            out_path = self.state_dir / f"audit_{self.cur_hour}_{reason}_seg{seg:04d}.hour-audit.json"
        audit_bytes = _atomic_write_json(out_path, audit)
        audit_sha = hashlib.sha256(audit_bytes).hexdigest()
        self._prev_audit_sha256 = audit_sha
        self.sealed_paths.append(out_path)
        self.sealed_audit_records.append(
            {
                "filename": out_path.name,
                "segment_index": self._segment_index,
                "hour_utc": self.cur_hour,
                "seal_reason": reason,
                "audit_sha256": audit_sha,
                "events_filename": self.cur_path.name,
                "events_sha256": sha,
                "callbacks": hour_callbacks,
                "spot_callbacks": hour_spot_callbacks,
                "hour_event_rows": self._hour_rows,
                "fills_count": hour_fills,
                "hour_intents_count": hour_intents,
                "hour_risk_rejections_count": hour_rejections,
            }
        )
        self.run_totals["total_callbacks"] += hour_callbacks
        self.run_totals["total_spot_callbacks"] += hour_spot_callbacks
        self.run_totals["total_event_rows"] += self._hour_rows
        self.run_totals["total_fills"] += hour_fills
        self.run_totals["total_intents"] += hour_intents
        self.run_totals["total_gaps"] += hour_gaps
        self._segment_index += 1

        if reset_window_counters:
            # Bound memory across multi-day 72h runs while keeping cumulative schedule_quote_count & ledger in SQLite
            reset_hourly_window_metrics(self.metrics)
        return out_path


def _spot_base_currency(spot_instrument: Any) -> Currency:
    base = getattr(spot_instrument, "base_currency", None)
    if base is not None:
        return base
    return Currency.from_str(str(spot_instrument.symbol).removesuffix("USDT") or "BTC")


def _compute_venue_starting_balances_from_checkpoint(
    *,
    checkpoint_start: dict[str, Any],
    spot_instrument: Any,
    spot_symbol: str,
    starting_equity_usdt: Decimal,
) -> list[Money]:
    """Compute exact remaining quote USDT + base spot asset balance for BacktestEngine venue resume."""
    pos_qty = Decimal(0)
    avg_entry = Decimal(0)
    for p in checkpoint_start.get("positions", []):
        if p.get("market") == "SPOT" and p.get("symbol") == spot_symbol:
            pos_qty = Decimal(str(p.get("signed_qty", "0")))
            avg_entry = Decimal(str(p.get("avg_entry_price", "0")))
    m = checkpoint_start.get("meta") or {}
    eq_here = Decimal(str(checkpoint_start.get("marked_equity_usdt", starting_equity_usdt)))
    mark_unr = Decimal(str(m.get("mark_unrealized_pnl_usdt", "0")))
    cash_usdt = max(Decimal("0.00000000"), eq_here - mark_unr - (pos_qty * avg_entry))
    balances = [Money.from_str(f"{cash_usdt:.8f} USDT")]
    if pos_qty > 0:
        base_ccy = _spot_base_currency(spot_instrument)
        balances.append(Money.from_str(f"{pos_qty:.8f} {base_ccy.code}"))
    return balances


def _resolve_events_path(audit: dict[str, Any], audit_path: Path) -> Path:
    events_path = Path(audit["hourly_events_path"])
    if not events_path.is_file() and (audit_path.parent / events_path.name).is_file():
        events_path = audit_path.parent / events_path.name
    return events_path


def _load_spot_ticks_from_events_gz(
    events_path: Path,
    spot_instrument: Any,
) -> tuple[list[QuoteTick], int, int | None, int | None]:
    """Stream one segment's gzip JSONL file into QuoteTicks for the target Spot instrument."""
    spot_id_str = str(spot_instrument.id)
    p_dp = spot_instrument.price_precision
    s_dp = spot_instrument.size_precision
    ticks: list[QuoteTick] = []
    total_rows = 0
    first_ts: int | None = None
    last_ts: int | None = None
    if events_path.is_file():
        with gzip.open(events_path, "rt", encoding="utf-8") as fh:
            for ln in fh:
                if not ln.strip():
                    continue
                row = json.loads(ln)
                total_rows += 1
                ts_init = int(row["ts_init"])
                if first_ts is None or ts_init < first_ts:
                    first_ts = ts_init
                if last_ts is None or ts_init > last_ts:
                    last_ts = ts_init
                if row["instrument_id"] != spot_id_str:
                    continue
                ticks.append(
                    QuoteTick(
                        instrument_id=spot_instrument.id,
                        bid_price=Price.from_decimal_dp(Decimal(row["bid"]), p_dp),
                        ask_price=Price.from_decimal_dp(Decimal(row["ask"]), p_dp),
                        bid_size=Quantity.from_decimal_dp(Decimal(row["bid_sz"]), s_dp),
                        ask_size=Quantity.from_decimal_dp(Decimal(row["ask_sz"]), s_dp),
                        ts_event=int(row["ts_event"]),
                        ts_init=ts_init,
                    )
                )
    return ticks, total_rows, first_ts, last_ts


def _canonical_open_orders(rows: Sequence[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return sorted(
        (
            str(r.get("market", "")),
            str(r.get("symbol", "")),
            str(r.get("side", "")),
            str(r.get("order_type", "")),
            str(r.get("qty", "")),
            str(r.get("leaves_qty", "")),
            str(r.get("state", "")),
        )
        for r in rows
    )


def replay_sealed_hour(
    audit_path: Path,
    *,
    spot_instrument: Any,
    work_dir: Path,
    trade_every_n_quotes: int | None = None,
    resume_from_checkpoint: bool = True,
    allow_empty_terminal_seal: bool = False,
) -> dict[str, Any]:
    """Deterministically replay a sealed hourly JSONL.GZ with strict equity, intent, rejection, fee, and param checks."""
    audit_p = Path(audit_path)
    audit = json.loads(audit_p.read_text(encoding="utf-8"))
    events_path = _resolve_events_path(audit, audit_p)
    actual_sha = hashlib.sha256(events_path.read_bytes()).hexdigest() if events_path.is_file() else ""
    sha_ok = bool(events_path.is_file()) and actual_sha == audit.get("hourly_events_sha256")
    mismatch_reasons: list[str] = []
    if not sha_ok:
        mismatch_reasons.append("EVENTS_SHA256_MISMATCH")

    meta_audit = audit.get("metadata") or {}
    meta_freq = meta_audit.get("trade_every_n_quotes")
    if trade_every_n_quotes is None:
        if meta_freq is None:
            mismatch_reasons.append("MISSING_TRADE_EVERY_N_QUOTES")
            used_freq = 200
        else:
            used_freq = int(meta_freq)
    else:
        used_freq = int(trade_every_n_quotes)
        if meta_freq is not None and int(meta_freq) != used_freq:
            mismatch_reasons.append(f"PARAM_MISMATCH:cli={used_freq}!=manifest={meta_freq}")

    ticks, total_rows, first_ts, last_ts = _load_spot_ticks_from_events_gz(events_path, spot_instrument)

    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    seg_tag = f"_seg{audit['segment_index']:04d}" if "segment_index" in audit else ""
    replay_db = work_dir / f"replay_{audit['hour_utc']}{seg_tag}.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        p_rm = Path(str(replay_db) + suffix)
        if p_rm.exists():
            p_rm.unlink()

    init_day = _utc_day(ticks[0].ts_init) if ticks else _utc_day(audit.get("start_wall_utc_ns"))
    spot_sym = str(meta_audit.get("spot_symbol", "BTCUSDT"))
    cfg = Mnt4RiskConfig(
        environment="REPLAY",
        account_id="MNT4-REPLAY-001",
        trader_id="MNT4-REPLAY-001",
        allowed_markets=frozenset({"SPOT"}),
        allowed_symbols=frozenset({spot_sym}),
        starting_equity_usdt=Decimal(str(meta_audit.get("risk_starting_equity_usdt", "50"))),
        max_daily_loss_usdt=Decimal(str(meta_audit.get("risk_max_daily_loss_usdt", "2"))),
        max_order_notional_usdt=Decimal("50"),
        max_abs_position_qty={spot_sym: Decimal("0.01")},
    )
    store = PersistentUtcRiskStateStore(
        replay_db,
        environment=cfg.environment,
        account_id=cfg.account_id,
        trader_id=cfg.trader_id,
        starting_equity_usdt=cfg.starting_equity_usdt,
        utc_day=init_day,
        synchronous_mode="OFF",
    )
    checkpoint_start = audit.get("checkpoint_start")
    starting_balances = [Money.from_str(f"{cfg.starting_equity_usdt:.8f} USDT")]
    if resume_from_checkpoint and isinstance(checkpoint_start, dict):
        store.restore_snapshot(checkpoint_start)
        starting_balances = _compute_venue_starting_balances_from_checkpoint(
            checkpoint_start=checkpoint_start,
            spot_instrument=spot_instrument,
            spot_symbol=spot_sym,
            starting_equity_usdt=cfg.starting_equity_usdt,
        )

    gate = SynchronousRiskGate(config=cfg, store=store)
    metrics: dict[str, Any] = {}

    if ticks:
        engine = BacktestEngine(
            BacktestEngineConfig(
                trader_id=TraderId(cfg.trader_id),
                logging=LoggerConfig(stdout_level=LogLevel.ERROR),
            )
        )
        try:
            engine.add_venue(
                venue=VENUE,
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                starting_balances=starting_balances,
                book_type=BookType.L1_MBP,
                fee_model=MakerTakerFeeModel(maker_rate=Decimal("0.001"), taker_rate=Decimal("0.001")),
                liquidity_consumption=True,
                bar_execution=False,
            )
            engine.add_instrument(spot_instrument)
            strat = SandboxHourlyAuditStrategy(
                SandboxHourlyAuditStrategyConfig(
                    spot_symbol=spot_sym,
                    trade_every_n_quotes=used_freq,
                    risk_gate=gate,
                    hourly_writer=None,
                    metrics=metrics,
                    online=False,
                    subscribe_factor_usdm=False,
                )
            )
            engine.add_strategy(strat)
            engine.add_data(ticks)
            engine.run()
        finally:
            engine.dispose()

    pos_qty, _ = store.get_position("SPOT", spot_sym)
    replayed_eq = store.marked_equity_usdt()
    replayed_fees = {k: str(v) for k, v in store.fees_by_asset().items()}
    replayed_interval_rejections = store.interval_risk_rejections_count()
    replayed_total_rejections = store.total_risk_rejections_count()
    replayed_sched_count = store.get_schedule_quote_count()
    replayed_fills_count = int(metrics.get("fills_count", 0))
    replayed_open_orders = store.list_open_orders()
    replayed_intents_sha = (
        metrics["intents_hasher"].hexdigest() if metrics.get("intents_hasher") else hashlib.sha256().hexdigest()
    )
    store.close()

    live_eq_dec = Decimal(str(audit["marked_equity_usdt"]))
    live_pos_dec = Decimal(str(audit["position_qty"]))
    intents_ok = replayed_intents_sha == str(audit["intents_sha256"])
    pos_ok = pos_qty == live_pos_dec
    eq_ok = replayed_eq == live_eq_dec
    empty_terminal_ok = (
        allow_empty_terminal_seal
        and audit.get("seal_reason") == "session_end"
        and int(audit.get("hour_event_rows", -1)) == 0
        and total_rows == 0
        and int(audit.get("callbacks", -1)) == 0
    )
    non_empty_ok = (total_rows > 0 and len(ticks) > 0) or empty_terminal_ok

    fees_ok = True
    if "fees_by_asset" in audit and isinstance(audit["fees_by_asset"], dict):
        fees_ok = replayed_fees == {str(k): str(v) for k, v in audit["fees_by_asset"].items()}
        if not fees_ok:
            mismatch_reasons.append("FEES_BY_ASSET_MISMATCH")

    rejections_ok = True
    if "hour_risk_rejections_count" in audit and audit["hour_risk_rejections_count"] is not None:
        live_hour_rej = int(audit["hour_risk_rejections_count"])
        if replayed_interval_rejections != live_hour_rej:
            rejections_ok = False
            mismatch_reasons.append(f"HOUR_RISK_REJECTIONS_MISMATCH:{replayed_interval_rejections}!={live_hour_rej}")
    if "risk_rejections_count" in audit and audit["risk_rejections_count"] is not None:
        live_cum_rej = int(audit["risk_rejections_count"])
        if replayed_total_rejections != live_cum_rej:
            rejections_ok = False
            mismatch_reasons.append(f"RISK_REJECTIONS_MISMATCH:{replayed_total_rejections}!={live_cum_rej}")

    schedule_ok = True
    if "schedule_quote_count_end" in audit and audit["schedule_quote_count_end"] is not None:
        live_sched = int(audit["schedule_quote_count_end"])
        if replayed_sched_count != live_sched:
            schedule_ok = False
            mismatch_reasons.append(f"SCHEDULE_QUOTE_COUNT_MISMATCH:{replayed_sched_count}!={live_sched}")

    fills_ok = True
    if "fills_count" in audit and audit["fills_count"] is not None:
        live_fills = int(audit["fills_count"])
        if replayed_fills_count != live_fills:
            fills_ok = False
            mismatch_reasons.append(f"FILLS_COUNT_MISMATCH:{replayed_fills_count}!={live_fills}")

    open_orders_ok = True
    if "open_orders_end" in audit and isinstance(audit["open_orders_end"], list):
        if _canonical_open_orders(replayed_open_orders) != _canonical_open_orders(audit["open_orders_end"]):
            open_orders_ok = False
            mismatch_reasons.append("OPEN_ORDERS_MISMATCH")

    if not intents_ok:
        mismatch_reasons.append("INTENTS_SHA256_MISMATCH")
    if not pos_ok:
        mismatch_reasons.append(f"POSITION_MISMATCH:{pos_qty}!={live_pos_dec}")
    if not eq_ok:
        mismatch_reasons.append(f"EQUITY_MISMATCH:{replayed_eq}!={live_eq_dec}")

    if mismatch_reasons:
        status = "MISMATCH"
    elif not non_empty_ok:
        mismatch_reasons.append("EMPTY_STREAM")
        status = "INSUFFICIENT"
    else:
        status = "PASSED"

    return {
        "status": status,
        "mismatch_reasons": mismatch_reasons,
        "hour_utc": audit["hour_utc"],
        "segment_index": audit.get("segment_index"),
        "seal_reason": audit.get("seal_reason"),
        "trade_every_n_quotes": used_freq,
        "events_sha256_verified": sha_ok,
        "total_logged_rows": total_rows,
        "spot_ticks_replayed": len(ticks),
        "first_event_ts_ns": first_ts,
        "last_event_ts_ns": last_ts,
        "replayed_pos_qty": str(pos_qty),
        "live_reported_pos_qty": str(audit["position_qty"]),
        "position_exact_match": pos_ok,
        "replayed_equity_usdt": str(replayed_eq),
        "live_reported_equity_usdt": str(audit["marked_equity_usdt"]),
        "equity_exact_match": eq_ok,
        "equity_diff_usdt": str(replayed_eq - live_eq_dec),
        "replayed_fees_by_asset": replayed_fees,
        "fees_exact_match": fees_ok,
        "replayed_interval_rejections_count": replayed_interval_rejections,
        "replayed_rejections_count": replayed_total_rejections,
        "live_reported_rejections_count": audit.get("risk_rejections_count"),
        "rejections_exact_match": rejections_ok,
        "replayed_schedule_quote_count": replayed_sched_count,
        "schedule_exact_match": schedule_ok,
        "replayed_fills_count": replayed_fills_count,
        "fills_exact_match": fills_ok,
        "replayed_open_orders_count": len(replayed_open_orders),
        "open_orders_exact_match": open_orders_ok,
        "replayed_intents_sha256": replayed_intents_sha,
        "live_intents_sha256": str(audit["intents_sha256"]),
        "intents_exact_match": intents_ok,
    }


def _audit_sort_key(doc: dict[str, Any], path: Path) -> tuple[int, str, int, str]:
    seg = doc.get("segment_index")
    seg_key = int(seg) if isinstance(seg, int) else 10**9
    reason_key = 0 if doc.get("seal_reason") == "utc_hour_rollover" else 1
    return (seg_key, str(doc.get("hour_utc", "")), reason_key, path.name)


def _replay_hour_worker(args: tuple[str, str, int | None, bool, dict[str, Any]]) -> tuple[dict[str, Any], float]:
    """Top-level picklable worker for independent per-hour checkpoint-resumed replay (Phase 2a)."""
    audit_path_str, seg_work_dir_str, trade_every_n_quotes, allow_empty_terminal, spec_dict = args
    from .instruments import BmdInstrumentSpec
    from bq_feed.events import Market

    spec = BmdInstrumentSpec(
        market=Market.SPOT,
        symbol=str(spec_dict["symbol"]),
        base_asset=str(spec_dict["base_asset"]),
        quote_asset=str(spec_dict["quote_asset"]),
        tick_size=Decimal(str(spec_dict["tick_size"])),
        step_size=Decimal(str(spec_dict["step_size"])),
        min_notional=Decimal(str(spec_dict["min_notional"])),
        observe_time_utc_ns=int(spec_dict["observe_time_utc_ns"]),
        min_quantity=Decimal(str(spec_dict["min_quantity"])),
        max_quantity=Decimal(str(spec_dict["max_quantity"])),
        trading_status=str(spec_dict.get("trading_status", "TRADING")),
    )
    inst = spec.to_nautilus_instrument()
    t_seg = time.monotonic()
    res = replay_sealed_hour(
        Path(audit_path_str),
        spot_instrument=inst,
        work_dir=Path(seg_work_dir_str),
        trade_every_n_quotes=trade_every_n_quotes,
        resume_from_checkpoint=True,
        allow_empty_terminal_seal=allow_empty_terminal,
    )
    return res, (time.monotonic() - t_seg)


def replay_sealed_run(
    audit_paths: Sequence[Path],
    *,
    spot_instrument: Any,
    work_dir: Path,
    trade_every_n_quotes: int | None = None,
    require_complete_run: bool = True,
    expected_manifest: dict[str, Any] | None = None,
    expected_final_summary: dict[str, Any] | None = None,
    chained_workers: int = 1,
) -> dict[str, Any]:
    """Replay full multi-hour run with bounded-memory streaming AND verify chain, checkpoints & every hour boundary."""
    if not audit_paths:
        return {
            "status": "INSUFFICIENT",
            "mismatch_reasons": ["NO_AUDIT_FILES"],
            "insufficient_reasons": ["NO_AUDIT_FILES"],
            "hours_checked": 0,
            "continuous_vs_chained_exact_match": False,
            "hours": [],
        }

    loaded: list[tuple[dict[str, Any], Path, str]] = []
    for p in audit_paths:
        ap = Path(p)
        raw = ap.read_bytes()
        loaded.append((json.loads(raw.decode("utf-8")), ap, hashlib.sha256(raw).hexdigest()))

    ordered_audits = sorted(loaded, key=lambda item: _audit_sort_key(item[0], item[1]))

    mismatch_reasons: list[str] = []
    insufficient_reasons: list[str] = []

    # 1. Verify segment ordering, uniqueness, audit hash chain, checkpoint continuity, metadata & completeness
    seen_seg_indices: set[int] = set()
    seen_event_files: set[str] = set()
    hour_strs: list[str] = []
    first_audit, _, _ = ordered_audits[0]
    first_meta = first_audit.get("metadata") or {}
    anchor_meta_keys = (
        "run_id",
        "git_sha",
        "spot_symbol",
        "trade_every_n_quotes",
        "risk_starting_equity_usdt",
        "risk_max_daily_loss_usdt",
    )

    if require_complete_run and first_audit.get("prev_audit_sha256") is not None:
        insufficient_reasons.append("UNANCHORED_START_PREV_HASH")

    for idx, (a_doc, a_path, _a_sha) in enumerate(ordered_audits):
        hour_strs.append(str(a_doc["hour_utc"]))
        seg_i = a_doc.get("segment_index")
        if seg_i is not None:
            if seg_i in seen_seg_indices:
                mismatch_reasons.append(f"DUPLICATE_SEGMENT_INDEX:{seg_i}")
            seen_seg_indices.add(seg_i)
            if seg_i != idx:
                mismatch_reasons.append(f"NON_CONTIGUOUS_SEGMENT_INDEX:expected={idx},got={seg_i}")

        ev_name = Path(a_doc["hourly_events_path"]).name
        if ev_name in seen_event_files:
            mismatch_reasons.append(f"DUPLICATE_EVENTS_FILE:{ev_name}")
        seen_event_files.add(ev_name)

        if idx > 0:
            prev_doc, _prev_path, prev_sha = ordered_audits[idx - 1]
            declared_prev = a_doc.get("prev_audit_sha256")
            if declared_prev != prev_sha:
                mismatch_reasons.append(f"PREV_AUDIT_SHA256_MISMATCH:seg={idx}")

            prev_cp_end = prev_doc.get("checkpoint_end")
            cur_cp_start = a_doc.get("checkpoint_start")
            if prev_cp_end is None or cur_cp_start is None:
                insufficient_reasons.append(f"MISSING_CHECKPOINT_BOUNDARY:seg={idx}")
            elif cur_cp_start != prev_cp_end:
                mismatch_reasons.append(f"CHECKPOINT_CONTINUITY_MISMATCH:seg={idx}")

            prev_last_ts = prev_doc.get("last_event_ts_ns")
            cur_first_ts = a_doc.get("first_event_ts_ns")
            if prev_last_ts is not None and cur_first_ts is not None and int(cur_first_ts) < int(prev_last_ts):
                mismatch_reasons.append(f"NON_MONOTONIC_SEGMENT_TIMESTAMPS:seg={idx}")

        cur_meta = a_doc.get("metadata") or {}
        for mk in anchor_meta_keys:
            if cur_meta.get(mk) != first_meta.get(mk):
                mismatch_reasons.append(f"METADATA_DRIFT_ACROSS_SEGMENTS:seg={idx}:{mk}")

    missing_hours: list[str] = []
    for i in range(1, len(hour_strs)):
        if hour_strs[i] == hour_strs[i - 1]:
            continue
        t_prev = datetime.strptime(hour_strs[i - 1], "%Y%m%dT%H").replace(tzinfo=timezone.utc)
        t_cur = datetime.strptime(hour_strs[i], "%Y%m%dT%H").replace(tzinfo=timezone.utc)
        step_hours = int(round((t_cur - t_prev).total_seconds() / 3600.0))
        if step_hours < 0:
            mismatch_reasons.append(f"BACKWARD_HOUR_ORDER:{hour_strs[i - 1]}->{hour_strs[i]}")
        elif step_hours > 1:
            for k in range(1, step_hours):
                missing_hours.append(
                    datetime.fromtimestamp(t_prev.timestamp() + k * 3600, tz=timezone.utc).strftime("%Y%m%dT%H")
                )
    if missing_hours:
        insufficient_reasons.append(f"MISSING_HOURS:{','.join(missing_hours)}")

    last_audit, _, last_audit_sha = ordered_audits[-1]
    if require_complete_run and last_audit.get("seal_reason") != "session_end":
        insufficient_reasons.append(f"INCOMPLETE_RUN_NO_SESSION_END:last_seal={last_audit.get('seal_reason')}")

    if expected_manifest is not None:
        for mk in ("run_id", "git_sha", "spot_symbol", "trade_every_n_quotes"):
            if expected_manifest.get(mk) is not None and first_meta.get(mk) != expected_manifest.get(mk):
                mismatch_reasons.append(f"MANIFEST_MISMATCH:{mk}")

    if expected_final_summary is not None:
        declared_audits = expected_final_summary.get("sealed_audits")
        if isinstance(declared_audits, list):
            if len(declared_audits) != len(ordered_audits):
                insufficient_reasons.append(
                    f"SEALED_AUDIT_COUNT_MISMATCH:found={len(ordered_audits)}!=declared={len(declared_audits)}"
                )
            else:
                for idx, (decl, (_, a_path, a_sha)) in enumerate(zip(declared_audits, ordered_audits)):
                    if decl.get("filename") != a_path.name or decl.get("audit_sha256") != a_sha:
                        mismatch_reasons.append(f"FINAL_SUMMARY_AUDIT_HASH_MISMATCH:seg={idx}")
        declared_final_sha = expected_final_summary.get("final_audit_sha256")
        if declared_final_sha and declared_final_sha != last_audit_sha:
            mismatch_reasons.append("FINAL_AUDIT_SHA256_MISMATCH")

    # 2. Bounded-memory streaming continuous replay + chained per-hour replay + per-boundary cross-check
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    meta_freq = first_meta.get("trade_every_n_quotes")
    if trade_every_n_quotes is not None:
        used_freq = int(trade_every_n_quotes)
        if meta_freq is not None and int(meta_freq) != used_freq:
            mismatch_reasons.append(f"PARAM_MISMATCH:cli={used_freq}!=manifest={meta_freq}")
    elif meta_freq is not None:
        used_freq = int(meta_freq)
    else:
        mismatch_reasons.append("MISSING_TRADE_EVERY_N_QUOTES")
        used_freq = 200

    spot_sym = str(first_meta.get("spot_symbol", "BTCUSDT"))
    cont_db = work_dir / "continuous_run.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        p_rm = Path(str(cont_db) + suffix)
        if p_rm.exists():
            p_rm.unlink()

    cfg = Mnt4RiskConfig(
        environment="REPLAY",
        account_id="MNT4-REPLAY-CONTINUOUS",
        trader_id="MNT4-REPLAY-CONTINUOUS",
        allowed_markets=frozenset({"SPOT"}),
        allowed_symbols=frozenset({spot_sym}),
        starting_equity_usdt=Decimal(str(first_meta.get("risk_starting_equity_usdt", "50"))),
        max_daily_loss_usdt=Decimal(str(first_meta.get("risk_max_daily_loss_usdt", "2"))),
        max_order_notional_usdt=Decimal("50"),
        max_abs_position_qty={spot_sym: Decimal("0.01")},
    )

    first_cp = first_audit.get("checkpoint_start")
    init_day = (
        str(first_cp["meta"]["utc_day"])
        if isinstance(first_cp, dict) and isinstance(first_cp.get("meta"), dict) and first_cp["meta"].get("utc_day")
        else _utc_day(first_audit.get("first_event_ts_ns") or first_audit.get("start_wall_utc_ns"))
    )
    cont_store = PersistentUtcRiskStateStore(
        cont_db,
        environment=cfg.environment,
        account_id=cfg.account_id,
        trader_id=cfg.trader_id,
        starting_equity_usdt=cfg.starting_equity_usdt,
        utc_day=init_day,
        synchronous_mode="OFF",
    )
    starting_balances = [Money.from_str(f"{cfg.starting_equity_usdt:.8f} USDT")]
    if isinstance(first_cp, dict):
        cont_store.restore_snapshot(first_cp)
        starting_balances = _compute_venue_starting_balances_from_checkpoint(
            checkpoint_start=first_cp,
            spot_instrument=spot_instrument,
            spot_symbol=spot_sym,
            starting_equity_usdt=cfg.starting_equity_usdt,
        )

    # Phase 2a: Chained per-hour replay (each hour is independently resumed from its own checkpoint_start)
    t_replay_start = time.monotonic()
    chained_results: list[dict[str, Any]] = []
    chained_wall_secs: list[float] = []
    if chained_workers > 1 and len(ordered_audits) > 1:
        spec_dict = {
            "symbol": spot_sym,
            "base_asset": str(getattr(getattr(spot_instrument, "base_currency", None), "code", "BTC")),
            "quote_asset": str(getattr(getattr(spot_instrument, "quote_currency", None), "code", "USDT")),
            "tick_size": str(getattr(spot_instrument, "price_increment", "0.01")),
            "step_size": str(getattr(spot_instrument, "size_increment", "0.00001")),
            "min_notional": str(getattr(getattr(spot_instrument, "min_notional", None), "as_decimal", lambda: Decimal("5.0"))()),
            "observe_time_utc_ns": int(getattr(spot_instrument, "ts_event", 1_795_700_000_000_000_000) or 1_795_700_000_000_000_000),
            "min_quantity": str(getattr(spot_instrument, "min_quantity", "0.00001")),
            "max_quantity": str(getattr(spot_instrument, "max_quantity", "9000.0")),
            "trading_status": "TRADING",
        }
        worker_tasks = [
            (
                str(a_path),
                str(work_dir / f"seg_{idx:04d}_{a_doc['hour_utc']}"),
                trade_every_n_quotes,
                len(ordered_audits) > 1,
                spec_dict,
            )
            for idx, (a_doc, a_path, _a_sha) in enumerate(ordered_audits)
        ]
        with ProcessPoolExecutor(max_workers=min(int(chained_workers), len(worker_tasks))) as pool:
            for res_h, wall_h in pool.map(_replay_hour_worker, worker_tasks):
                chained_results.append(res_h)
                chained_wall_secs.append(wall_h)
    else:
        for idx, (a_doc, a_path, _a_sha) in enumerate(ordered_audits):
            t_seg = time.monotonic()
            res_h = replay_sealed_hour(
                a_path,
                spot_instrument=spot_instrument,
                work_dir=work_dir / f"seg_{idx:04d}_{a_doc['hour_utc']}",
                trade_every_n_quotes=trade_every_n_quotes,
                resume_from_checkpoint=True,
                allow_empty_terminal_seal=(len(ordered_audits) > 1),
            )
            chained_results.append(res_h)
            chained_wall_secs.append(time.monotonic() - t_seg)

    # Phase 2b: Bounded-memory streaming continuous replay (single BacktestEngine, one segment in RAM at a time)
    cont_gate = SynchronousRiskGate(config=cfg, store=cont_store)
    cont_metrics: dict[str, Any] = {}
    cont_engine = BacktestEngine(
        BacktestEngineConfig(
            trader_id=TraderId(cfg.trader_id),
            logging=LoggerConfig(stdout_level=LogLevel.ERROR),
        )
    )
    cont_engine.add_venue(
        venue=VENUE,
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        starting_balances=starting_balances,
        book_type=BookType.L1_MBP,
        fee_model=MakerTakerFeeModel(maker_rate=Decimal("0.001"), taker_rate=Decimal("0.001")),
        liquidity_consumption=True,
        bar_execution=False,
    )
    cont_engine.add_instrument(spot_instrument)
    cont_strat = SandboxHourlyAuditStrategy(
        SandboxHourlyAuditStrategyConfig(
            spot_symbol=spot_sym,
            trade_every_n_quotes=used_freq,
            risk_gate=cont_gate,
            hourly_writer=None,
            metrics=cont_metrics,
            online=False,
            subscribe_factor_usdm=False,
        )
    )
    cont_engine.add_strategy(cont_strat)

    boundary_comparisons: list[dict[str, Any]] = []
    first_divergence: dict[str, Any] | None = None
    total_ticks_streamed = 0
    engine_started = False
    peak_rss_mib = _read_rss_mib()

    try:
        for idx, (a_doc, a_path, _a_sha) in enumerate(ordered_audits):
            t_seg_start = time.monotonic()
            res_h = chained_results[idx]

            prev_cont_total_rej = cont_store.total_risk_rejections_count()
            ev_p = _resolve_events_path(a_doc, a_path)
            seg_ticks, _, _, _ = _load_spot_ticks_from_events_gz(ev_p, spot_instrument)
            seg_tick_count = len(seg_ticks)
            total_ticks_streamed += seg_tick_count

            if seg_ticks:
                cont_engine.add_data(seg_ticks)
                cont_engine.run(streaming=True)
                cont_engine.clear_data()
                engine_started = True
            del seg_ticks

            rss_now = _read_rss_mib()
            if rss_now is not None and (peak_rss_mib is None or rss_now > peak_rss_mib):
                peak_rss_mib = rss_now

            c_pos, _ = cont_store.get_position("SPOT", spot_sym)
            c_eq = cont_store.marked_equity_usdt()
            c_fees = {k: str(v) for k, v in cont_store.fees_by_asset().items()}
            c_total_rej = cont_store.total_risk_rejections_count()
            c_interval_rej = c_total_rej - prev_cont_total_rej
            c_sched = cont_store.get_schedule_quote_count()
            c_fills = int(cont_metrics.get("fills_count", 0))
            c_open_orders = cont_store.list_open_orders()
            c_intents_sha = (
                cont_metrics["intents_hasher"].hexdigest()
                if cont_metrics.get("intents_hasher") is not None
                else hashlib.sha256().hexdigest()
            )

            seg_diffs: list[str] = []
            if c_intents_sha != res_h["replayed_intents_sha256"]:
                seg_diffs.append("intents_sha256")
            if str(c_pos) != str(res_h["replayed_pos_qty"]):
                seg_diffs.append("position_qty")
            if Decimal(str(c_eq)) != Decimal(str(res_h["replayed_equity_usdt"])):
                seg_diffs.append("marked_equity_usdt")
            if c_fees != res_h["replayed_fees_by_asset"]:
                seg_diffs.append("fees_by_asset")
            if c_total_rej != int(res_h["replayed_rejections_count"]):
                seg_diffs.append("total_rejections_count")
            if c_interval_rej != int(res_h["replayed_interval_rejections_count"]):
                seg_diffs.append("interval_rejections_count")
            if c_sched != int(res_h["replayed_schedule_quote_count"]):
                seg_diffs.append("schedule_quote_count")
            if c_fills != int(res_h["replayed_fills_count"]):
                seg_diffs.append("fills_count")
            if len(c_open_orders) != int(res_h["replayed_open_orders_count"]):
                seg_diffs.append("open_orders_count")

            b_rec = {
                "segment_index": idx,
                "hour_utc": a_doc["hour_utc"],
                "seal_reason": a_doc.get("seal_reason"),
                "spot_ticks": seg_tick_count,
                "chained_wall_secs": round(chained_wall_secs[idx], 3),
                "streaming_wall_secs": round(time.monotonic() - t_seg_start, 3),
                "rss_mib": rss_now,
                "exact_match": not seg_diffs,
                "diff_fields": seg_diffs,
                "continuous_schedule_quote_count": c_sched,
                "continuous_pos_qty": str(c_pos),
                "continuous_equity_usdt": str(c_eq),
                "continuous_total_rejections": c_total_rej,
            }
            boundary_comparisons.append(b_rec)
            if seg_diffs and first_divergence is None:
                first_divergence = {
                    "segment_index": idx,
                    "hour_utc": a_doc["hour_utc"],
                    "diff_fields": seg_diffs,
                    "continuous": {
                        "intents_sha256": c_intents_sha,
                        "pos_qty": str(c_pos),
                        "equity_usdt": str(c_eq),
                        "fees_by_asset": c_fees,
                        "total_rejections": c_total_rej,
                        "interval_rejections": c_interval_rej,
                        "schedule_quote_count": c_sched,
                        "fills_count": c_fills,
                    },
                    "chained": {
                        "intents_sha256": res_h["replayed_intents_sha256"],
                        "pos_qty": res_h["replayed_pos_qty"],
                        "equity_usdt": res_h["replayed_equity_usdt"],
                        "fees_by_asset": res_h["replayed_fees_by_asset"],
                        "total_rejections": res_h["replayed_rejections_count"],
                        "interval_rejections": res_h["replayed_interval_rejections_count"],
                        "schedule_quote_count": res_h["replayed_schedule_quote_count"],
                        "fills_count": res_h["replayed_fills_count"],
                    },
                }

            # Reset ONLY per-hour window metrics on the continuous strategy (NEVER schedule_quote_count!)
            reset_hourly_window_metrics(cont_metrics)

        if engine_started:
            cont_engine.end()
    finally:
        cont_engine.dispose()

    cont_pos, _ = cont_store.get_position("SPOT", spot_sym)
    cont_eq = cont_store.marked_equity_usdt()
    cont_fees = {k: str(v) for k, v in cont_store.fees_by_asset().items()}
    cont_total_rejections = cont_store.total_risk_rejections_count()
    cont_sched_final = cont_store.get_schedule_quote_count()
    cont_store.close()

    last_chained = chained_results[-1]
    all_boundaries_match = all(b["exact_match"] for b in boundary_comparisons)
    cont_vs_chained_match = (
        all_boundaries_match
        and str(cont_pos) == str(last_chained["replayed_pos_qty"])
        and Decimal(str(cont_eq)) == Decimal(str(last_chained["replayed_equity_usdt"]))
        and cont_fees == last_chained["replayed_fees_by_asset"]
        and cont_total_rejections == int(last_chained["replayed_rejections_count"])
        and cont_sched_final == int(last_chained["replayed_schedule_quote_count"])
    )

    for idx_h, r_h in enumerate(chained_results):
        if r_h["status"] == "MISMATCH":
            detail = ",".join(r_h.get("mismatch_reasons") or [])
            mismatch_reasons.append(f"HOUR_REPLAY_MISMATCH:seg={idx_h}:{detail}" if detail else f"HOUR_REPLAY_MISMATCH:seg={idx_h}")
        elif r_h["status"] == "INSUFFICIENT":
            detail = ",".join(r_h.get("mismatch_reasons") or [])
            insufficient_reasons.append(
                f"HOUR_REPLAY_INSUFFICIENT:seg={idx_h}:{detail}" if detail else f"HOUR_REPLAY_INSUFFICIENT:seg={idx_h}"
            )
    if not cont_vs_chained_match:
        mismatch_reasons.append("CONTINUOUS_VS_CHAINED_MISMATCH")
    if total_ticks_streamed == 0:
        insufficient_reasons.append("EMPTY_RUN_ZERO_SPOT_TICKS")

    all_reasons = mismatch_reasons + insufficient_reasons
    if mismatch_reasons:
        status = "MISMATCH"
    elif insufficient_reasons:
        status = "INSUFFICIENT"
    else:
        status = "PASSED"

    return {
        "status": status,
        "mismatch_reasons": all_reasons,
        "insufficient_reasons": insufficient_reasons,
        "missing_hours": missing_hours,
        "hours_checked": len(chained_results),
        "total_spot_ticks_replayed": total_ticks_streamed,
        "replay_mode": "streaming_bounded_memory",
        "replay_wall_secs": round(time.monotonic() - t_replay_start, 3),
        "peak_rss_mib": peak_rss_mib,
        "continuous_final_pos_qty": str(cont_pos),
        "continuous_final_equity_usdt": str(cont_eq),
        "continuous_final_fees_by_asset": cont_fees,
        "continuous_final_rejections_count": cont_total_rejections,
        "continuous_final_schedule_quote_count": cont_sched_final,
        "chained_final_pos_qty": last_chained["replayed_pos_qty"],
        "chained_final_equity_usdt": last_chained["replayed_equity_usdt"],
        "continuous_vs_chained_exact_match": cont_vs_chained_match,
        "all_hour_boundaries_exact_match": all_boundaries_match,
        "first_divergence": first_divergence,
        "boundary_comparisons": boundary_comparisons,
        "hours": chained_results,
    }


def verify_soak_run(
    state_dir: Path,
    *,
    spot_instrument: Any,
    work_dir: Path,
    min_duration_secs: float | None = None,
    expected_run_id: str | None = None,
    trade_every_n_quotes: int | None = None,
    chained_workers: int = 1,
) -> dict[str, Any]:
    """Strict soak verifier requiring pre-locked run_manifest.json, run_final_summary.json & full chain/replay pass."""
    sdir = Path(state_dir)
    manifest_path = sdir / "run_manifest.json"
    summary_path = sdir / "run_final_summary.json"

    insufficient_reasons: list[str] = []
    mismatch_reasons: list[str] = []

    if not manifest_path.is_file():
        insufficient_reasons.append("MISSING_RUN_MANIFEST")
    if not summary_path.is_file():
        insufficient_reasons.append("MISSING_RUN_FINAL_SUMMARY")
    if insufficient_reasons:
        return {
            "status": "INSUFFICIENT",
            "mismatch_reasons": insufficient_reasons,
            "insufficient_reasons": insufficient_reasons,
            "state_dir": str(sdir),
        }

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    final_summary = json.loads(summary_path.read_text(encoding="utf-8"))

    run_id = manifest.get("run_id")
    if not run_id:
        insufficient_reasons.append("MANIFEST_MISSING_RUN_ID")
    if expected_run_id is not None and run_id != expected_run_id:
        mismatch_reasons.append(f"RUN_ID_MISMATCH:expected={expected_run_id},got={run_id}")
    if final_summary.get("run_id") != run_id:
        mismatch_reasons.append(f"SUMMARY_RUN_ID_MISMATCH:{final_summary.get('run_id')}!={run_id}")
    if final_summary.get("git_sha") != manifest.get("git_sha"):
        mismatch_reasons.append("SUMMARY_GIT_SHA_MISMATCH")

    elapsed = final_summary.get("elapsed_monotonic_secs")
    if min_duration_secs is not None:
        if elapsed is None or float(elapsed) < float(min_duration_secs):
            insufficient_reasons.append(f"DURATION_BELOW_MIN:elapsed={elapsed}<min={min_duration_secs}")

    audits = sorted(sdir.glob("audit_*.hour-audit.json"))
    replay_res = replay_sealed_run(
        audits,
        spot_instrument=spot_instrument,
        work_dir=work_dir,
        trade_every_n_quotes=trade_every_n_quotes,
        require_complete_run=True,
        expected_manifest=manifest,
        expected_final_summary=final_summary,
        chained_workers=chained_workers,
    )

    if replay_res["status"] == "MISMATCH":
        mismatch_reasons.extend(replay_res.get("mismatch_reasons") or [])
    elif replay_res["status"] == "INSUFFICIENT":
        insufficient_reasons.extend(replay_res.get("insufficient_reasons") or replay_res.get("mismatch_reasons") or [])

    all_reasons = mismatch_reasons + insufficient_reasons
    if mismatch_reasons:
        status = "MISMATCH"
    elif insufficient_reasons:
        status = "INSUFFICIENT"
    else:
        status = "PASSED"

    return {
        "status": status,
        "mismatch_reasons": all_reasons,
        "insufficient_reasons": insufficient_reasons,
        "state_dir": str(sdir),
        "run_id": run_id,
        "git_sha": manifest.get("git_sha"),
        "nautilus_version": manifest.get("nautilus_version"),
        "elapsed_monotonic_secs": elapsed,
        "min_duration_secs": min_duration_secs,
        "total_callbacks": final_summary.get("total_callbacks"),
        "total_spot_callbacks": final_summary.get("total_spot_callbacks"),
        "total_fills": final_summary.get("total_fills"),
        "total_intents": final_summary.get("total_intents"),
        "total_risk_rejections": final_summary.get("total_risk_rejections"),
        "replay": replay_res,
    }


async def run_sandbox_session(
    *,
    state_dir: Path,
    duration_secs: float = 30.0,
    spot_symbol: str = "BTCUSDT",
    factor_usdm_symbol: str = "SOLUSDT",
    trade_every_n_quotes: int = 200,
    repo_root: Path | None = None,
    run_id: str | None = None,
    heartbeat_interval_secs: float = 60.0,
) -> dict[str, Any]:
    """Run zero-credential LiveNode(Environment.SANDBOX) holding process lock BEFORE opening DB or writing manifest."""
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    cfg = Mnt4RiskConfig(
        environment="SANDBOX",
        account_id="BINANCE-SANDBOX-72H",
        trader_id="MNT4-SANDBOX-001",
        allowed_markets=frozenset({"SPOT"}),
        allowed_symbols=frozenset({spot_symbol}),
        starting_equity_usdt=Decimal("50"),
        max_daily_loss_usdt=Decimal("2"),
        max_order_notional_usdt=Decimal("50"),
        max_abs_position_qty={spot_symbol: Decimal("0.01")},
    )
    lock_path = state_dir / "sandbox_keyed.lock"
    db_path = state_dir / "sandbox_risk.sqlite3"
    rroot = repo_root or Path(__file__).resolve().parents[1]
    git_sha = _git_sha(rroot)
    started_utc_ns = time.time_ns()
    started_monotonic_ns = time.monotonic_ns()
    effective_run_id = run_id or f"mnt4r-{datetime.fromtimestamp(started_utc_ns / 1e9, tz=timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{git_sha[:7]}-{uuid.uuid4().hex[:6]}"

    with SingleKeyedProcessLock(lock_path, environment=cfg.environment, account_id=cfg.account_id, trader_id=cfg.trader_id):
        store = PersistentUtcRiskStateStore(
            db_path,
            environment=cfg.environment,
            account_id=cfg.account_id,
            trader_id=cfg.trader_id,
            starting_equity_usdt=cfg.starting_equity_usdt,
        )
        gate = SynchronousRiskGate(config=cfg, store=store)

        metadata = {
            "manifest_schema_version": MANIFEST_SCHEMA_VERSION,
            "run_id": effective_run_id,
            "git_sha": git_sha,
            "nautilus_version": _nautilus_pkg_version(),
            "environment": "SANDBOX",
            "zero_live_credentials": True,
            "process_lock_scope": "single_host_exclusive_flock",
            "reconciliation_mode": "SANDBOX_SIMULATED_NO_EXCHANGE_RECONCILIATION",
            "schedule_mode": "global_cumulative_spot_quotes",
            "fee_model": {"type": "MakerTakerFeeModel", "maker_rate": "0.001", "taker_rate": "0.001"},
            "started_utc_ns": started_utc_ns,
            "started_utc_iso": _utc_iso(started_utc_ns),
            "started_monotonic_ns": started_monotonic_ns,
            "expected_duration_secs": float(duration_secs),
            "spot_symbol": spot_symbol,
            "factor_usdm_symbol": factor_usdm_symbol,
            "trade_every_n_quotes": int(trade_every_n_quotes),
            "risk_starting_equity_usdt": str(cfg.starting_equity_usdt),
            "risk_max_daily_loss_usdt": str(cfg.max_daily_loss_usdt),
            "pid": os.getpid(),
        }
        _atomic_write_json(state_dir / "run_manifest.json", metadata)

        metrics: dict[str, Any] = {}
        writer = HourlySanitizedWriter(
            state_dir=state_dir,
            risk_gate=gate,
            metrics=metrics,
            spot_symbol=spot_symbol,
            metadata=metadata,
        )

        spot_iid = f"{spot_symbol}.BINANCE"
        usdm_iid = f"{factor_usdm_symbol}-PERP.BINANCE"
        node = (
            LiveNode.builder("MNT4-SANDBOX-72H", TraderId(cfg.trader_id), Environment.SANDBOX)
            .with_logging(LoggerConfig(stdout_level=LogLevel.WARNING))
            .with_risk_engine_config(cfg.to_nautilus_risk_engine_config())
            .with_timeout_connection(15)
            .with_timeout_disconnection_secs(3)
            .with_delay_post_stop_secs(1)
            .with_delay_shutdown_secs(1)
            .with_reconciliation(reconciliation=False)
            .add_data_client(
                "BINANCE-SPOT",
                BinanceDataClientFactory(),
                BinanceDataClientConfig(
                    product_type=BinanceProductType.SPOT,
                    environment=BinanceEnvironment.LIVE,
                    spot_market_data_mode=BinanceSpotMarketDataMode.Json,
                    us=False,
                    instrument_provider=BinanceInstrumentProviderConfig(load_all=False, load_ids=[spot_iid]),
                    instrument_refresh_interval_secs=0,
                    instrument_status_poll_secs=0,
                ),
            )
            .add_data_client(
                "BINANCE-USDM",
                BinanceDataClientFactory(),
                BinanceDataClientConfig(
                    product_type=BinanceProductType.USD_M,
                    environment=BinanceEnvironment.LIVE,
                    instrument_provider=BinanceInstrumentProviderConfig(load_all=False, load_ids=[usdm_iid]),
                    instrument_refresh_interval_secs=0,
                    instrument_status_poll_secs=0,
                ),
            )
            .add_simulated_exec_client(
                "BINANCE",
                SandboxExecutionClientFactory(),
                SandboxExecutionClientConfig(
                    venue=VENUE,
                    account_id=AccountId(cfg.account_id),
                    account_type=AccountType.CASH,
                    oms_type=OmsType.NETTING,
                    book_type=BookType.L1_MBP,
                    starting_balances=[Money.from_str("50.00000000 USDT")],
                    fee_model=MakerTakerFeeModel(maker_rate=Decimal("0.001"), taker_rate=Decimal("0.001")),
                    liquidity_consumption=True,
                    bar_execution=False,
                ),
            )
            .build()
        )
        strat = SandboxHourlyAuditStrategy(
            SandboxHourlyAuditStrategyConfig(
                spot_symbol=spot_symbol,
                factor_usdm_symbol=factor_usdm_symbol,
                trade_every_n_quotes=trade_every_n_quotes,
                risk_gate=gate,
                hourly_writer=writer,
                metrics=metrics,
                online=True,
            )
        )
        node.add_strategy(strat)

        def _write_heartbeat() -> None:
            now_utc = time.time_ns()
            hb = {
                "run_id": effective_run_id,
                "utc_ns": now_utc,
                "utc_iso": _utc_iso(now_utc),
                "elapsed_monotonic_secs": round((time.monotonic_ns() - started_monotonic_ns) / 1e9, 3),
                "expected_duration_secs": float(duration_secs),
                "current_hour_utc": writer.cur_hour,
                "sealed_segments_count": len(writer.sealed_paths),
                "schedule_quote_count": store.get_schedule_quote_count(),
                "current_hour_callbacks": int(metrics.get("callbacks", 0)),
                "current_hour_spot_callbacks": int(metrics.get("spot_callbacks", 0)),
                "cumulative_callbacks": writer.run_totals["total_callbacks"] + int(metrics.get("callbacks", 0)),
                "cumulative_spot_callbacks": writer.run_totals["total_spot_callbacks"] + int(metrics.get("spot_callbacks", 0)),
                "cumulative_fills": writer.run_totals["total_fills"] + int(metrics.get("fills_count", 0)),
                "cumulative_risk_rejections": store.total_risk_rejections_count(),
                "rss_mib": _read_rss_mib(),
                "disk_free_gib": _read_disk_free_gib(state_dir),
                "pid": os.getpid(),
            }
            _atomic_write_json(state_dir / "heartbeat.json", hb)

        async def _stopper() -> None:
            await asyncio.sleep(duration_secs)
            strat.shutdown_system("M-NT4 sandbox duration complete")

        async def _hour_watcher() -> None:
            last_hb = 0.0
            while True:
                await asyncio.sleep(5.0)
                writer.check_wall_clock_hour_boundary()
                now_m = time.monotonic()
                if now_m - last_hb >= heartbeat_interval_secs:
                    _write_heartbeat()
                    last_hb = now_m

        _write_heartbeat()
        task = asyncio.create_task(_stopper())
        watch_task = asyncio.create_task(_hour_watcher())
        try:
            await asyncio.wait_for(node.run_async(), timeout=duration_secs + 30.0)
        finally:
            task.cancel()
            watch_task.cancel()
            sealed_path = writer.seal_current_hour(reason="session_end")
            _write_heartbeat()
            final_pos, _ = store.get_position("SPOT", spot_symbol)
            final_eq = store.marked_equity_usdt()
            final_fees = {k: str(v) for k, v in store.fees_by_asset().items()}
            final_rejections = store.total_risk_rejections_count()
            final_sched = store.get_schedule_quote_count()
            node.dispose()
            store.close()

    ended_utc_ns = time.time_ns()
    elapsed_monotonic_secs = round((time.monotonic_ns() - started_monotonic_ns) / 1e9, 3)
    audit = json.loads(sealed_path.read_text(encoding="utf-8"))
    final_audit_sha = hashlib.sha256(sealed_path.read_bytes()).hexdigest()
    overall_ok = (
        writer.run_totals["total_callbacks"] > 0
        and writer.run_totals["total_spot_callbacks"] > 0
        and len(writer.sealed_paths) > 0
    )
    run_final_summary = {
        "summary_schema_version": "mnt4r-soak-summary.v2",
        "run_id": effective_run_id,
        "git_sha": git_sha,
        "nautilus_version": metadata["nautilus_version"],
        "status": "PASSED" if overall_ok else "FAILED",
        "started_utc_ns": started_utc_ns,
        "started_utc_iso": metadata["started_utc_iso"],
        "ended_utc_ns": ended_utc_ns,
        "ended_utc_iso": _utc_iso(ended_utc_ns),
        "elapsed_monotonic_secs": elapsed_monotonic_secs,
        "expected_duration_secs": float(duration_secs),
        "total_callbacks": writer.run_totals["total_callbacks"],
        "total_spot_callbacks": writer.run_totals["total_spot_callbacks"],
        "total_event_rows": writer.run_totals["total_event_rows"],
        "total_fills": writer.run_totals["total_fills"],
        "total_intents": writer.run_totals["total_intents"],
        "total_gaps": writer.run_totals["total_gaps"],
        "total_risk_rejections": final_rejections,
        "final_schedule_quote_count": final_sched,
        "final_position_qty": str(final_pos),
        "final_marked_equity_usdt": str(final_eq),
        "final_fees_by_asset": final_fees,
        "sealed_audits_count": len(writer.sealed_audit_records),
        "sealed_audits": writer.sealed_audit_records,
        "final_audit_filename": sealed_path.name,
        "final_audit_sha256": final_audit_sha,
    }
    _atomic_write_json(state_dir / "run_final_summary.json", run_final_summary)

    return {
        "status": run_final_summary["status"],
        "run_id": effective_run_id,
        "sealed_audit_path": str(sealed_path),
        "all_sealed_paths": [str(p) for p in writer.sealed_paths],
        "run_final_summary": run_final_summary,
        "audit": audit,
    }


__all__ = [
    "AUDIT_SCHEMA_VERSION",
    "HourlySanitizedWriter",
    "MANIFEST_SCHEMA_VERSION",
    "SandboxHourlyAuditStrategy",
    "SandboxHourlyAuditStrategyConfig",
    "recalculate_soak_latency",
    "replay_sealed_hour",
    "replay_sealed_run",
    "reset_hourly_window_metrics",
    "run_sandbox_session",
    "verify_soak_run",
]
