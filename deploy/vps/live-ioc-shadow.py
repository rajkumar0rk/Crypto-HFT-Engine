#!/usr/bin/env python3
"""Read-only Live BTC IOC shadow evaluator.

Captures public market data with the existing raw-capture command and correlates
it with append-only Live order-intent state files. It never opens an exchange
private API, writes to the Live journal, or submits/cancels orders.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import decimal
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

CAPS_PPM = (500, 750, 1000, 1500)
TICK_MICRO = 500_000  # BTCUSD tick size: USD 0.50, represented in micro-USD.
QUOTE_MAX_AGE_NS = 300_000_000
ARRIVAL_SETTLE_NS = 100_000_000
MAX_RAW_SEGMENT_SECONDS = 180
MIN_FREE_BYTES = 1_610_612_736  # pause below 1.5 GiB free; never delete existing evidence.
MAX_QUOTES = 120_000
ESTIMATED_EXCHANGE_CREATE_OFFSET_NS = 250_000_000
MAX_SHADOW_FILE_BYTES = 8 * 1024 * 1024
SHADOW_ROTATIONS = 3
MAX_CAPTURE_LOG_BYTES = 2 * 1024 * 1024
CAPTURE_LOG_ROTATIONS = 1
MAX_MANAGED_OUTPUT_BYTES = 40 * 1024 * 1024


def utc(ns: int | None) -> str | None:
    if ns is None:
        return None
    return dt.datetime.fromtimestamp(ns / 1_000_000_000, tz=dt.timezone.utc).isoformat()


def dec(v: Any) -> decimal.Decimal | None:
    try:
        x = decimal.Decimal(str(v))
        return x if x.is_finite() else None
    except (decimal.InvalidOperation, ValueError, TypeError):
        return None


def decode_delta_bbo(payload: bytes, received_utc_ns: int) -> dict[str, Any] | None:
    try:
        obj = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if isinstance(obj, dict) and isinstance(obj.get("data"), dict):
        obj = obj["data"]
    if not isinstance(obj, dict) or obj.get("type") != "ob_l1" or obj.get("sy") != "BTCUSD":
        return None
    bid, ask = dec(obj.get("bp")), dec(obj.get("ap"))
    bid_size, ask_size = dec(obj.get("bs")), dec(obj.get("as"))
    if None in (bid, ask, bid_size, ask_size) or bid <= 0 or ask < bid or bid_size < 0 or ask_size < 0:
        return None
    try:
        exchange_ts = int(obj.get("ts", 0)) * 1_000  # Delta ob_l1 ts is microseconds.
    except (TypeError, ValueError):
        exchange_ts = 0
    return {
        "received_utc_ns": received_utc_ns,
        "exchange_ns": exchange_ts,
        "bid_micro": int(bid * 1_000_000),
        "ask_micro": int(ask * 1_000_000),
        "bid_size": str(bid_size),
        "ask_size": str(ask_size),
    }


def limit_price_micro(side: str, quote: dict[str, Any], cap_ppm: int, tick_micro: int = TICK_MICRO) -> int:
    """Mirror live_btc::with_marketable_ioc rounding for a variable cap."""
    side = side.lower()
    if cap_ppm < 0 or cap_ppm >= 1_000_000 or tick_micro <= 0:
        raise ValueError("invalid cap or tick")
    if side == "buy":
        raw = quote["ask_micro"] * (1_000_000 + cap_ppm) // 1_000_000
        return raw // tick_micro * tick_micro
    if side == "sell":
        numerator = quote["bid_micro"] * (1_000_000 - cap_ppm)
        raw = (numerator + 999_999) // 1_000_000
        return (raw + tick_micro - 1) // tick_micro * tick_micro
    raise ValueError("side must be buy or sell")


def simulate_top_of_book(side: str, lots: int, quote: dict[str, Any] | None,
                         limit_micro: int | None) -> str:
    if quote is None or limit_micro is None:
        return "unavailable_quote"
    if side.lower() == "buy":
        if quote["ask_micro"] > limit_micro:
            return "price_not_crossed"
        available = dec(quote["ask_size"])
    else:
        if quote["bid_micro"] < limit_micro:
            return "price_not_crossed"
        available = dec(quote["bid_size"])
    if available is None:
        return "unknown_size"
    if available >= decimal.Decimal(lots):
        return "top_level_fillable"
    # We only claim top-of-book availability. Deeper levels may still fill.
    return "top_level_insufficient_depth_unknown"


def nearest_quote(quotes: collections.deque, timestamp_ns: int) -> dict[str, Any] | None:
    # Causal lookup only: never use a quote received after the event timestamp.
    for q in reversed(quotes):
        received = q["received_utc_ns"]
        exchange = q.get("exchange_ns")
        if received <= timestamp_ns:
            if exchange is None or exchange > timestamp_ns:
                return None
            return q if (
                timestamp_ns - received <= QUOTE_MAX_AGE_NS
                and timestamp_ns - exchange <= QUOTE_MAX_AGE_NS
            ) else None
    return None


def raw_tail(path: Path, process: subprocess.Popen, quotes: collections.deque,
             stop: threading.Event, errors: list[str]) -> None:
    """Follow the HFTRAW01 append-only file while raw-capture is running."""
    try:
        while not path.exists() and process.poll() is None and not stop.is_set():
            time.sleep(0.05)
        if not path.exists():
            return
        with path.open("rb", buffering=0) as f:
            header = f.read(16)
            while len(header) < 16 and process.poll() is None and not stop.is_set():
                time.sleep(0.02)
                f.seek(0)
                header = f.read(16)
            if len(header) != 16 or header[:8] != b"HFTRAW01":
                errors.append("invalid_or_incomplete_raw_header")
                return
            anchor = int.from_bytes(header[8:16], "little")
            while not stop.is_set():
                start = f.tell()
                h = f.read(13)
                if len(h) < 13:
                    if process.poll() is not None:
                        break
                    f.seek(start)
                    time.sleep(0.02)
                    continue
                source = h[0]
                local_ns = int.from_bytes(h[1:9], "little")
                length = int.from_bytes(h[9:13], "little")
                if length > 512 * 1024:
                    errors.append("raw_frame_exceeds_maximum")
                    return
                payload = f.read(length)
                if len(payload) < length:
                    if process.poll() is not None:
                        errors.append("truncated_raw_frame")
                        break
                    f.seek(start)
                    time.sleep(0.02)
                    continue
                if source != 0 or length == 0:
                    continue
                quote = decode_delta_bbo(payload, anchor + local_ns)
                if quote is not None:
                    quotes.append(quote)
                    while len(quotes) > MAX_QUOTES:
                        quotes.popleft()
    except Exception as e:  # surfaced in status, never allowed to stop Live
        errors.append(type(e).__name__ + ":" + str(e)[:160])


def state_intents(state_dir: Path, capture_start_ns: int, seen: dict[str, dict[str, Any]], scanned: set[str]) -> None:
    if not state_dir.is_dir():
        return
    for path in sorted(state_dir.glob("*.state.json")):
        if path.name in scanned:
            continue
        scanned.add(path.name)
        try:
            state = json.loads(path.read_text())
            pending = state.get("pending")
            if not isinstance(pending, dict):
                continue
            intent = pending.get("intent") or {}
            trace = pending.get("trace") or {}
            body = pending.get("body") or {}
            signal_id = trace.get("signal_id")
            observed = trace.get("signal_observed_ns")
            if not isinstance(signal_id, str) or not isinstance(observed, int) or observed < capture_start_ns:
                continue
            if intent.get("reduce_only") is True:
                continue  # This evaluator is specifically for new entries.
            client_id = intent.get("id")
            side = str(body.get("side") or intent.get("side") or "").lower()
            if side not in ("buy", "sell") or not isinstance(client_id, str):
                continue
            row = seen.setdefault(signal_id, {
                "signal_id": signal_id, "client_order_id": client_id,
                "signal_observed_ns": observed, "side": side,
                "lots": int(intent.get("size", 0)), "source": trace.get("source"),
                "first_state_seq": state.get("seq"),
            })
            if row["client_order_id"] != client_id:
                continue
            for k in ("admitted_ns", "post_started_ns", "post_completed_ns", "exchange_ack_ns"):
                v = trace.get(k)
                if isinstance(v, int):
                    row[k] = v
            if body.get("limit_price") is not None:
                row["live_limit_price"] = str(body["limit_price"])
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            continue


def price_text(micro: int | None) -> str | None:
    if micro is None:
        return None
    return f"{micro // 1_000_000}.{micro % 1_000_000:06d}"


def quote_proxy(quote: dict[str, Any] | None, timestamp_ns: int | None) -> dict[str, Any] | None:
    if quote is None:
        return None
    age_ms = None if timestamp_ns is None else round(
        (timestamp_ns - quote["received_utc_ns"]) / 1_000_000, 3
    )
    return {
        **quote,
        "received_utc": utc(quote["received_utc_ns"]),
        "exchange_utc": utc(quote.get("exchange_ns")),
        "age_before_event_ms": age_ms,
    }


def cap_result(side: str, lots: int, ref: dict[str, Any] | None,
               arrival_quote: dict[str, Any] | None, cap_ppm: int) -> dict[str, Any]:
    limit = limit_price_micro(side, ref, cap_ppm) if ref else None
    status = simulate_top_of_book(side, lots, arrival_quote, limit)
    execution_micro = None
    slippage_bps = None
    fee_usd = None
    if arrival_quote is not None and ref is not None:
        execution_micro = arrival_quote["ask_micro"] if side == "buy" else arrival_quote["bid_micro"]
        reference_micro = ref["ask_micro"] if side == "buy" else ref["bid_micro"]
        if reference_micro > 0:
            signed_move = execution_micro - reference_micro if side == "buy" else reference_micro - execution_micro
            slippage_bps = round(signed_move / reference_micro * 10_000, 4)
        if status == "top_level_fillable":
            # BTCUSD contract value is 0.001 BTC; 590 ppm approximates
            # 0.05% taker commission plus 18% GST, per side.
            fee = (decimal.Decimal(execution_micro) / decimal.Decimal(1_000_000)
                   * decimal.Decimal("0.001") * decimal.Decimal(lots)
                   * decimal.Decimal(590) / decimal.Decimal(1_000_000))
            fee_usd = format(fee, "f")
    return {
        "cap_ppm": cap_ppm,
        "cap_pct": cap_ppm / 10_000,
        "limit_price": price_text(limit),
        "status": status,
        "arrival_executable_price": price_text(execution_micro) if status == "top_level_fillable" else None,
        "slippage_bps_vs_signal_quote": slippage_bps,
        "estimated_taker_fee_usd": fee_usd,
        "fee_assumption_ppm_per_side": 590,
    }


def make_shadow(signal: dict[str, Any], quotes: collections.deque) -> dict[str, Any]:
    observed = signal["signal_observed_ns"]
    post_started = signal.get("post_started_ns")
    post_completed = signal.get("post_completed_ns")
    post_ack = signal.get("exchange_ack_ns")

    # Keep three distinct quote observations. The estimated exchange-create
    # point is a proxy (POST start + 250 ms), not an exchange receive timestamp.
    ref = nearest_quote(quotes, observed)
    at_post_start = nearest_quote(quotes, post_started) if post_started else None
    estimated_create_ns = (
        post_started + ESTIMATED_EXCHANGE_CREATE_OFFSET_NS
        if post_started else None
    )
    at_estimated_create = nearest_quote(quotes, estimated_create_ns) if estimated_create_ns else None
    at_post_completed = nearest_quote(quotes, post_completed) if post_completed else None
    at_ack = nearest_quote(quotes, post_ack) if post_ack else None

    # Prefer the estimated exchange-create proxy. Do not use a slow HTTP
    # response timestamp as the primary execution quote when POST-start exists.
    primary_quote = at_estimated_create or at_post_start or at_ack or at_post_completed
    primary_event_ns = (
        estimated_create_ns if at_estimated_create is not None else
        post_started if at_post_start is not None else
        post_ack if at_ack is not None else post_completed
    )

    side, lots = signal["side"], signal["lots"]
    caps = []
    for cap in CAPS_PPM:
        result = cap_result(side, lots, ref, primary_quote, cap)
        result["status_at_post_start"] = (
            simulate_top_of_book(side, lots, at_post_start,
                                 limit_price_micro(side, ref, cap) if ref else None)
        )
        result["status_at_estimated_exchange_create"] = (
            simulate_top_of_book(side, lots, at_estimated_create,
                                 limit_price_micro(side, ref, cap) if ref else None)
        )
        result["status_at_post_completion"] = (
            simulate_top_of_book(side, lots, at_post_completed,
                                 limit_price_micro(side, ref, cap) if ref else None)
        )
        result["primary_quote_point"] = (
            "estimated_exchange_create" if at_estimated_create is not None else
            "post_start" if at_post_start is not None else
            "exchange_ack" if at_ack is not None else
            "post_completion" if at_post_completed is not None else
            "unavailable"
        )
        caps.append(result)

    return {
        "schema": "live-ioc-shadow-v2",
        "recorded_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "signal_id": signal["signal_id"],
        "client_order_id": signal["client_order_id"],
        "side": side,
        "lots": lots,
        "signal_observed_ns": observed,
        "signal_observed_utc": utc(observed),
        "admitted_ns": signal.get("admitted_ns"),
        "post_started_ns": post_started,
        "post_completed_ns": post_completed,
        "exchange_ack_ns": post_ack,
        "post_completed_utc": utc(post_completed),
        "estimated_exchange_create_ns": estimated_create_ns,
        "estimated_exchange_create_utc": utc(estimated_create_ns),
        "estimated_exchange_create_offset_ms": (
            ESTIMATED_EXCHANGE_CREATE_OFFSET_NS / 1_000_000
        ),
        "signal_to_post_start_ms": None if not post_started else
            round((post_started - observed) / 1_000_000, 3),
        "post_duration_ms": None if not post_started or not post_completed else
            round((post_completed - post_started) / 1_000_000, 3),
        "live_limit_price": signal.get("live_limit_price"),
        "reference_quote": quote_proxy(ref, observed),
        "post_start_quote_proxy": quote_proxy(at_post_start, post_started),
        "estimated_exchange_create_quote_proxy": quote_proxy(at_estimated_create, estimated_create_ns),
        "post_completion_quote_proxy": quote_proxy(at_post_completed, post_completed),
        "exchange_ack_quote_proxy": quote_proxy(at_ack, post_ack),
        "quote_timing_note": (
            "estimated_exchange_create is post_started_ns + 250 ms; it is a local "
            "analysis proxy, not a measured exchange receive timestamp. "
            "post_completion is recorded separately because HTTP response latency can be delayed."
        ),
        "execution_model": "top_of_book_only; deeper levels are not inferred",
        "fee_model_note": "estimated 590 ppm per side incl GST; verify account fee tier; no net PnL until paired exit",
        "caps": caps,
    }


def atomic_json(path: Path, obj: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":"), sort_keys=True))
    os.replace(tmp, path)


def rotate_bounded(path: Path, max_bytes: int, rotations: int) -> None:
    if not path.is_file() or path.stat().st_size < max_bytes:
        return
    for index in range(rotations - 1, 0, -1):
        src = path.with_name(path.name + f".{index}")
        dst = path.with_name(path.name + f".{index + 1}")
        if src.exists():
            if dst.exists():
                dst.unlink()
            os.replace(src, dst)
    if rotations > 0:
        first = path.with_name(path.name + ".1")
        if first.exists():
            first.unlink()
        os.replace(path, first)
    else:
        path.unlink()


def managed_output_bytes(out_dir: Path) -> int:
    # Historical *.raw.gz archives are deliberately excluded and preserved.
    total = 0
    for name in ("shadow.jsonl", "capture.log", "status.json"):
        p = out_dir / name
        if p.is_file():
            total += p.stat().st_size
        for index in range(1, 5):
            rotated = out_dir / f"{name}.{index}"
            if rotated.is_file():
                total += rotated.stat().st_size
    return total


def append_shadow(path: Path, record: dict[str, Any]) -> None:
    rotate_bounded(path, MAX_SHADOW_FILE_BYTES, SHADOW_ROTATIONS)
    encoded = json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n"
    with path.open("a", encoding="utf-8") as f:
        f.write(encoded)
        f.flush()
        os.fsync(f.fileno())


def run(args: argparse.Namespace) -> int:
    root = args.root
    state_dir = root / "data/live-btc/orders"
    out_dir = root / "data/live-ioc-shadow"
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(out_dir, 0o700)
    os.chmod(raw_dir, 0o700)
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        raise RuntimeError("existing crypto-hft-engine binary missing or not executable")
    if not state_dir.is_dir():
        raise RuntimeError("Live order journal directory missing; refusing to start blind")

    capture_start_ns = time.time_ns()
    quotes: collections.deque = collections.deque()
    seen: dict[str, dict[str, Any]] = {}
    completed: set[str] = set()
    scanned_state_files: set[str] = set()
    output = out_dir / "shadow.jsonl"
    status_path = out_dir / "status.json"
    capture_log_path = out_dir / "capture.log"
    stop_requested = False
    paused_for_disk = False
    raw_path: Path | None = None
    print("LIVE_IOC_SHADOW_STARTED read_only=true live_orders=false demo_changes=false archive_mode=compact_quotes", flush=True)

    try:
        while not stop_requested:
            usage = shutil.disk_usage(out_dir)
            if usage.free < MIN_FREE_BYTES:
                atomic_json(status_path, {
                    "state": "paused_for_disk_budget",
                    "read_only": True, "orders_enabled": False, "demo_modified": False,
                    "capture_start_utc": utc(capture_start_ns),
                    "signals_seen": len(seen), "signals_evaluated": len(completed),
                    "quotes_buffered": len(quotes), "last_quote_received_utc": utc(quotes[-1]["received_utc_ns"]) if quotes else None,
                    "caps_ppm": list(CAPS_PPM), "recording_mode": "compact_quotes_no_raw_archive",
                    "managed_output_bytes": managed_output_bytes(out_dir),
                    "disk_free_bytes": usage.free,
                    "errors": ["free_disk_below_1_5_gib; retrying_in_30s"],
                })
                time.sleep(30)
                continue

            rotate_bounded(capture_log_path, MAX_CAPTURE_LOG_BYTES, CAPTURE_LOG_ROTATIONS)
            stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            raw_path = raw_dir / f"market-{stamp}-{os.getpid()}.raw"
            errors: list[str] = []
            stop = threading.Event()
            proc: subprocess.Popen | None = None
            reader: threading.Thread | None = None
            paused_for_disk = False
            segment_started = time.monotonic()
            try:
                with capture_log_path.open("a", buffering=1) as capture_log:
                    proc = subprocess.Popen(
                        [str(args.binary), "raw-capture", str(raw_path),
                         str(min(args.segment_seconds, MAX_RAW_SEGMENT_SECONDS))],
                        stdout=capture_log, stderr=subprocess.STDOUT
                    )
                    reader = threading.Thread(
                        target=raw_tail, args=(raw_path, proc, quotes, stop, errors), daemon=True
                    )
                    reader.start()
                    last_scan = 0.0
                    last_status = 0.0
                    last_budget_check = 0.0

                    while proc.poll() is None:
                        now_mono = time.monotonic()
                        if now_mono - last_budget_check >= 5.0:
                            usage = shutil.disk_usage(out_dir)
                            output_bytes = managed_output_bytes(out_dir)
                            if usage.free < MIN_FREE_BYTES:
                                paused_for_disk = True
                                proc.send_signal(signal.SIGINT)
                                break
                            if output_bytes > MAX_MANAGED_OUTPUT_BYTES:
                                rotate_bounded(output, MAX_SHADOW_FILE_BYTES, SHADOW_ROTATIONS)
                            last_budget_check = now_mono

                        if now_mono - last_scan >= 0.20:
                            state_intents(state_dir, capture_start_ns, seen, scanned_state_files)
                            last_scan = now_mono

                        for sid, signal_row in list(seen.items()):
                            if sid in completed:
                                continue
                            post_started = signal_row.get("post_started_ns")
                            post_done = signal_row.get("post_completed_ns")
                            if post_done is None:
                                continue
                            settle_target = (
                                post_started + ESTIMATED_EXCHANGE_CREATE_OFFSET_NS + ARRIVAL_SETTLE_NS
                                if post_started else post_done + ARRIVAL_SETTLE_NS
                            )
                            if (not quotes or quotes[-1]["received_utc_ns"] < settle_target):
                                if now_mono - segment_started < args.segment_seconds + 10:
                                    continue
                            append_shadow(output, make_shadow(signal_row, quotes))
                            completed.add(sid)

                        if now_mono - last_status >= 1.0:
                            usage = shutil.disk_usage(out_dir)
                            atomic_json(status_path, {
                                "state": "running", "read_only": True, "orders_enabled": False,
                                "demo_modified": False, "capture_start_utc": utc(capture_start_ns),
                                "signals_seen": len(seen), "signals_evaluated": len(completed),
                                "quotes_buffered": len(quotes),
                                "last_quote_received_utc": utc(quotes[-1]["received_utc_ns"]) if quotes else None,
                                "caps_ppm": list(CAPS_PPM),
                                "recording_mode": "compact_quotes_no_raw_archive",
                                "active_raw_segment_bytes": raw_path.stat().st_size if raw_path.exists() else 0,
                                "managed_output_bytes": managed_output_bytes(out_dir),
                                "disk_free_bytes": usage.free,
                                "errors": errors[-10:],
                            })
                            last_status = now_mono
                        time.sleep(0.05)

            except KeyboardInterrupt:
                stop_requested = True
                if proc is not None and proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
            finally:
                if proc is not None:
                    try:
                        proc.wait(timeout=35)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5)
                stop.set()
                if reader is not None:
                    reader.join(timeout=5)

            state_intents(state_dir, capture_start_ns, seen, scanned_state_files)
            for sid, signal_row in list(seen.items()):
                if sid in completed or signal_row.get("post_completed_ns") is None:
                    continue
                append_shadow(output, make_shadow(signal_row, quotes))
                completed.add(sid)

            # Raw multi-venue frames are temporary transport input only.
            # Keep compact decoded BTC quote snapshots and replay results; do not
            # archive the large multi-feed raw segment on disk.
            if raw_path is not None and raw_path.exists():
                raw_path.unlink()

            usage = shutil.disk_usage(out_dir)
            atomic_json(status_path, {
                "state": "paused_for_disk_budget" if paused_for_disk else "running",
                "read_only": True, "orders_enabled": False, "demo_modified": False,
                "capture_start_utc": utc(capture_start_ns),
                "signals_seen": len(seen), "signals_evaluated": len(completed),
                "quotes_buffered": len(quotes),
                "last_quote_received_utc": utc(quotes[-1]["received_utc_ns"]) if quotes else None,
                "caps_ppm": list(CAPS_PPM),
                "recording_mode": "compact_quotes_no_raw_archive",
                "managed_output_bytes": managed_output_bytes(out_dir),
                "disk_free_bytes": usage.free,
                "errors": errors[-10:],
            })

            if paused_for_disk:
                time.sleep(30)
                continue
            if proc is not None and proc.returncode not in (0, -signal.SIGINT):
                print(f"RAW_CAPTURE_SEGMENT_EXIT={proc.returncode}; rotating and retrying", flush=True)
            if not stop_requested:
                time.sleep(1)

    finally:
        if raw_path is not None and raw_path.exists():
            raw_path.unlink()

    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--segment-seconds", type=int, default=MAX_RAW_SEGMENT_SECONDS)
    args = parser.parse_args()
    if args.segment_seconds < 60 or args.segment_seconds > MAX_RAW_SEGMENT_SECONDS:
        parser.error(f"segment-seconds must be 60..{MAX_RAW_SEGMENT_SECONDS}")
    try:
        return run(args)
    except Exception as e:
        print("LIVE_IOC_SHADOW_FATAL", type(e).__name__, str(e)[:300], file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
