"""Telegram-controlled Bybit linear perpetual price trigger bot.

Defaults to Bybit Demo Trading. This is an educational starter, not a managed service.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import queue
import threading
import time
import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import requests
import websocket
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env", override=True)

ROOT = Path(__file__).resolve().parent
STATE_PATH = ROOT / "bot-state.json"
DEMO = True
REST_BASE = "https://api-demo.bybit.com"
PUBLIC_WS = "wss://stream.bybit.com/v5/public/linear"
RECV_WINDOW = "10000"
MAX_RETRIES = 3
CLOCK_SYNC_INTERVAL = 300
ENTRY_RATIO = Decimal("1.00")
ORDER_PRICE_BUFFER = Decimal("0.002")

def maximum_qty(available, price, step, max_qty, fee):
    # Reserve opening and closing fees, plus conservative price movement.
    if min(available, price, step, max_qty) <= 0 or not Decimal(0) <= fee < Decimal("0.01"):
        raise RuntimeError("Invalid sizing inputs")
    cost = price * (1 + ORDER_PRICE_BUFFER) * (Decimal("0.1") + 2 * fee)
    return (min(available * ENTRY_RATIO / cost, max_qty) / step).to_integral_value(rounding=ROUND_DOWN) * step



def dec(value: Any) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Finite number required")
    return result


ROI_DEFAULTS = {"sl_pct":"10", "tp_pct":"10", "test_sl_pct":"1", "test_tp_pct":"1"}

def validate_roi(key, value):
    v = dec(value)
    if not Decimal("0.1") <= v <= (Decimal("90") if "sl_pct" in key else Decimal("900")):
        raise ValueError("ROI out of range")
    return format(v.normalize(), "f")

class ClosedPnlPending(RuntimeError):
    pass


class BybitAPIError(RuntimeError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(f"Bybit error {code}: {message}")


class Bot:
    def __init__(self) -> None:
        self.token = os.environ["TELEGRAM_BOT_TOKEN"].strip()
        self.allowed_user = int(os.environ["TELEGRAM_ALLOWED_USER_ID"])
        self.api_key = os.getenv("BYBIT_API_KEY", "").strip()
        self.api_secret = os.getenv("BYBIT_API_SECRET", "").strip()
        self.lock = threading.RLock()
        self.clock_lock = threading.Lock()
        self.trade_lock = threading.RLock()
        self.entry_busy = False
        self.entry_guard = None
        self.command_lock = threading.Lock()
        self.worker_beat = time.monotonic()
        self.clock_anchor = None
        self.clock_synced = None
        self.state = self.load_state()
        # Always require an explicit /run after a process restart.
        self.state["running"] = False
        for key, default in {"sl_pct":"10", "tp_pct":"10", "window_seconds":3600, "delta_usdt":"300", "hold_seconds":60}.items():
            self.state.setdefault(key, default) if key in ("delta_usdt", "sl_pct", "tp_pct") else self.state.__setitem__(key, default)
        for key, default in ROI_DEFAULTS.items():
            self.state[key] = validate_roi(key, self.state.get(key, default))
        self.state["auto_symbol"] = "BTCUSDT"
        self.state.pop("watches", None)
        self.state.pop("limit_usdt", None)
        self.test_mode = False
        self.test_single = False
        self.monitor_events = queue.Queue(maxsize=1000)
        self.outbox = queue.Queue(maxsize=1000)
        self.pnl_lock = threading.Lock()
        self.monitor_dropped = 0
        self.monitor_last = "없음"
        self.history_notice_at = None
        self.live_notice_at = None
        self.monitor_conflict = False
        self.signal_prev = (False, False)
        self.signal_times = [None, None]
        self.samples = []
        self.initial_history = False
        self.history_generation = 0
        self.history_ready = False
        self.history_error = None
        self.candidate = None
        self.last_tick = None
        self.feed_seen = time.monotonic()
        self.feed_warned = False
        self.alert_times = {}
        self.close_wait = {}
        self.state.setdefault("managed", {})
        self.state.setdefault("v94", {"wins": [], "forced": None, "day": None, "mode": None})
        if self.state["delta_usdt"] not in ("300", "400"):
            self.state["delta_usdt"] = "300"
        self.daily_valid_until = 0
        self.daily_checked = 0
        self.daily_retry_at = 0
        self.save()
        self.last_prices: dict[str, Decimal] = {}
        self.last_update_id = 0
        self.ws: websocket.WebSocketApp | None = None

    def roi_pair(self, test=False):
        prefix = "test_" if test else ""
        return tuple(dec(validate_roi(k, self.state.get(k, ROI_DEFAULTS[k]))) for k in (prefix+"sl_pct", prefix+"tp_pct"))

    def roi_summary(self):
        sl, tp = self.roi_pair()
        tsl, ttp = self.roi_pair(True)
        return f"정상 SL {sl}% | TP {tp}%\n테스트 SL {tsl}% | TP {ttp}% (ROI)"

    def load_state(self) -> dict[str, Any]:
        if STATE_PATH.exists():
            try:
                return json.loads(STATE_PATH.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError) as exc:
                raise RuntimeError("State file unreadable; trading blocked") from exc
        return {"running": False}

    def save(self) -> None:
        tmp = STATE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(STATE_PATH)

    def telegram(self, method: str, data: dict[str, Any]) -> Any:
        response = requests.post(f"https://api.telegram.org/bot{self.token}/{method}", json=data, timeout=25)
        response.raise_for_status()
        body = response.json()
        if not body.get("ok"):
            raise RuntimeError(f"Telegram API error: {body}")
        return body["result"]

    def say(self, text: str) -> None:
        try:
            self.outbox.put_nowait(text)
        except queue.Full:
            print("Telegram outbox full; notification dropped")

    def send_worker(self):
        while True:
            text = self.outbox.get()
            try:
                self.telegram("sendMessage", {"chat_id": self.allowed_user, "text": text})
            except Exception as exc:
                response = getattr(exc, "response", None)
                print("Telegram send error:", type(exc).__name__, getattr(response, "status_code", ""))

    def alert(self, key, message, exc=None):
        now = time.monotonic()
        if now - self.alert_times.get(key, -1e9) < 60:
            return
        self.alert_times[key] = now
        detail = ""
        if exc is not None:
            # Only expose controlled error messages; HTTP exceptions can contain credentials.
            detail = type(exc).__name__
            if isinstance(exc, RuntimeError):
                detail += ": " + str(exc)
            for secret in (self.token, self.api_key, self.api_secret):
                if secret:
                    detail = detail.replace(secret, "[HIDDEN]")
        self.say(f"⚠️ V10.3 {message}" + (f"\n원인: {detail[:500]}" if detail else "") + "\n/status 및 거래소 확인")

    def sync_clock(self, force=False):
        # Use monotonic time so OS clock changes do not invalidate signatures.
        with self.clock_lock:
            if not force and self.clock_synced is not None and time.monotonic() - self.clock_synced < CLOCK_SYNC_INTERVAL:
                return
            start = time.monotonic()
            response = requests.get(REST_BASE + "/v5/market/time", timeout=5)
            end = time.monotonic()
            response.raise_for_status()
            body = response.json()
            if body.get("retCode") != 0:
                raise RuntimeError("Bybit server time unavailable")
            if end - start > 2:
                raise RuntimeError("Bybit clock sync RTT too high")
            result = body.get("result") or {}
            if result.get("timeNano"):
                server_ms = int(result["timeNano"]) // 1000000
            elif body.get("time"):
                server_ms = int(body["time"])
            else:
                server_ms = int(result["timeSecond"]) * 1000
            self.clock_anchor = (server_ms, (start + end) / 2)
            self.clock_synced = end

    def server_timestamp(self):
        with self.clock_lock:
            server_ms, anchor = self.clock_anchor
            return int(server_ms + (time.monotonic() - anchor) * 1000) - 250

    def signed_request(self, method, path, params=None):
        # GET is safe to retry. POST is retried only after an explicit
        # timestamp rejection; ambiguous transport failures must not replay orders.
        force = False
        for attempt in range(MAX_RETRIES + 1):
            try:
                self.sync_clock(force=force)
            except (requests.RequestException, ValueError, KeyError, RuntimeError):
                if attempt == MAX_RETRIES:
                    raise
                time.sleep(min(2 ** attempt, 4))
                continue
            try:
                result = self._signed_once(method, path, params)
                if attempt:
                    self.monitor_event(f"API 복구 성공: {method} {path} | 재시도 {attempt}회")
                return result
            except BybitAPIError as exc:
                if exc.code == 10002:
                    force = True
                elif method == "GET" and exc.code in (10000, 10006, 10016):
                    force = False
                else:
                    raise
                if attempt == MAX_RETRIES:
                    raise
                self.monitor_event(f"API 재시도: {method} {path} | 오류 {exc.code}")
            except (requests.ConnectionError, requests.Timeout, requests.HTTPError, ValueError) as exc:
                if method != "GET" or attempt == MAX_RETRIES:
                    raise
                if isinstance(exc, requests.HTTPError) and (exc.response is None or exc.response.status_code not in (429, 500, 502, 503, 504)):
                    raise
                force = False
            time.sleep(min(2 ** attempt, 4))

    def _signed_once(self, method: str, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("Bybit API key/secret are missing. Add demo credentials to .env.")
        params = params or {}
        timestamp = str(self.server_timestamp())
        if method == "GET":
            query = urlencode(sorted((k, str(v)) for k, v in params.items()))
            payload = query
        else:
            query = ""
            payload = json.dumps(params, separators=(",", ":"))
        preimage = timestamp + self.api_key + RECV_WINDOW + payload
        signature = hmac.new(self.api_secret.encode(), preimage.encode(), hashlib.sha256).hexdigest()
        headers = {
            "X-BAPI-API-KEY": self.api_key,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-RECV-WINDOW": RECV_WINDOW,
            "X-BAPI-SIGN": signature,
            "X-BAPI-SIGN-TYPE": "2",
            "Content-Type": "application/json",
        }
        url = REST_BASE + path + ("?" + query if query else "")
        resp = requests.request(method, url, headers=headers, data=payload if method != "GET" else None, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        if data.get("retCode") != 0:
            raise BybitAPIError(data.get("retCode"), f"{method} {path} | {data.get('retMsg')} | {data.get('retExtInfo')}")
        return data["result"]

    def get_instrument(self, symbol: str) -> dict[str, Any]:
        response = requests.get(REST_BASE + "/v5/market/instruments-info", params={"category": "linear", "symbol": symbol}, timeout=15)
        response.raise_for_status()
        body = response.json()
        if body.get("retCode") != 0 or not body["result"]["list"]:
            raise RuntimeError(f"Unknown or unavailable linear symbol: {symbol}")
        return body["result"]["list"][0]

    def positions(self, symbol):
        return self.signed_request("GET", "/v5/position/list", {
            "category": "linear", "symbol": symbol})["list"]

    def open_orders(self, symbol):
        return self.signed_request("GET", "/v5/order/realtime", {
            "category": "linear", "symbol": symbol, "openOnly": 0})["list"]

    def available_usdt(self) -> Decimal:
        info = self.signed_request("GET", "/v5/account/info")
        if info.get("marginMode") != "ISOLATED_MARGIN":
            raise RuntimeError("V10.3 requires verified isolated margin mode")
        accounts = self.signed_request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED", "coin": "USDT"})["list"]
        if len(accounts) != 1:
            raise RuntimeError("Unexpected account response")
        coins = [c for c in accounts[0].get("coin", []) if c.get("coin") == "USDT"]
        if len(coins) != 1:
            raise RuntimeError("USDT balance unavailable")
        coin = coins[0]
        keys = ("walletBalance", "equity", "locked", "totalPositionIM", "totalOrderIM", "borrowAmount", "spotBorrow", "accruedInterest", "bonus", "unrealisedPnl")
        if any(coin.get(k) in (None, "") for k in keys):
            raise RuntimeError("Cannot verify isolated USDT fields")
        v = {k: dec(coin[k]) for k in keys}
        if any(v[k] != 0 for k in ("borrowAmount", "spotBorrow", "accruedInterest", "totalPositionIM", "totalOrderIM", "unrealisedPnl")):
            raise RuntimeError("Existing USDT exposure or debt; sizing blocked")
        if coin.get("marginCollateral") is not True or coin.get("collateralSwitch") is not True:
            raise RuntimeError("USDT collateral not enabled")
        available = min(v["walletBalance"], v["equity"]) - max(Decimal(0), v["locked"]) - max(Decimal(0), v["bonus"])
        if available <= 0:
            raise RuntimeError("No positive USDT sizing estimate")
        return available

    def place_entry(self, symbol: str, price: Decimal, side: str) -> None:
        # Persist a unique order intent before submitting; never retry blindly.
        try:
            with self.trade_lock:
                pending = self.state.setdefault("pending", {})
                if pending:
                    raise RuntimeError("Unresolved order exists; new orders blocked")
                if not self.state["running"] or side not in self.allowed_sides():
                    return
                if symbol != "BTCUSDT" or self.state["managed"]:
                    raise RuntimeError("BTCUSDT only; managed position exists")
                positions = self.positions(symbol)
                if any(dec(p.get("size") or 0) > 0 for p in positions) or self.open_orders(symbol):
                    raise RuntimeError("Existing position or order; entry blocked")
                if any(int(p.get("positionIdx", 0)) != 0 for p in positions):
                    raise RuntimeError("Only one-way mode supported")
                instrument = self.get_instrument(symbol)
                lot = instrument["lotSizeFilter"]
                step = dec(lot["qtyStep"])
                if price <= 0:
                    raise RuntimeError("Invalid price")
                try:
                    self.signed_request("POST", "/v5/position/set-leverage", {"category":"linear", "symbol":symbol,"buyLeverage":"10","sellLeverage":"10"})
                except RuntimeError as exc:
                    if "110043:" not in str(exc):
                        raise
                rows = self.positions(symbol)
                if not rows or any(dec(p.get("leverage") or 0) != 10 for p in rows):
                    raise RuntimeError("Cannot verify 10x leverage")
                available = self.available_usdt()
                print(f"USDT sizing estimate: {available}; margin budget: {available * ENTRY_RATIO}")
                fee = Decimal("0.0006")
                print("DEMO: Estimated taker fee 0.06% applied")
                response = requests.get(REST_BASE + "/v5/market/orderbook", params={"category":"linear", "symbol":symbol, "limit":1}, timeout=10)
                response.raise_for_status()
                payload = response.json()
                if payload.get("retCode") != 0:
                    raise RuntimeError("Orderbook unavailable")
                book = payload["result"]
                reference = max(price, dec(book["a"][0][0]), dec(book["b"][0][0]))
                qty = maximum_qty(available, reference, step, dec(lot["maxMktOrderQty"]), fee)
                if qty <= 0 or qty > dec(lot["maxMktOrderQty"]):
                    raise RuntimeError("Invalid market order quantity")
                if qty < dec(lot["minOrderQty"]) or qty * price < dec(lot.get("minNotionalValue") or 0):
                    raise RuntimeError("Below minimum order size/notional")
                with self.lock:
                    if not self.state["running"] or side not in self.allowed_sides() or time.monotonic()-self.feed_seen > 5:
                        return
                    if self.state.get("pending") or self.state["managed"] or not self.entry_guard:
                        return
                    link = "tg-" + uuid.uuid4().hex
                    pending[symbol] = link
                    self.state["pending_test"] = bool(self.test_mode)
                    self.state["pending_roi"] = [str(v) for v in self.roi_pair(self.test_mode)]
                    self.save()
                self.monitor_event(f"진입 주문 제출: {symbol} {side} {qty} | ID {link}")
                self.signed_request("POST", "/v5/order/create", {
                    "category": "linear", "symbol": symbol, "side": side,
                    "orderType": "Market", "qty": format(qty, "f"),
                    "timeInForce": "IOC", "positionIdx": 0, "orderLinkId": link,
                    "slippageToleranceType": "Percent", "slippageTolerance": "0.10"})
                self.reconcile(symbol, link)
        except Exception as exc:
            with self.lock:
                self.state["running"] = False
                self.save()
            print("ENTRY ERROR:", type(exc).__name__, str(exc))
            self.alert("entry", f"{symbol}: 진입/재진입 실패. 자동매매 정지.", exc)

    def reconcile(self, symbol, link):
        for _ in range(15):
            rows = self.signed_request("GET", "/v5/order/realtime", {
                "category": "linear", "symbol": symbol, "orderLinkId": link})["list"]
            if not rows:
                rows = self.signed_request("GET", "/v5/order/history", {
                    "category": "linear", "symbol": symbol, "orderLinkId": link})["list"]
            if rows and rows[0].get("orderStatus") in {"Filled", "Cancelled", "Rejected", "PartiallyFilledCanceled", "Deactivated"}:
                order = rows[0]
                filled = dec(order.get("cumExecQty") or 0)
                side = order.get("side")
                if side not in {"Buy", "Sell"}:
                    raise RuntimeError("Unknown order side")
                if filled > 0:
                    pos = next((p for p in self.positions(symbol) if p.get("side") == side and int(p.get("positionIdx", 0)) == 0 and dec(p.get("size") or 0) > 0), None)
                    if not pos or dec(pos["size"]) != filled:
                        raise RuntimeError("Position mismatch; manual check required")
                    entry, lev = dec(pos["avgPrice"]), dec(pos["leverage"])
                    tick = dec(self.get_instrument(symbol)["priceFilter"]["tickSize"])
                    with self.lock:
                        self.state["v91_entered"] = True
                        self.initial_history = False
                        self.state["managed"][symbol] = {"qty": str(filled), "entry": str(entry), "side": side, "opened_ms": int(order["createdTime"]), "test": bool(self.state.get("pending_test", False))}
                        self.save()
                    snapshot = self.state.get("pending_roi")
                    # Legacy unresolved orders retain their original protection settings.
                    sl, tp = map(dec, snapshot) if snapshot is not None else ((Decimal("0.5"),)*2 if self.state.get("pending_test") else (Decimal("10"),)*2)
                    direction = 1 if side == "Buy" else -1
                    rounding = ROUND_UP if side == "Buy" else ROUND_DOWN
                    stop = (entry * (1 - direction * sl / 100 / lev) / tick).to_integral_value(rounding=rounding) * tick
                    target = (entry * (1 + direction * tp / 100 / lev) / tick).to_integral_value(rounding=rounding) * tick if tp else Decimal(0)
                    try:
                        self.signed_request("POST", "/v5/position/trading-stop", {
                            "category": "linear", "symbol": symbol, "positionIdx": 0,
                            "tpslMode": "Full", "stopLoss": format(stop, "f"),
                            "takeProfit": format(target, "f"), "tpTriggerBy": "MarkPrice",
                            "slTriggerBy": "MarkPrice", "slOrderType": "Market", "tpOrderType": "Market"})
                        if not any(p.get("side") == side and dec(p.get("stopLoss") or 0) == stop and dec(p.get("takeProfit") or 0) == target and dec(p.get("size") or 0) == filled for p in self.positions(symbol)):
                            raise RuntimeError("Protection not verified")
                    except Exception:
                        with self.lock:
                            self.state["running"] = False
                            self.save()
                        self.say(f"{symbol}: 보호 주문 확인 실패. 긴급 청산 시도; 거래소 확인 필요.")
                        self.close_managed(symbol)
                        raise
                    self.monitor_event(f"체결 및 보호 주문 확인: {symbol} {side} {filled} @ {entry} | 거래소 주문 갱신시각(ms): {order.get('updatedTime', '미제공')}")
                    self.say(f"{symbol} fill: {filled} @ {entry}; SL {stop}; TP {target or 'off'}")
                else:
                    self.alert("no_fill", f"{symbol}: 주문 미체결 ({order.get('orderStatus')}). 새 조건 감시.")
                with self.lock:
                    self.state["pending"].pop(symbol, None)
                    self.state.pop("pending_test", None)
                    self.state.pop("pending_roi", None)
                    self.save()
                return
            time.sleep(1)
        raise RuntimeError("Fill not confirmed")

    @staticmethod
    def monitor_time():
        return datetime.now(timezone(timedelta(hours=9))).isoformat(timespec="seconds")

    def monitor_event(self, message):
        line = f"{self.monitor_time()} | {message}"
        self.monitor_last = line
        try:
            self.monitor_events.put_nowait(line)
        except queue.Full:
            self.monitor_dropped += 1

    def should_send_monitor(self, line):
        message = line.partition(" | ")[2]
        rules = {"과거 가격 조회 완료": ("history_notice_at", 900),
                 "새 실시간 가격 관찰 시작": ("live_notice_at", 7200)}
        if message not in rules:
            return True
        attr, interval = rules[message]
        now = time.monotonic()
        previous = getattr(self, attr, None)
        if previous is not None and now - previous < interval:
            return False
        setattr(self, attr, now)
        return True

    def monitor_worker(self):
        while True:
            line = self.monitor_events.get()
            try:
                with (ROOT / "monitor-history.log").open("a", encoding="utf-8") as f:
                    f.write(line + "\n")
            except OSError:
                print("Monitor log write failed")
            if self.should_send_monitor(line):
                self.say(line)

    def monitor_report(self):
        with self.lock:
            now = time.monotonic()
            window = 60 if self.test_mode else self.state['window_seconds']
            hold = 3 if self.test_mode else self.state['hold_seconds']
            move = dec(1 if self.test_mode else self.state['delta_usdt'])
            symbol = self.state.get('auto_symbol') or 'BTCUSDT'
            prices = [p for t,p in self.samples if now-t <= window]
            price = self.last_prices.get(symbol)
            lines = [f"V10.3 {symbol} 감시 (KST)", self.status(),
                     f"가격 관찰: {('최초 과거 1시간 조회 완료 (1분봉)' if self.history_ready else '최초 과거 1시간 조회 대기 / 진입 차단') if self.initial_history else ('실시간 수집 중 (초기화 이후만)' if self.history_ready else '첫 실시간 가격 대기')}", f"최근 수신 가격: {price}", f"관찰 표본: {len(prices)} / 최대 {window}초",
                     f"마지막 감시 틱 경과: {now-self.last_tick:.1f}초" if self.last_tick is not None else "감시 틱 없음"]
            if prices:
                low, high = min(prices), max(prices)
                lines += [f"최저가: {low} | 최고가: {high}", f"롱 기준: {low+move} | 숏 기준: {high-move}"]
            if self.candidate and self.state['running'] and self.last_tick is not None and now-self.last_tick <= 5:
                side, level, started = self.candidate
                elapsed = max(0, self.last_tick-started)
                lines += [f"후보: {side} | 고정 기준: {level}", f"후보 시작: {(datetime.now(timezone(timedelta(hours=9)))-timedelta(seconds=now-started)).isoformat(timespec='seconds')}", f"유지: {elapsed:.1f}/{hold}초 | 남은 시간: {max(0,hold-elapsed):.1f}초 (마지막 틱 기준)"]
            else:
                lines.append("활성 후보 없음 또는 감시 중단")
            if self.monitor_conflict:
                lines.append("최근 평가: 롱/숏 동시 충족 (최초 진입은 최근 신호 우선)")
            lines += [f"관리 포지션: {self.state['managed']}", f"최근 이벤트: {self.monitor_last}", f"알림 큐 누락: {self.monitor_dropped}"]
            return "\n".join(lines)

    def clear_auto(self, reason="감시 초기화"):
        if self.candidate:
            self.monitor_event(f"후보 종료: {self.candidate[0]} | {reason}")
        self.entry_guard = None
        self.history_generation = getattr(self, "history_generation", 0) + 1
        self.samples.clear()
        self.history_ready = False
        self.history_error = None
        self.candidate = None
        self.last_tick = None
        self.monitor_conflict = False
        self.signal_prev = (False, False)
        self.signal_times = [None, None]

    def fetch_history(self, symbol, window):
        # Use public linear market candles, matching the public ticker feed.
        self.sync_clock()
        end = self.server_timestamp() + 250
        anchor = time.monotonic()
        first = ((end - window * 1000) // 60000) * 60000
        last = (end // 60000) * 60000
        rows = {}
        cursor = last
        while cursor >= first:
            response = requests.get("https://api.bybit.com/v5/market/kline", params={
                "category": "linear", "symbol": symbol, "interval": "1",
                "start": first, "end": cursor + 59999, "limit": 1000}, timeout=5)
            response.raise_for_status()
            body = response.json()
            if body.get("retCode") != 0:
                raise RuntimeError("Kline query failed")
            batch = body['result']['list']
            if not batch:
                raise RuntimeError("Kline history empty")
            for row in batch:
                stamp = int(row[0])
                if first <= stamp <= last:
                    low, high = dec(row[3]), dec(row[2])
                    if not 0 < low <= high:
                        raise RuntimeError("Invalid candle range")
                    rows[stamp] = (low, high, dec(row[4]))
            cursor = min(int(row[0]) for row in batch) - 60000
        if set(rows) != set(range(first, last + 1, 60000)):
            raise RuntimeError("Incomplete Kline history")
        # Expire a historical candle when its end leaves the rolling window.
        samples = [(anchor + (min(stamp + 60000, end)-end)/1000, price)
                        for stamp, pair in sorted(rows.items()) for price in pair[:2]]
        # Replay candle closes in chronological order; never infer intrabar order.
        lo = hi = None
        prev = (False, False)
        times = [None, None]
        move = dec(self.state["delta_usdt"])
        for stamp, (low, high, close) in sorted(rows.items()):
            lo = low if lo is None else min(lo, low)
            hi = high if hi is None else max(hi, high)
            flags = (close-lo >= move, hi-close >= move)
            for i in range(2):
                if flags[i] and not prev[i]:
                    times[i] = anchor + (min(stamp+60000,end)-end)/1000
            prev = flags
        return samples, prev, times

    def allowed_sides(self):
        if getattr(self, "test_mode", False):
            return {"Buy", "Sell"} if DEMO else set()
        # Expire before UTC rollover; fail closed until the new completed candle is verified.
        if time.monotonic() >= self.daily_valid_until:
            return set()
        v = self.state["v94"]
        sides = {"Buy", "Sell"} if v["mode"] == "both" else {v["mode"]}
        return sides & ({v["forced"]} if v["forced"] else {"Buy", "Sell"})

    def refresh_daily(self):
        if time.monotonic() < self.daily_valid_until or time.monotonic() < self.daily_retry_at:
            return
        self.daily_retry_at = time.monotonic() + 30
        self.sync_clock()
        now = self.server_timestamp()+250
        day = now // 86400000 * 86400000
        response = requests.get("https://api.bybit.com/v5/market/kline", params={"category":"linear", "symbol":"BTCUSDT", "interval":"D", "start":day-86400000, "end":day-1, "limit":2}, timeout=5)
        response.raise_for_status()
        body = response.json()
        if body.get("retCode") != 0:
            raise BybitAPIError(body.get("retCode"), str(body.get("retMsg", ""))[:200])
        row = next((r for r in body["result"]["list"] if int(r[0]) == day-86400000), None)
        if row is None:
            raise RuntimeError("Previous completed UTC daily candle missing")
        op, close = dec(row[1]), dec(row[4])
        if op <= 0 or close <= 0:
            raise RuntimeError("Invalid daily candle")
        pct = (close-op)*100/op
        mode = "Buy" if pct >= 6 else "Sell" if pct <= -6 else "both"
        remaining = (day+86400000-(self.server_timestamp()+250))/1000
        if remaining <= 2:
            return
        with self.lock:
            v = self.state["v94"]
            if v["day"] != day or v["mode"] != mode:
                if mode == "both" and v["mode"] in ("Buy", "Sell"):
                    self.state["delta_usdt"] = "300"
                v.update(day=day, mode=mode, pct=str(pct))
                self.candidate = None
                self.entry_guard = None
                self.signal_prev = (False, False)
                self.signal_times = [None, None]
                self.history_generation += 1
                self.monitor_event(f"일봉 {pct:.4f}% | {mode}")
            self.save()
            self.daily_checked = time.monotonic()
            self.daily_valid_until = self.daily_checked + remaining - 2

    def apply_result(self, side, pnl):
        v = self.state["v94"]
        if v["forced"]:
            if side != v["forced"]:
                raise RuntimeError("Forced direction mismatch")
            if pnl > 0:
                self.state["delta_usdt"] = "300"
            elif pnl < 0:
                self.state["delta_usdt"] = "400"
            v.update(wins=[], forced=None)
        elif pnl > 0:
            v["wins"] = (v["wins"] + [side])[-2:] if v["wins"] and v["wins"][-1] == side else [side]
            if len(v["wins"]) == 2:
                v["forced"] = "Sell" if side == "Buy" else "Buy"
        else:
            v["wins"] = []

    def realized_for(self, symbol, record):
        start = int(record["opened_ms"])
        end = self.server_timestamp()+250
        if end-start >= 7*86400000:
            raise RuntimeError("Position older than seven days; manual reconciliation required")
        params = {"category":"linear", "symbol":symbol, "startTime":start, "endTime":end, "limit":100}
        opposite = "Sell" if record["side"] == "Buy" else "Buy"
        seen_cursors = set()
        matched = {}
        for _ in range(20):
            result = self.signed_request("GET", "/v5/position/closed-pnl", dict(params))
            for r in result["list"]:
                if not (start <= int(r["updatedTime"]) <= end and r.get("symbol", symbol) == symbol
                        and r.get("side") == opposite):
                    continue
                key = r["orderId"]
                if not key:
                    raise RuntimeError("Missing closed PnL order ID")
                if dec(r["avgEntryPrice"]) != dec(record["entry"]):
                    tick = dec(self.get_instrument(symbol)["priceFilter"]["tickSize"])
                    if abs(dec(r["avgEntryPrice"]) - dec(record["entry"])) > tick:
                        continue
                    orders = self.signed_request("GET", "/v5/order/history", {"category":"linear", "symbol":symbol, "orderId":key})["list"]
                    if len(orders) != 1:
                        continue
                    order = orders[0]
                    if not (order.get("orderId") == key and order.get("symbol") == symbol
                            and order.get("side") == opposite and order.get("reduceOnly") is True
                            and int(order.get("createdTime", 0)) >= start
                            and dec(order.get("cumExecQty") or 0) == dec(r.get("closedSize") or r["qty"])):
                        continue
                if key in matched and matched[key] != r:
                    raise RuntimeError("Conflicting closed PnL records")
                matched[key] = r
            cursor = result.get("nextPageCursor")
            if not cursor:
                break
            if cursor in seen_cursors:
                raise RuntimeError("Repeated closed PnL cursor")
            seen_cursors.add(cursor)
            params["cursor"] = cursor
        else:
            raise RuntimeError("Closed PnL pagination limit reached")
        rows = list(matched.values())
        if not rows or sum((dec(r.get("closedSize") or r["qty"]) for r in rows), Decimal(0)) != dec(record["qty"]):
            raise ClosedPnlPending(f"Closed PnL not yet confirmed or ambiguous: matched={len(rows)}, expected_qty={record['qty']}, matched_qty={sum((dec(r.get('closedSize') or r['qty']) for r in rows), Decimal(0))}")
        if len({r["orderId"] for r in rows}) != len(rows):
            raise RuntimeError("Duplicate closed PnL")
        return sum((dec(r["closedPnl"]) for r in rows), Decimal(0))

    def entry_worker(self, symbol, price, side):
        try:
            self.place_entry(symbol, price, side)
        finally:
            with self.lock:
                self.entry_busy = False
                self.entry_guard = None
                if getattr(self, "test_single", False):
                    self.state["running"] = False
                    self.test_single = False
                    self.save()
                self.clear_auto("진입 처리 종료")

    def auto_tick(self, symbol, price, now):
        if self.entry_busy:
            if self.entry_guard:
                direction, level, stamp = self.entry_guard
                if now-stamp > 5 or (price < level if direction == "Buy" else price > level):
                    self.entry_guard = None
                else:
                    self.entry_guard = (direction, level, now)
            return
        if self.state.get("pending") or self.state["managed"]:
            if self.candidate or self.samples or self.history_ready or self.entry_guard:
                self.clear_auto("기존 포지션/미확정 주문")
            return
        if getattr(self, "test_single", False) and self.test_mode:
            side = self.force_test_side
            self.clear_auto("단발 테스트")
            self.entry_guard = (side, Decimal(0) if side == "Buy" else Decimal("Infinity"), now)
            self.entry_busy = True
            threading.Thread(target=self.entry_worker, args=(symbol, price, side), daemon=True).start()
            return
        if self.last_tick is not None and now - self.last_tick > 5:
            self.clear_auto("가격 수신 간격 5초 초과")
        if self.initial_history and not self.history_ready:
            return
        if not self.history_ready:
            self.history_ready = True
            self.monitor_event("새 실시간 가격 관찰 시작")
        self.last_tick = now
        self.samples = [(t,p) for t,p in self.samples if now-t <= (60 if self.test_mode else self.state['window_seconds'])]
        self.samples.append((now, price))
        low = min(p for _, p in self.samples)
        high = max(p for _, p in self.samples)
        move = dec(1 if self.test_mode else self.state['delta_usdt'])
        allowed = self.allowed_sides()
        up, down = "Buy" in allowed and price-low >= move, "Sell" in allowed and high-price >= move
        conflict = up and down
        flags = (up, down)
        for i in range(2):
            if flags[i] and not self.signal_prev[i]:
                self.signal_times[i] = now
        self.signal_prev = flags
        side = "Buy" if up and not down else "Sell" if down and not up else None
        if conflict and self.initial_history:
            buy, sell = self.signal_times
            window = self.state['window_seconds']
            if buy is not None and sell is not None and now-min(buy,sell) <= window and buy != sell:
                side = "Buy" if buy > sell else "Sell"
        if conflict and not self.monitor_conflict:
            self.monitor_event(f"롱/숏 동시 충족: {side or '진입 보류'}")
        self.monitor_conflict = conflict
        level = low+move if side == "Buy" else high-move
        if self.candidate:
            old_side, old_level, started = self.candidate
            if side != old_side or (price < old_level if old_side == "Buy" else price > old_level):
                self.monitor_event(f"후보 취소: {old_side} | 최신 조건 또는 최초 기준 이탈")
                self.candidate = None
            elif now-started >= (3 if self.test_mode else self.state['hold_seconds']):
                self.clear_auto("진입 조건 충족")
                self.entry_guard = (side, old_level, now)
                self.entry_busy = True
                threading.Thread(target=self.entry_worker, args=(symbol, price, side), daemon=True).start()
                return
        if not self.candidate and side:
            self.candidate = (side, level, now)
            self.monitor_event(f"후보 생성: {side} | 기준 {level} | 가격 {price}")

    def close_pending_notice(self, symbol, record, exc):
        # Only missing/incomplete PnL receives a grace period; other errors alert immediately.
        now = time.monotonic()
        key = (symbol, str(record.get("opened_ms")), str(record.get("entry")), str(record.get("qty")))
        first, last = self.close_wait.get(key, (now, None))
        self.close_wait = {key: (first, last)}
        if now - first >= 30 and (last is None or now - last >= 7200):
            self.alert("close_pnl_pending", "청산 손익 확인 30초 이상 지연: 신규 진입 차단 및 재조회", exc)
            self.close_wait[key] = (first, now)

    def auto_monitor(self):
        while True:
            time.sleep(5)
            self.worker_beat = time.monotonic()
            try:
                self.refresh_daily()
            except Exception as exc:
                with self.lock:
                    valid = time.monotonic() < self.daily_valid_until
                    if not valid:
                        self.daily_valid_until = 0
                        self.candidate = None
                        self.entry_guard = None
                self.alert("daily", "일봉 확인 실패: 기존 당일 데이터 유지" if valid else "일봉 확인 실패: 신규 진입 차단 (30초 후 재시도)", exc)
            with self.lock:
                symbol = self.state.get("auto_symbol")
                if self.state["running"] and symbol and not self.state.get("pending") and not self.state["managed"] and not self.entry_busy:
                    if time.monotonic() - self.feed_seen > 30 and not self.feed_warned:
                        self.feed_warned = True
                        self.clear_auto("30초 이상 가격 수신 없음")
                        self.alert("feed", f"{symbol}: 30초 이상 가격 수신 없음. 재연결 대기.")
                seed = (symbol, self.history_generation, int(self.state['window_seconds'])) if (
                    self.state['running'] and symbol and not self.state.get('pending')
                    and not self.state['managed'] and not self.entry_busy and self.initial_history and not self.history_ready) else None
            if seed:
                try:
                    samples, prev, times = self.fetch_history(seed[0], seed[2])
                    with self.lock:
                        if (self.history_generation == seed[1] and self.state['running']
                                and self.initial_history and not self.state.get('pending') and not self.state['managed']
                                and self.state.get('auto_symbol') == seed[0]):
                            self.samples = samples
                            self.signal_prev = prev
                            self.signal_times = times
                            self.history_ready = True
                            self.history_error = None
                            self.monitor_event("과거 가격 조회 완료")
                except Exception as exc:
                    with self.lock:
                        if self.history_generation == seed[1]:
                            self.history_error = str(exc)
                    self.alert("history", "과거 가격 조회 실패: 신규 진입 차단", exc)
            with self.lock:
                symbol = self.state.get('auto_symbol')
                record = self.state['managed'].get(symbol)
                if not symbol or not record or self.state.get('pending') or self.entry_busy:
                    continue
                snapshot = dict(record)
            if not self.trade_lock.acquire(blocking=False):
                continue
            try:
                rows = self.positions(symbol)
                closed = bool(rows) and not any(dec(p.get('size') or 0)>0 for p in rows) and not self.open_orders(symbol)
                if closed:
                    pnl = self.realized_for(symbol, snapshot)
                    with self.lock:
                        if self.state.get('pending') or self.state['managed'].get(symbol) is not record or record != snapshot:
                            continue
                        if not snapshot.get("test"):
                            self.apply_result(snapshot["side"], pnl)
                        self.state['managed'].pop(symbol, None)
                        self.close_wait.clear()
                        self.monitor_event(f"실현 손익 {pnl} | 기준 {self.state['delta_usdt']} | 반대 방향 {self.state['v94']['forced']}")
                        self.initial_history = False
                        self.clear_auto()
                        self.save()
                        self.feed_seen = time.monotonic()
                        self.say(f"{symbol}: 청산 확인, " + ("새 가격 감시 시작" if self.state['running'] else "자동매매 정지 상태"))
                else:
                    self.close_wait.clear()
            except Exception as exc:
                with self.lock:
                    if self.state['managed'].get(symbol) is record:
                        self.clear_auto("청산 확인 실패")
                if isinstance(exc, ClosedPnlPending):
                    self.close_pending_notice(symbol, snapshot, exc)
                else:
                    self.alert("close_check", "청산 확인 실패: 관리 포지션 유지, 신규 진입 차단 및 재조회", exc)
            finally:
                self.trade_lock.release()

    def on_message(self, _ws: websocket.WebSocketApp, raw: str) -> None:
        try:
            msg = json.loads(raw)
            topic = msg.get("topic", "")
            if not topic.startswith("tickers."):
                return
            symbol = topic.split(".", 1)[1]
            data = msg.get("data", {})
            price_value = data.get("lastPrice")
            if not price_value:
                return
            price = dec(price_value)
            self.last_prices[symbol] = price
            now = time.monotonic()
            with self.lock:
                if not self.state["running"]:
                    return
                if self.state.get("auto_symbol"):
                    if symbol == self.state["auto_symbol"]:
                        self.feed_seen = now
                        if self.feed_warned:
                            self.feed_warned = False
                            self.say(f"{symbol}: 가격 수신 복구, 감시 재개")
                        self.auto_tick(symbol, price, now)
                    return
        except Exception as exc:
            with self.lock:
                if self.state["running"]:
                    self.state["running"] = False
                    self.clear_auto()
                    try:
                        self.save()
                    finally:
                        self.alert("price_error", "가격 감시 처리 실패: 자동매매 정지", exc)

    def on_open(self, ws: websocket.WebSocketApp) -> None:
        with self.lock:
            symbols = [self.state["auto_symbol"]] if self.state.get("auto_symbol") else []
        if symbols:
            ws.send(json.dumps({"op": "subscribe", "args": [f"tickers.{s}" for s in symbols]}))
        ws.send(json.dumps({"op": "ping"}))

    def on_close(self, *_args: Any) -> None:
        # Time spent offline must not count toward the continuous hold requirement.
        with self.lock:
            self.clear_auto("WebSocket 연결 종료")
            if self.state["running"]:
                self.alert("ws", "가격 연결 끊김: 자동 재연결 시도")
        print("WebSocket disconnected; reconnecting")

    def ws_loop(self) -> None:
        while True:
            try:
                self.ws = websocket.WebSocketApp(PUBLIC_WS, on_open=self.on_open, on_message=self.on_message,
                    on_error=lambda _ws, err: print(f"WebSocket error: {err}"),
                    on_close=self.on_close)
                self.ws.run_forever(ping_interval=20, ping_timeout=10, sslopt={"ca_certs": os.environ.get("SSL_CERT_FILE") or requests.certs.where()})
            except Exception as exc:
                if self.state["running"]:
                    self.alert("ws", "가격 연결 오류: 자동 재연결 시도", exc)
            time.sleep(3)

    def status(self) -> str:
        with self.lock:
            lines = [f"Pending: {self.state.get('pending', {})}", f"상태: {'실행 중' if self.state['running'] else '정지'} | {'데모' if DEMO else '실거래'}",
                     f"증거금: 잔액 100% | 10배", ("테스트 모드" if self.test_mode else "정상 모드"), self.roi_summary()]
            if getattr(self, "close_wait", {}):
                first, _ = next(iter(self.close_wait.values()))
                lines.append(f"청산 손익 확인 대기: {time.monotonic()-first:.0f}초 | 신규 진입 차단")
            v = self.state["v94"]
            lines.append(f"진입 작업: {self.entry_busy} | 감시 작업 경과: {time.monotonic()-self.worker_beat:.1f}초")
            lines.append(f"일봉 검증: {'유효' if time.monotonic() < self.daily_valid_until else '미확인 / 신규 진입 차단'}")
            lines += [f"전일 일봉: {v.get('pct', '미확인')}% | {v['mode']}", f"허용 방향: {sorted(self.allowed_sides())}", f"변동폭: {self.state['delta_usdt']} USDT | 연속 수익: {v['wins']} | 반대 방향: {v['forced']}"]
            return "\n".join(lines)

    def close_managed(self, symbol):
        # Never close an unrelated or changed position automatically.
        record = self.state["managed"].get(symbol)
        rows = [p for p in self.positions(symbol) if dec(p.get("size") or 0) > 0]
        if not rows:
            return f"{symbol}: 포지션 없음; 실현 손익 확인 대기"
        if not record or len(rows) != 1:
            raise RuntimeError("관리 대상 확인 불가; 거래소에서 직접 확인")
        p = rows[0]
        if p.get("side") != record.get("side", "Buy") or int(p.get("positionIdx", 0)) != 0 or dec(p["size"]) != dec(record["qty"]) or dec(p["avgPrice"]) != dec(record["entry"]):
            raise RuntimeError("포지션 불일치; 수동 확인 필요")
        if record.get("close_link"):
            raise RuntimeError("이전 청산 요청 존재; 거래소 확인 필요")
        link = "cl-" + uuid.uuid4().hex
        with self.lock:
            record["close_link"] = link
            self.save()
        self.signed_request("POST", "/v5/order/create", {"category":"linear", "symbol":symbol, "side":("Sell" if p["side"] == "Buy" else "Buy"), "orderType":"Market", "qty":p["size"], "positionIdx":0, "reduceOnly":True, "orderLinkId":link})
        for _ in range(15):
            if not any(dec(p.get("size") or 0) > 0 for p in self.positions(symbol)):
                return f"{symbol}: 포지션 0 확인; 실현 손익 확인 대기"
            time.sleep(1)
        raise RuntimeError("청산 미확인; 재주문 금지, 거래소 확인 필요")

    def pnl_report(self, history=False):
        # Exchange closed-PnL records, not wallet balance changes or unrealised PnL.
        with self.lock:
            start = self.state.get("pnl_start_ms")
        if not start:
            return "아직 손익 기록 시작 전입니다. /run 을 실행하세요."
        end = int(time.time() * 1000)
        records = {}
        left = int(start)
        while left <= end:
            right = min(end, left + 7 * 86400000 - 1)
            cursor = ""
            seen = set()
            while True:
                params = {"category":"linear", "symbol":"BTCUSDT", "startTime":left,
                          "endTime":right, "limit":100}
                if cursor:
                    params["cursor"] = cursor
                result = self.signed_request("GET", "/v5/position/closed-pnl", params)
                for row in result["list"]:
                    stamp = int(row["updatedTime"])
                    if int(start) <= stamp <= end:
                        records[row["orderId"]] = {"time":stamp, "pnl":str(dec(row["closedPnl"])),
                                                    "side":row.get("side", ""), "qty":row.get("qty", "")}
                cursor = result.get("nextPageCursor") or ""
                if not cursor:
                    break
                if cursor in seen:
                    raise RuntimeError("Repeated closed-PnL cursor")
                seen.add(cursor)
            left = right + 1
        # Save only after a complete successful fetch; never report partial totals.
        with self.lock:
            if self.state.get("pnl_start_ms") != start:
                raise RuntimeError("PnL session changed")
            self.state["pnl_records"] = records
            self.save()
        rows = sorted(records.values(), key=lambda r:r["time"], reverse=True)
        vals = [dec(r["pnl"]) for r in rows]
        profit = sum((v for v in vals if v > 0), Decimal(0))
        loss = sum((-v for v in vals if v < 0), Decimal(0))
        def stamp(ms):
            return datetime.fromtimestamp(ms/1000, timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")
        header = f"BTCUSDT 실현 손익 (USDT)\n시작: {stamp(start)} KST\n조회: {stamp(end)} KST"
        if history:
            lines = [f"{stamp(r['time'])} | {dec(r['pnl']):+.6f} USDT | 수량 {r['qty']}" for r in rows[:20]]
            return header + f"\n최근 {min(20,len(rows))} / 전체 {len(rows)} 청산 기록\n" + ("\n".join(lines) or "청산 기록 없음")
        return (header + f"\n누적 수익: +{profit:.6f}\n누적 손실: -{loss:.6f}"
                f"\n순손익: {profit-loss:+.6f}\n수익 기록: {sum(v>0 for v in vals)}"
                f" | 손실 기록: {sum(v<0 for v in vals)} | 본전: {sum(v==0 for v in vals)}"
                "\n미실현 손익 제외 / 계좌 BTCUSDT 청산 기록 기준")

    def extra_command(self, cmd, parts):
        if cmd in ("/pnl", "/pnlhistory"):
            if not self.pnl_lock.acquire(blocking=False):
                return "손익 조회 진행 중"
            def worker():
                try:
                    self.say(self.pnl_report(cmd == "/pnlhistory"))
                except Exception as exc:
                    self.alert("pnl", "손익 조회 실패. 기존 기록 유지.", exc)
                finally:
                    self.pnl_lock.release()
            threading.Thread(target=worker, daemon=True).start()
            return "손익 조회 시작: 완료 후 결과 전송"
        roi_commands = {"/sl":"sl_pct", "/tp":"tp_pct", "/testsl":"test_sl_pct", "/testtp":"test_tp_pct"}
        if cmd == "/settings":
            with self.lock:
                return self.roi_summary()
        if cmd in roi_commands:
            key = roi_commands[cmd]
            with self.lock:
                if len(parts) == 1:
                    return f"{cmd}: {self.state.get(key, ROI_DEFAULTS[key])}% ROI"
                if len(parts) != 2:
                    return f"사용법: {cmd} 숫자"
                try:
                    value = validate_roi(key, parts[1])
                except (ValueError, ArithmeticError):
                    return "허용 범위: 손절 0.1~90%, 익절 0.1~900% ROI"
                self.state[key] = value
                self.save()
                return f"{cmd}: {value}% ROI 저장. 다음 신규 주문부터 적용 (기존 주문/포지션 유지)."
        settings = {"/window": ("window_seconds", "초"), "/delta": ("delta_usdt", "USDT"), "/hold": ("hold_seconds", "초")}
        if cmd in settings:
            key, unit = settings[cmd]
            if len(parts) == 1:
                return f"{cmd}: {self.state[key]} {unit} (정상 전략 기준)"
            return "V10.3 전략 설정 고정: 변경 불가"
        if cmd in ("/leverage", "/limit"):
            return "V10.3 고정: 증거금 100%, 레버리지 10배"
        if cmd == "/available":
            available = self.available_usdt()
            return f"USDT sizing estimate: {available}\nMargin budget (100%): {available * ENTRY_RATIO}"
        if cmd == "/balance":
            rows = self.signed_request("GET", "/v5/account/wallet-balance", {"accountType":"UNIFIED", "coin":"USDT"})["list"]
            return "\n".join(f"계좌 총 자산(USD): {r.get('totalEquity')}\nUSDT 지갑: " + str(next((c.get('walletBalance') for c in r.get('coin',[]) if c.get('coin')=='USDT'), 'N/A')) for r in rows) or "잔액 없음"
        if cmd == "/position":
            rows = self.signed_request("GET", "/v5/position/list", {"category":"linear", "settleCoin":"USDT", "limit":50})["list"]
            return ("\n".join(f"{p['symbol']} {p['side']} {p['size']} | 진입 {p['avgPrice']} | {p['leverage']}x | PNL {p.get('unrealisedPnl')} | SL {p.get('stopLoss')} TP {p.get('takeProfit')}" for p in rows if dec(p.get('size') or 0)>0) or "열린 포지션 없음")[:3900]
        if cmd == "/history":
            rows = self.signed_request("GET", "/v5/order/history", {"category":"linear", "limit":10})["list"]
            return ("\n".join(f"{p.get('symbol')} {p.get('side')} {p.get('cumExecQty')} @ {p.get('avgPrice')} {p.get('orderStatus')} {p.get('stopOrderType')}" for p in rows) or "주문 내역 없음")[:3900]
        if cmd in ("/close", "/emergency"):
            with self.lock:
                self.state["running"] = False
                self.save()
            if cmd == "/close" and len(parts) != 2:
                return "정지 완료. /close BTCUSDT 형식 사용"
            symbols = [parts[1].upper()] if cmd == "/close" else list(self.state["managed"])
            results = []
            for symbol in symbols:
                try:
                    with self.trade_lock:
                        results.append(self.close_managed(symbol))
                except Exception:
                    results.append(f"{symbol}: 청산 미확인; 거래소 직접 확인")
            return "신규 진입 정지\n" + ("\n".join(results) or "기록된 관리 대상 없음")
        return None

    def start_test(self, cmd):
        if not DEMO:
            return "데모 전용"
        with self.trade_lock:
            with self.lock:
                if self.state["running"] or self.entry_busy or self.state.get("pending") or self.state["managed"]:
                    return "먼저 /pause 및 포지션/미확정 주문 정리"
            if any(dec(p.get("size") or 0)>0 for p in self.positions("BTCUSDT")) or self.open_orders("BTCUSDT"):
                return "거래소 기존 포지션/주문 존재"
            with self.lock:
                if self.state["running"] or self.entry_busy or self.state.get("pending") or self.state["managed"]:
                    return "상태 변경: 테스트 차단"
                self.clear_auto()
                self.initial_history = False
                self.test_mode = True
                self.test_single = cmd != "/testauto"
                self.state["running"] = True
                self.feed_seen = time.monotonic()
                self.feed_warned = False
                if not self.state.get("pnl_start_ms"):
                    self.state["pnl_start_ms"] = int(time.time()*1000)
                    self.state["pnl_records"] = {}
                self.save()
                if not self.test_single:
                    return "데모 자동 테스트 시작: 60초 관찰 / 1 USDT / 3초 유지\n" + self.roi_summary()
                self.force_test_side = "Buy" if cmd == "/testlong" else "Sell"
                return "단발 테스트 예약: 다음 실시간 가격 수신 시 주문 시도."

    def handle(self, text: str) -> str:
        parts = text.strip().split()
        if not parts:
            return self.help_text()
        cmd = parts[0].split("@", 1)[0].lower()
        if cmd in ("/testlong", "/testshort", "/testauto"):
            return self.start_test(cmd)
        if cmd == "/testoff":
            with self.lock:
                self.state["running"] = False
                self.clear_auto("테스트 종료")
                self.test_mode = False
                self.test_single = False
                self.save()
            return "테스트 종료: 신규 진입 정지. 기존 주문/포지션은 유지. 청산 확인 후 /run 가능."
        if cmd in ("/monitor", "/status"):
            if not self.lock.acquire(timeout=1):
                return "거래 처리 중: 상태 잠금 대기. 잠시 후 재조회하세요."
            try:
                return self.monitor_report() if cmd == "/monitor" else self.status()
            finally:
                self.lock.release()
        if cmd == "/status":
            with self.lock:
                return self.status() + f"\n모드: {'완화 테스트' if self.test_mode else '정상 전략'} | 자동 반복: {self.state.get('auto_symbol') or 'OFF'} | 관찰: {60 if self.test_mode else self.state['window_seconds']}초 | 변동폭: {1 if self.test_mode else self.state['delta_usdt']} USDT | 조건 유지: {3 if self.test_mode else self.state['hold_seconds']}초 | 후보: {self.candidate} | 관리: {self.state['managed']}"
        extra = self.extra_command(cmd, parts)
        if extra is not None:
            return extra
        if cmd in ("/start", "/help"):
            return self.help_text()
        if cmd == "/recover":
            with self.trade_lock:
                with self.lock:
                    self.state["running"] = False
                    self.save()
                    pending = list(self.state.get("pending", {}).items())
                for symbol, link in pending:
                    if self.state["managed"].get(symbol, {}).get("close_link"):
                        raise RuntimeError("Uncertain close; manual exchange check required")
                    self.reconcile(symbol, link)
            return "Recovery check finished; see /status."
        if cmd == "/status":
            return self.status()
        if cmd == "/run":
            with self.lock:
                if self.entry_busy or self.state.get("pending") or any(r.get("close_link") for r in self.state["managed"].values()):
                    return "Unresolved order; /run blocked. Check exchange."
                if self.state["running"]:
                    return "이미 정상 자동매매 실행 중입니다."
                self.state["auto_symbol"] = "BTCUSDT"
                if any(r.get("test") for r in self.state["managed"].values()):
                    return "테스트 포지션 청산 확인 후 /run 가능"
                self.test_mode = False
                self.test_single = False
                if not self.state.get("pnl_start_ms"):
                    self.state["pnl_start_ms"] = int(time.time() * 1000)
                    self.state["pnl_records"] = {}
                self.clear_auto()
                self.initial_history = not bool(self.state["managed"])
                self.state["running"] = True
                self.feed_seen = time.monotonic()
                self.feed_warned = False
                self.save()
            return "기존 관리 포지션 청산 후 새 가격을 감시합니다. /monitor 확인" if self.state["managed"] else "이번 /run 첫 진입은 과거 1시간 조회 후 감시합니다. 청산 후에는 새 가격만 사용합니다. 300/400달러 변동 후 60초 유지 시 진입. /monitor 확인"
        if cmd == "/pause":
            with self.lock:
                self.state["running"] = False
                self.clear_auto("사용자 정지")
                self.save()
            return "신규 주문 감시를 일시 정지했습니다. 이미 제출된 거래소 주문이나 포지션은 자동 취소/청산되지 않습니다."
        return self.help_text()

    @staticmethod
    def help_text() -> str:
        return ("Bybit V10.3 롱/숏 데모 봇\n"
            "/testlong 롱 단발 테스트\n/testshort 숏 단발 테스트\n/testauto 자동 반복 테스트\n/testoff 테스트 종료\n"
            "/limit     증거금 100% 고정\n"
            "/run       BTCUSDT 정상 자동 반복 시작\n/pause     신규 주문 감시 정지\n"
            "/monitor   감시 가격/후보/유지 시간\n/status    현재 설정 확인\n/recover 미확정 진입 확인\n/leverage (10배 고정)\n/sl 10 손절 ROI %\n/tp 10 익절 ROI %\n/testsl 1 테스트 손절 ROI %\n/testtp 1 테스트 익절 ROI %\n/settings 두 모드 설정\n/window 3600 관찰 초\n/delta 300 변동폭 USDT\n/hold 60 유지 초\n/balance\n/available\n/position\n/history\n/pnl 누적 실현 손익\n/pnlhistory 최근 청산 손익\n/close BTCUSDT\n/emergency 관리 대상 청산")

    def telegram_loop(self) -> None:
        self.say("V10.3 봇이 시작됐습니다. " + ("Bybit 데모 거래" if DEMO else "실거래") + " 모드입니다. /help 를 확인하세요.")
        while True:
            try:
                updates = self.telegram("getUpdates", {"offset": self.last_update_id + 1, "timeout": 20, "allowed_updates": ["message"]})
                for update in updates:
                    self.last_update_id = max(self.last_update_id, update["update_id"])
                    msg = update.get("message", {})
                    sender = msg.get("from", {}).get("id")
                    if sender != self.allowed_user or msg.get("chat", {}).get("type") != "private":
                        continue
                    text = msg.get("text", "")
                    cmd = text.split()[0].split("@")[0].lower() if text.split() else ""
                    if cmd in {"/balance", "/position", "/available", "/history", "/recover", "/close", "/emergency"}:
                        if cmd in {"/close", "/emergency", "/recover"}:
                            with self.lock:
                                self.state["running"] = False
                                self.save()
                        if not self.command_lock.acquire(blocking=False):
                            self.say("다른 API 명령 처리 중. 신규 진입 정지는 적용됨(청산 명령인 경우). 필요하면 거래소 직접 확인.")
                            continue
                        threading.Thread(target=self.command_worker, args=(text,), daemon=True).start()
                    else:
                        self.reply(text)

            except Exception as exc:
             print("Telegram polling error:", type(exc).__name__)
             print(str(exc).replace(os.getenv("TELEGRAM_BOT_TOKEN") or "___", "[HIDDEN]"))
             time.sleep(3)

    def reply(self, text):
        try:
            self.say(self.handle(text))
        except Exception as exc:
            self.say(f"명령 처리 실패: {type(exc).__name__}")

    def command_worker(self, text):
        try:
            self.reply(text)
        finally:
            self.command_lock.release()

    def watchdog(self):
        while True:
            time.sleep(10)
            if time.monotonic()-self.worker_beat > 180:
                with self.lock:
                    self.state["running"] = False
                    self.save()
                self.alert("watchdog", "청산 감시 지연: 신규 진입 정지. /status 및 거래소 확인")

    def start(self) -> None:
        threading.Thread(target=self.watchdog, daemon=True).start()
        threading.Thread(target=self.send_worker, daemon=True).start()
        threading.Thread(target=self.monitor_worker, daemon=True).start()
        threading.Thread(target=self.auto_monitor, daemon=True).start()
        threading.Thread(target=self.ws_loop, daemon=True, name="bybit-ws").start()
        threading.Thread(target=self.heartbeat_loop, daemon=True, name="ws-heartbeat").start()
        self.telegram_loop()

    def heartbeat_loop(self) -> None:
        while True:
            time.sleep(20)
            if self.ws and self.ws.sock and self.ws.sock.connected:
                try:
                    self.ws.send(json.dumps({"op": "ping"}))
                except Exception:
                    pass


if __name__ == "__main__":
    # OS-held lock releases automatically when the process exits.
    with open(ROOT / "bot-instance.lock", "a+b") as guard:
        guard.seek(0)
        guard.write(b"0")
        guard.flush()
        guard.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        Bot().start()
