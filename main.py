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
ENTRY_RATIO = Decimal("0.50")


def dec(value: Any) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Finite number required")
    return result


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
        self.clock_anchor = None
        self.clock_synced = None
        self.state = self.load_state()
        # Always require an explicit /run after a process restart.
        self.state["running"] = False
        for key, default in {"sl_pct":"10", "tp_pct":"10", "window_seconds":3600, "delta_usdt":"300", "hold_seconds":180}.items():
            self.state.setdefault(key, default)
        self.state["auto_symbol"] = "BTCUSDT"
        self.state.pop("watches", None)
        self.state.pop("limit_usdt", None)
        self.test_mode = False
        self.monitor_events = queue.Queue(maxsize=1000)
        self.monitor_dropped = 0
        self.monitor_last = "없음"
        self.monitor_conflict = False
        self.samples = []
        self.history_ready = False
        self.history_error = None
        self.candidate = None
        self.last_tick = None
        self.feed_seen = time.monotonic()
        self.feed_warned = False
        self.alert_times = {}
        self.state.setdefault("managed", {})
        self.save()
        self.last_prices: dict[str, Decimal] = {}
        self.last_update_id = 0
        self.ws: websocket.WebSocketApp | None = None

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
            self.telegram("sendMessage", {"chat_id": self.allowed_user, "text": text})
        except Exception as exc:
            print("Telegram send error")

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
        self.say(f"⚠️ V8.6 {message}" + (f"\n원인: {detail[:500]}" if detail else "") + "\n/status 및 거래소 확인")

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
            raise BybitAPIError(data.get("retCode"), data.get("retMsg"))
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
            raise RuntimeError("V8.6 requires verified isolated margin mode")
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
            with self.lock:
                pending = self.state.setdefault("pending", {})
                if pending:
                    raise RuntimeError("Unresolved order exists; new orders blocked")
                if not self.state["running"]:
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
                qty = (available * ENTRY_RATIO * 10 / price / step).to_integral_value(rounding=ROUND_DOWN) * step
                if qty <= 0 or qty > dec(lot["maxMktOrderQty"]):
                    raise RuntimeError("Invalid market order quantity")
                if qty < dec(lot["minOrderQty"]) or qty * price < dec(lot.get("minNotionalValue") or 0):
                    raise RuntimeError("Below minimum order size/notional")
                link = "tg-" + uuid.uuid4().hex
                pending[symbol] = link
                self.save()
                self.monitor_event(f"진입 주문 제출: {symbol} {side} {qty} | ID {link}")
                self.signed_request("POST", "/v5/order/create", {
                    "category": "linear", "symbol": symbol, "side": side,
                    "orderType": "Market", "qty": format(qty, "f"),
                    "timeInForce": "IOC", "positionIdx": 0, "orderLinkId": link})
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
                    self.state["managed"][symbol] = {"qty": str(filled), "entry": str(entry), "side": side}
                    self.save()
                    sl = dec(self.state["sl_pct"])
                    tp = dec(self.state["tp_pct"])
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

    def monitor_worker(self):
        while True:
            line = self.monitor_events.get()
            try:
                with (ROOT / "monitor-history.log").open("a", encoding="utf-8") as f:
                    f.write(line + "\n")
            except OSError:
                print("Monitor log write failed")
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
            lines = [f"V8.6 {symbol} 감시 (KST)", self.status(),
                     f"과거 가격: {'조회 완료 (1분봉, 경계 최대 약 1분 오차)' if self.history_ready else '조회 대기 / 신규 진입 차단'}", f"최근 수신 가격: {price}", f"관찰 표본: {len(prices)} / 최대 {window}초",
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
                lines.append("최근 평가: 롱/숏 동시 충족")
            lines += [f"관리 포지션: {self.state['managed']}", f"최근 이벤트: {self.monitor_last}", f"알림 큐 누락: {self.monitor_dropped}"]
            return "\n".join(lines)

    def clear_auto(self, reason="감시 초기화"):
        if self.candidate:
            self.monitor_event(f"후보 종료: {self.candidate[0]} | {reason}")
        self.samples.clear()
        self.history_ready = False
        self.history_error = None
        self.candidate = None
        self.last_tick = None
        self.monitor_conflict = False

    def seed_history(self, symbol):
        # Use public linear market candles, matching the public ticker feed.
        self.sync_clock()
        end = self.server_timestamp() + 250
        window = int(self.state['window_seconds'])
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
                    rows[stamp] = (low, high)
            cursor = min(int(row[0]) for row in batch) - 60000
        if set(rows) != set(range(first, last + 1, 60000)):
            raise RuntimeError("Incomplete Kline history")
        anchor = time.monotonic()
        # Expire a historical candle when its end leaves the rolling window.
        self.samples = [(anchor + (min(stamp + 60000, end)-end)/1000, price)
                        for stamp, pair in sorted(rows.items()) for price in pair]
        self.history_ready = True
        self.history_error = None
        self.monitor_event(f"과거 가격 조회 완료: {len(rows)}개 1분봉")

    def auto_tick(self, symbol, price, now):
        if self.state.get("pending") or self.state["managed"]:
            self.clear_auto("기존 포지션/미확정 주문")
            return
        if self.last_tick is not None and now - self.last_tick > 5:
            self.clear_auto("가격 수신 간격 5초 초과")
        if not self.history_ready:
            return
        self.last_tick = now
        self.samples = [(t,p) for t,p in self.samples if now-t <= (60 if self.test_mode else self.state['window_seconds'])]
        if self.candidate:
            side, level, started = self.candidate
            if (price < level if side == "Buy" else price > level):
                self.monitor_event(f"후보 취소: {side} | 기준 이탈 | 가격 {price} | 기준 {level} | 유지 {now-started:.1f}초")
                self.candidate = None
            elif now-started >= (3 if self.test_mode else self.state['hold_seconds']):
                self.monitor_event(f"진입 조건 충족: {side} | 가격 {price} | 유지 {now-started:.1f}초")
                self.candidate = None
                self.clear_auto()
                self.place_entry(symbol, price, side)
                return
        if not self.candidate and self.samples:
            low = min(p for _,p in self.samples)
            high = max(p for _,p in self.samples)
            move = Decimal(1 if self.test_mode else self.state['delta_usdt'])
            up, down = price-low >= move, high-price >= move
            conflict = up and down
            if conflict and not self.monitor_conflict:
                self.monitor_event(f"진입 대기: 롱/숏 동시 충족 | 가격 {price} | low {low} | high {high}")
            self.monitor_conflict = conflict
            if up and not down:
                self.candidate = ("Buy", low+move, now)
            elif down and not up:
                self.candidate = ("Sell", high-move, now)
            if self.candidate:
                self.monitor_event(f"후보 생성: {self.candidate[0]} | 기준 {self.candidate[1]} | 가격 {price} | low {low} | high {high}")
        self.samples.append((now,price))

    def auto_monitor(self):
        while True:
            time.sleep(5)
            with self.lock:
                symbol = self.state.get("auto_symbol")
                if self.state["running"] and symbol and not self.state.get("pending") and not self.state["managed"]:
                    if time.monotonic() - self.feed_seen > 30 and not self.feed_warned:
                        self.feed_warned = True
                        self.clear_auto("30초 이상 가격 수신 없음")
                        self.alert("feed", f"{symbol}: 30초 이상 가격 수신 없음. 재연결 대기.")
                if (self.state["running"] and symbol and not self.state.get("pending")
                        and not self.state["managed"] and not self.history_ready):
                    try:
                        self.seed_history(symbol)
                    except Exception as exc:
                        self.history_error = str(exc)
                        self.alert("history", "과거 가격 조회 실패: 신규 진입 차단, 재시도 대기", exc)
                if not symbol or self.state.get("pending"):
                    continue
                record = self.state["managed"].get(symbol)
                if not record:
                    continue
                try:
                    rows = self.positions(symbol)
                    if not any(dec(p.get("size") or 0)>0 for p in rows) and not self.open_orders(symbol):
                        self.state["managed"].pop(symbol, None)
                        self.clear_auto()
                        self.save()
                        self.feed_seen = time.monotonic()
                        self.say(f"{symbol}: 청산 확인, " + ("새 가격 감시 시작" if self.state["running"] else "자동매매 정지 상태"))
                        if self.state.get("pnl_start_ms"):
                            try:
                                self.pnl_report()
                            except Exception as exc:
                                self.alert("pnl", "청산 손익 기록 갱신 실패. /pnl 재조회 가능.", exc)
                except Exception as exc:
                    self.state["running"] = False
                    self.save()
                    self.alert("close_check", "청산 확인 실패: 자동매매 정지", exc)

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
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                if self.state["running"]:
                    self.alert("ws", "가격 연결 오류: 자동 재연결 시도", exc)
            time.sleep(3)

    def status(self) -> str:
        with self.lock:
            lines = [f"Pending: {self.state.get('pending', {})}", f"상태: {'실행 중' if self.state['running'] else '정지'} | {'데모' if DEMO else '실거래'}",
                     f"증거금: 잔액 50% | 10배", f"SL {self.state['sl_pct']}% | TP {self.state['tp_pct']}%"]
            return "\n".join(lines)

    def close_managed(self, symbol):
        # Never close an unrelated or changed position automatically.
        record = self.state["managed"].get(symbol)
        rows = [p for p in self.positions(symbol) if dec(p.get("size") or 0) > 0]
        if not rows:
            self.state["managed"].pop(symbol, None)
            self.save()
            return f"{symbol}: 포지션 없음"
        if not record or len(rows) != 1:
            raise RuntimeError("관리 대상 확인 불가; 거래소에서 직접 확인")
        p = rows[0]
        if p.get("side") != record.get("side", "Buy") or int(p.get("positionIdx", 0)) != 0 or dec(p["size"]) != dec(record["qty"]) or dec(p["avgPrice"]) != dec(record["entry"]):
            raise RuntimeError("포지션 불일치; 수동 확인 필요")
        if record.get("close_link"):
            raise RuntimeError("이전 청산 요청 존재; 거래소 확인 필요")
        link = "cl-" + uuid.uuid4().hex
        record["close_link"] = link
        self.save()
        self.signed_request("POST", "/v5/order/create", {"category":"linear", "symbol":symbol, "side":("Sell" if p["side"] == "Buy" else "Buy"), "orderType":"Market", "qty":p["size"], "positionIdx":0, "reduceOnly":True, "orderLinkId":link})
        for _ in range(15):
            if not any(dec(p.get("size") or 0) > 0 for p in self.positions(symbol)):
                self.state["managed"].pop(symbol, None)
                self.save()
                return f"{symbol}: 포지션 0 확인"
            time.sleep(1)
        raise RuntimeError("청산 미확인; 재주문 금지, 거래소 확인 필요")

    def pnl_report(self, history=False):
        # Exchange closed-PnL records, not wallet balance changes or unrealised PnL.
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
        with self.lock:
            if cmd in ("/pnl", "/pnlhistory"):
                try:
                    return self.pnl_report(cmd == "/pnlhistory")
                except Exception as exc:
                    self.alert("pnl", "손익 조회 실패. 기존 기록 유지.", exc)
                    return "손익 조회 실패: 최신 합계를 확인할 수 없습니다. 잠시 후 재시도하세요."
            settings = {"/sl": ("sl_pct", "% ROI", 0.1, 90, False),
                        "/tp": ("tp_pct", "% ROI", 0.1, 900, False),
                        "/window": ("window_seconds", "초", 1, 86400, True),
                        "/delta": ("delta_usdt", "USDT", 0.01, 1000000, False),
                        "/hold": ("hold_seconds", "초", 1, 86400, True)}
            if cmd in settings:
                key, unit, lo, hi, integer = settings[cmd]
                if len(parts) == 1:
                    return f"{cmd}: {self.state[key]} {unit} (정상 전략 기준)"
                if len(parts) != 2:
                    return f"사용법: {cmd} 숫자"
                if self.state.get("pending"):
                    return "미확정 주문 존재: /recover 및 거래소 확인 후 변경하세요."
                try:
                    if len(parts[1]) > 24:
                        raise ValueError()
                    value = dec(parts[1])
                    if value.as_tuple().exponent < -8:
                        raise ValueError()
                    if not dec(lo) <= value <= dec(hi) or (integer and value != value.to_integral_value()):
                        raise ValueError()
                except (ValueError, ArithmeticError):
                    return f"허용 범위: {lo}~{hi} {unit}" + (" (정수)" if integer else "")
                self.state[key] = int(value) if integer else format(value, "f")
                self.save()
                if cmd in ("/window", "/delta", "/hold"):
                    self.clear_auto()
                return f"{cmd}: {self.state[key]} {unit} 저장 완료. " + ("신규 포지션부터 적용 (기존 보호 주문 유지)." if cmd in ("/sl", "/tp") else "정상 전략 감시 데이터 및 후보 초기화. 테스트 전략은 유지.")
            if cmd in ("/leverage", "/limit"):
                return "V8.6 고정: 증거금 50%, 레버리지 10배"
            if cmd == "/available":
                available = self.available_usdt()
                return f"USDT sizing estimate: {available}\nMargin budget (50%): {available * ENTRY_RATIO}"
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
                self.state["running"] = False
                self.save()
                if cmd == "/close" and len(parts) != 2:
                    return "정지 완료. /close BTCUSDT 형식 사용"
                symbols = [parts[1].upper()] if cmd == "/close" else list(self.state["managed"])
                results = []
                for symbol in symbols:
                    try:
                        results.append(self.close_managed(symbol))
                    except Exception:
                        results.append(f"{symbol}: 청산 미확인; 거래소 직접 확인")
                return "신규 진입 정지\n" + ("\n".join(results) or "기록된 관리 대상 없음")
        return None

    def handle(self, text: str) -> str:
        parts = text.strip().split()
        if not parts:
            return self.help_text()
        cmd = parts[0].split("@", 1)[0].lower()
        if cmd in ("/testlong", "/testshort") and len(parts) == 2:
            with self.lock:
                if not DEMO or parts[1].upper() != "BTCUSDT":
                    return "데모 BTCUSDT 전용"
                if self.state["running"] or self.state.get("pending") or self.state["managed"]:
                    return "먼저 /pause 및 포지션/주문 정리"
                if any(dec(p.get("size") or 0)>0 for p in self.positions("BTCUSDT")) or self.open_orders("BTCUSDT"):
                    return "기존 포지션/주문 존재"
                response = requests.get(REST_BASE + "/v5/market/tickers", params={"category":"linear","symbol":"BTCUSDT"}, timeout=15)
                response.raise_for_status()
                body = response.json()
                if body.get("retCode") != 0:
                    raise RuntimeError("Ticker query failed")
                price = dec(body["result"]["list"][0]["lastPrice"])
                if price <= 0:
                    raise RuntimeError("Invalid price")
                self.clear_auto()
                self.state["running"] = True
                self.save()
                try:
                    self.place_entry("BTCUSDT", price, "Buy" if cmd == "/testlong" else "Sell")
                finally:
                    self.state["running"] = False
                    self.save()
                return "단발 테스트 종료: /position 및 /status 확인. 자동 감시 정지."
        if cmd == "/monitor":
            return self.monitor_report()
        if cmd == "/status":
            with self.lock:
                return self.status() + f"\n모드: {'완화 테스트' if self.test_mode else '정상 전략'} | 자동 반복: {self.state.get('auto_symbol') or 'OFF'} | 관찰: {60 if self.test_mode else self.state['window_seconds']}초 | 변동폭: {1 if self.test_mode else self.state['delta_usdt']} USDT | 조건 유지: {3 if self.test_mode else self.state['hold_seconds']}초 | 후보: {self.candidate} | 관리: {self.state['managed']}"
        extra = self.extra_command(cmd, parts)
        if extra is not None:
            return extra
        if cmd in ("/start", "/help"):
            return self.help_text()
        if cmd == "/recover":
            with self.lock:
                self.state["running"] = False
                self.save()
                for symbol, link in list(self.state.get("pending", {}).items()):
                    if self.state["managed"].get(symbol, {}).get("close_link"):
                        raise RuntimeError("Uncertain close; manual exchange check required")
                    self.reconcile(symbol, link)
            return "Recovery check finished; see /status."
        if cmd == "/status":
            return self.status()
        if cmd == "/run":
            with self.lock:
                if self.state.get("pending") or any(r.get("close_link") for r in self.state["managed"].values()):
                    return "Unresolved order; /run blocked. Check exchange."
                if self.state["running"]:
                    return "이미 정상 자동매매 실행 중입니다."
                self.state["auto_symbol"] = "BTCUSDT"
                self.test_mode = False
                if not self.state.get("pnl_start_ms"):
                    self.state["pnl_start_ms"] = int(time.time() * 1000)
                    self.state["pnl_records"] = {}
                self.clear_auto()
                self.state["running"] = True
                self.feed_seen = time.monotonic()
                self.feed_warned = False
                self.save()
            return "과거 가격 조회 후 감시를 시작합니다. 조회 완료 전 신규 진입은 차단됩니다. /monitor 확인"
        if cmd == "/pause":
            with self.lock:
                self.state["running"] = False
                self.save()
            return "신규 주문 감시를 일시 정지했습니다. 이미 제출된 거래소 주문이나 포지션은 자동 취소/청산되지 않습니다."
        return self.help_text()

    @staticmethod
    def help_text() -> str:
        return ("Bybit V8.6 롱/숏 데모 봇\n/testlong BTCUSDT 즉시 롱 1회\n/testshort BTCUSDT 즉시 숏 1회\n"
            "/limit     증거금 50% 고정\n"
            "/run       BTCUSDT 정상 자동 반복 시작\n/pause     신규 주문 감시 정지\n"
            "/monitor   감시 가격/후보/유지 시간\n/status    현재 설정 확인\n/recover 미확정 진입 확인\n/leverage (10배 고정)\n/sl 10 손절 ROI %\n/tp 10 익절 ROI %\n/window 3600 관찰 초\n/delta 300 변동폭 USDT\n/hold 180 유지 초\n/balance\n/available\n/position\n/history\n/pnl 누적 실현 손익\n/pnlhistory 최근 청산 손익\n/close BTCUSDT\n/emergency 관리 대상 청산")

    def telegram_loop(self) -> None:
        self.say("V8.6 봇이 시작됐습니다. " + ("Bybit 데모 거래" if DEMO else "실거래") + " 모드입니다. /help 를 확인하세요.")
        while True:
            try:
                updates = self.telegram("getUpdates", {"offset": self.last_update_id + 1, "timeout": 20, "allowed_updates": ["message"]})
                for update in updates:
                    self.last_update_id = max(self.last_update_id, update["update_id"])
                    msg = update.get("message", {})
                    sender = msg.get("from", {}).get("id")
                    if sender != self.allowed_user or msg.get("chat", {}).get("type") != "private":
                        continue
                    try:
                        reply = self.handle(msg.get("text", ""))
                    except Exception as exc:
                        reply = f"명령을 처리하지 못했습니다: {exc}"
                    self.telegram("sendMessage", {"chat_id": msg["chat"]["id"], "text": reply})
            except Exception as exc:
             print("Telegram polling error:", type(exc).__name__)
             print(str(exc).replace(os.getenv("TELEGRAM_BOT_TOKEN") or "___", "[HIDDEN]"))
             time.sleep(3)

    def start(self) -> None:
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
