"""Telegram-controlled Bybit linear perpetual price trigger bot.

Defaults to Bybit Demo Trading. This is an educational starter, not a managed service.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
import uuid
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
RECV_WINDOW = "5000"


def dec(value: Any) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Finite number required")
    return result


class Bot:
    def __init__(self) -> None:
        self.token = os.environ["TELEGRAM_BOT_TOKEN"].strip()
        self.allowed_user = int(os.environ["TELEGRAM_ALLOWED_USER_ID"])
        self.api_key = os.getenv("BYBIT_API_KEY", "").strip()
        self.api_secret = os.getenv("BYBIT_API_SECRET", "").strip()
        self.lock = threading.RLock()
        self.state = self.load_state()
        # Always require an explicit /run after a process restart.
        self.state["running"] = False
        self.state["sl_pct"] = "10"
        self.state["tp_pct"] = "10"
        self.state.setdefault("auto_symbol", "")
        self.test_mode = False
        self.samples = []
        self.candidate = None
        self.last_tick = None
        self.state.setdefault("managed", {})
        self.save()
        self.last_prices: dict[str, Decimal] = {}
        self.hold_started: dict[str, float] = {}
        self.last_update_id = 0
        self.ws: websocket.WebSocketApp | None = None

    def load_state(self) -> dict[str, Any]:
        if STATE_PATH.exists():
            try:
                return json.loads(STATE_PATH.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError) as exc:
                raise RuntimeError("State file unreadable; trading blocked") from exc
        return {"running": False, "limit_usdt": "10", "hold_seconds": 10, "watches": {}}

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

    def signed_request(self, method: str, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("Bybit API key/secret are missing. Add demo credentials to .env.")
        params = params or {}
        timestamp = str(int(time.time() * 1000))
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
            raise RuntimeError(f"Bybit error {data.get('retCode')}: {data.get('retMsg')}")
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
            raise RuntimeError("V7.5 requires verified isolated margin mode")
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
                print(f"USDT sizing estimate: {available}; margin budget: {available * Decimal('0.30')}")
                qty = (available * Decimal("0.30") * 10 / price / step).to_integral_value(rounding=ROUND_DOWN) * step
                if qty <= 0 or qty > dec(lot["maxMktOrderQty"]):
                    raise RuntimeError("Invalid market order quantity")
                if qty < dec(lot["minOrderQty"]) or qty * price < dec(lot.get("minNotionalValue") or 0):
                    raise RuntimeError("Below minimum order size/notional")
                link = "tg-" + uuid.uuid4().hex
                pending[symbol] = link
                self.save()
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
            self.say(f"{symbol}: entry blocked or uncertain: {type(exc).__name__}. Check /status and exchange.")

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
                    self.say(f"{symbol} fill: {filled} @ {entry}; SL {stop}; TP {target or 'off'}")
                else:
                    self.say(f"{symbol}: terminal order, no fill")
                with self.lock:
                    self.state["pending"].pop(symbol, None)
                    self.save()
                return
            time.sleep(1)
        raise RuntimeError("Fill not confirmed")

    def clear_auto(self):
        self.samples.clear()
        self.candidate = None
        self.last_tick = None

    def auto_tick(self, symbol, price, now):
        if self.state.get("pending") or self.state["managed"]:
            self.clear_auto()
            return
        if self.last_tick is not None and now - self.last_tick > 5:
            self.clear_auto()
        self.last_tick = now
        self.samples = [(t,p) for t,p in self.samples if now-t <= (60 if self.test_mode else 1800)]
        if self.candidate:
            side, level, started = self.candidate
            if (price < level if side == "Buy" else price > level):
                self.candidate = None
            elif now-started >= (3 if self.test_mode else 300):
                self.clear_auto()
                self.place_entry(symbol, price, side)
                return
        if not self.candidate and self.samples:
            low = min(p for _,p in self.samples)
            high = max(p for _,p in self.samples)
            move = Decimal(1 if self.test_mode else 500)
            up, down = price-low >= move, high-price >= move
            if up and not down:
                self.candidate = ("Buy", low+move, now)
            elif down and not up:
                self.candidate = ("Sell", high-move, now)
        self.samples.append((now,price))

    def auto_monitor(self):
        while True:
            time.sleep(5)
            with self.lock:
                symbol = self.state.get("auto_symbol")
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
                        self.say(f"{symbol}: 청산 확인, 새 가격 감시 시작")
                except Exception:
                    self.state["running"] = False
                    self.save()
                    self.say("청산 확인 실패: 자동매매 정지")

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
            to_buy: list[tuple[str, str]] = []
            with self.lock:
                if not self.state["running"]:
                    return
                if self.state.get("auto_symbol"):
                    if symbol == self.state["auto_symbol"]:
                        self.auto_tick(symbol, price, now)
                    return
                for name, rule in self.state["watches"].items():
                    if name != symbol or rule.get("fired"):
                        continue
                    short = rule.get("side", "Buy") == "Sell"
                    trigger = dec(rule["base_price"]) * (1 + (-1 if short else 1) * dec(rule["rise_pct"]) / 100)
                    if (price <= trigger if short else price >= trigger):
                        started = self.hold_started.setdefault(symbol, now)
                        if now - started >= int(rule.get("hold_seconds", self.state["hold_seconds"])):
                            rule["fired"] = True
                            self.save()
                            to_buy.append((symbol, rule.get("side", "Buy")))
                    else:
                        self.hold_started.pop(symbol, None)
            for name, side in to_buy:
                with self.lock:
                    rule = self.state["watches"].get(name, {})
                    if not rule.get("fired") or rule.get("side", "Buy") != side:
                        continue
                    self.place_entry(name, price, side)
        except Exception as exc:
            print(f"Price processing error: {exc}")

    def on_open(self, ws: websocket.WebSocketApp) -> None:
        with self.lock:
            symbols = list(set(self.state["watches"]) | ({self.state["auto_symbol"]} if self.state.get("auto_symbol") else set()))
        if symbols:
            ws.send(json.dumps({"op": "subscribe", "args": [f"tickers.{s}" for s in symbols]}))
        ws.send(json.dumps({"op": "ping"}))

    def on_close(self, *_args: Any) -> None:
        # Time spent offline must not count toward the continuous hold requirement.
        with self.lock:
            self.hold_started.clear()
            self.clear_auto()
        print("WebSocket disconnected; reconnecting")

    def ws_loop(self) -> None:
        while True:
            try:
                self.ws = websocket.WebSocketApp(PUBLIC_WS, on_open=self.on_open, on_message=self.on_message,
                    on_error=lambda _ws, err: print(f"WebSocket error: {err}"),
                    on_close=self.on_close)
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                print(f"WebSocket loop error: {exc}")
            time.sleep(3)

    def add_watch(self, symbol: str, base: str, pct: str, hold: str, side: str = "Buy") -> str:
        symbol = symbol.upper()
        if symbol != "BTCUSDT":
            raise RuntimeError("BTCUSDT only")
        instrument = self.get_instrument(symbol)
        if instrument.get("status") != "Trading":
            raise RuntimeError("해당 계약이 현재 거래 가능 상태가 아닙니다.")
        with self.lock:
            if self.state.get("pending"):
                raise RuntimeError("Unresolved order; watch changes blocked")
            self.hold_started.pop(symbol, None)
            old = list(self.state["watches"])
            self.state["watches"][symbol] = {"base_price": str(dec(base)), "rise_pct": str(dec(pct)), "hold_seconds": int(hold), "fired": False, "side": side}
            self.save()
        if self.ws and self.ws.sock and self.ws.sock.connected:
            if symbol not in old:
                self.ws.send(json.dumps({"op": "subscribe", "args": [f"tickers.{symbol}"]}))
        trigger = dec(base) * (1 + (1 if side == "Buy" else -1) * dec(pct) / 100)
        return f"감시 설정 완료: {symbol}\n기준가 {base}, 변동률 {pct}%, 감시가격 {trigger}\n유지 {hold}초 후 {side} 진입, 증거금 잔액 30%"

    def status(self) -> str:
        with self.lock:
            lines = [f"Pending: {self.state.get('pending', {})}", f"상태: {'실행 중' if self.state['running'] else '정지'} | {'데모' if DEMO else '실거래'}",
                     f"증거금: 잔액 30% | 10배 | 기본 유지시간: {self.state['hold_seconds']}초", f"SL {self.state['sl_pct']}% | TP {self.state['tp_pct']}%"]
            for symbol, rule in self.state["watches"].items():
                side = rule.get('side', 'Buy')
                trigger = dec(rule['base_price']) * (1 + (1 if side == 'Buy' else -1) * dec(rule['rise_pct']) / 100)
                price = self.last_prices.get(symbol, Decimal(0))
                lines.append(f"{symbol} {side}: 기준 {rule['base_price']} {'+' if side == 'Buy' else '-'}{rule['rise_pct']}% → {trigger} | 현재 {price or '연결 대기'} | {'발동 완료' if rule['fired'] else '감시 중'}")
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

    def extra_command(self, cmd, parts):
        with self.lock:
            if cmd in ("/sl", "/tp", "/leverage", "/limit"):
                return "V7.5 고정: 증거금 30%, 레버리지 10배, SL/TP ROI 10%"
            if cmd == "/available":
                available = self.available_usdt()
                return f"USDT sizing estimate: {available}\nMargin budget (30%): {available * Decimal('0.30')}"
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
                self.hold_started.clear()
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
        if cmd == "/tp":
            return "V7.5 익절 ROI +10% 고정"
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
                self.state["limit_usdt"] = "100"
                self.state["tp_pct"] = "10"
                self.state["sl_pct"] = "10"
                self.clear_auto()
                self.state["running"] = True
                self.save()
                try:
                    self.place_entry("BTCUSDT", price, "Buy" if cmd == "/testlong" else "Sell")
                finally:
                    self.state["running"] = False
                    self.save()
                return "단발 테스트 종료: /position 및 /status 확인. 자동 감시 정지."
        if cmd in ("/auto", "/test") and len(parts) == 2:
            with self.lock:
                if self.state["running"] or self.state.get("pending") or self.state["managed"]:
                    return "정지 및 관리 포지션/미확정 주문 정리 필요"
                symbol = parts[1].upper()
                if symbol != "BTCUSDT":
                    return "V7.5 자동 반복은 BTCUSDT 전용"
                if any(dec(p.get("size") or 0)>0 for p in self.positions(symbol)) or self.open_orders(symbol):
                    return "기존 포지션/주문 존재"
                self.state["auto_symbol"] = symbol
                self.test_mode = cmd == "/test"
                if self.test_mode:
                    self.state["limit_usdt"] = "100"
                    self.state["sl_pct"] = "10"
                self.state["tp_pct"] = "10"
                self.clear_auto()
                self.save()
                if self.ws and self.ws.sock and self.ws.sock.connected:
                    self.ws.send(json.dumps({"op":"subscribe","args":[f"tickers.{symbol}"]}))
                return "테스트 반복: 60초 / 1 USDT / 3초 / 잔액 30%" if self.test_mode else "자동 반복 설정: 1800초 / 500 USDT / 300초 / TP 10%"
        if cmd == "/status":
            with self.lock:
                return self.status() + f"\n모드: {'완화 테스트' if self.test_mode else '정상 전략'} | 자동 반복: {self.state.get('auto_symbol') or 'OFF'} | 관찰: {60 if self.test_mode else 1800}초 | 변동폭: {1 if self.test_mode else 500} USDT | 조건 유지: {3 if self.test_mode else 300}초 | 후보: {self.candidate} | 관리: {self.state['managed']}"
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
        if cmd == "/limit" and len(parts) == 2:
            amount = dec(parts[1])
            if amount <= 0 or amount > 1000000:
                return "주문 한도는 0보다 크고 1,000,000 USDT 이하여야 합니다. 처음에는 /limit 10 을 권장합니다."
            with self.lock:
                if self.test_mode and amount > 100:
                    return "테스트 한도 최대 100 USDT"
                self.state["limit_usdt"] = str(amount)
                self.save()
            return f"주문 한도를 {amount} USDT로 변경했습니다."
        if cmd == "/watch" and len(parts) == 8 and parts[2].lower() == "base" and parts[4].lower() in {"rise", "fall"} and parts[6].lower() == "hold":
            base, pct, hold = dec(parts[3]), dec(parts[5].rstrip("%")), parts[7].lower().removesuffix("s")
            if not base.is_finite() or not pct.is_finite() or base <= 0 or pct <= 0 or (parts[4].lower() == "fall" and pct >= 100) or not hold.isdigit() or not 1 <= int(hold) <= 3600:
                return "기준가와 상승률은 양수, 유지시간은 1~3600초여야 합니다."
            return self.add_watch(parts[1], str(base), str(pct), hold, "Buy" if parts[4].lower() == "rise" else "Sell")
        if cmd == "/remove" and len(parts) == 2:
            symbol = parts[1].upper()
            with self.lock:
                self.state["watches"].pop(symbol, None)
                self.hold_started.pop(symbol, None)
                self.save()
            return f"{symbol} 감시를 제거했습니다."
        if cmd == "/run":
            with self.lock:
                if self.state.get("pending") or any(r.get("close_link") for r in self.state["managed"].values()):
                    return "Unresolved order; /run blocked. Check exchange."
                if not self.state["watches"] and not self.state.get("auto_symbol"):
                    return "먼저 /watch 명령으로 감시 조건을 추가하세요."
                self.clear_auto()
                self.state["running"] = True
                self.save()
            return "가격 감시를 시작했습니다. 조건은 지정 가격 이상(롱) 또는 이하(숏)로 설정한 초 동안 유지되어야 발동합니다."
        if cmd == "/pause":
            with self.lock:
                self.state["running"] = False
                self.hold_started.clear()
                self.save()
            return "신규 주문 감시를 일시 정지했습니다. 이미 제출된 거래소 주문이나 포지션은 자동 취소/청산되지 않습니다."
        if cmd == "/reset" and len(parts) == 2:
            symbol = parts[1].upper()
            with self.lock:
                if self.state.get("pending"):
                    return "Unresolved order; reset blocked."
                if symbol not in self.state["watches"]:
                    return "등록된 감시 종목이 아닙니다."
                self.state["watches"][symbol]["fired"] = False
                self.hold_started.pop(symbol, None)
                self.save()
            return f"{symbol} 조건을 다시 발동할 수 있게 초기화했습니다."
        return self.help_text()

    @staticmethod
    def help_text() -> str:
        return ("Bybit V7.5 롱/숏 데모 봇\n/test BTCUSDT 완화 반복\n/testlong BTCUSDT 즉시 롱 1회\n/testshort BTCUSDT 즉시 숏 1회\n/auto BTCUSDT 자동 반복 설정\n"
            "/watch BTCUSDT base 90000 rise 2% hold 10s\n/watch BTCUSDT base 90000 fall 2% hold 10s\n"
            "/limit     증거금 30% 고정\n"
            "/run       감시 시작\n/pause     신규 주문 감시 정지\n"
            "/status    현재 설정 확인\n/reset BTCUSDT  발동 상태 초기화\n/remove BTCUSDT 감시 제거\n/recover 미확정 진입 확인\n/leverage (10배 고정)\n/sl (10% 고정)\n/tp (10% 고정)\n/balance\n/available\n/position\n/history\n/close BTCUSDT\n/emergency 관리 대상 청산")

    def telegram_loop(self) -> None:
        self.say("봇이 시작됐습니다. " + ("Bybit 데모 거래" if DEMO else "실거래") + " 모드입니다. /help 를 확인하세요.")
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
