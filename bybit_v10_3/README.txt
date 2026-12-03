V10.2 Demo only. Preserve .env and bot-state.json; back up before replacing code.
/testlong or /testshort: one market entry on next fresh tick, then stop new entries.
/testauto: rolling 60 seconds, 1 USDT movement, 3 seconds hold, repeated after confirmed close.
Test TP/SL default 1% leveraged ROI, 10x, maximum affordable quantity (100% target).
Test bypasses daily/direction filters; test closes do not update normal streak/direction.
Test trades still appear in exchange and cumulative PnL. Fees may exceed target profit.
/testoff: stop new entries; does not close positions. /run restores normal strategy after test close confirmed.
Restart requires explicit command; pending test marker persists for reconciliation.
No live API tests or backtest performed. Never run two bot instances on same account.

V10.2: replaces V10.1 fee-rate call with demo estimated taker fee 0.06%.
Default test SL/TP 1% ROI; normal SL/TP 10% ROI. /testsl, /testtp, /sl, /tp accept numeric ROI; /settings shows both. Settings persist in bot-state.json. Changes apply to new orders only; existing orders retain their settings. Stop and verify flat/no pending orders before upgrading. Demo only, no live API verification for this release.

V10.3: incomplete closed-PnL records get a 30-second warning grace period, then warnings at most every two hours per pending close. Retry loop remains approximately five seconds plus API latency. Other errors retain immediate warning behavior. Managed position and running flag remain unchanged until reconciliation; /status shows waiting time. Timer resets on process restart. No live exchange testing. Other previously identified safety issues remain outside this focused patch.
