# Bybit Auto Trading V7 (Demo only)

BTCUSDT, 10x leverage, 30% of available balance as target margin, ±10% gross ROI. Actual fills, fees and rounding affect results. USDT-only unified demo account with nonempty totalAvailableBalance required; USD account availability is used as a USDT approximation. No live trading endpoint.

## Windows PowerShell

```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env
notepad .env
python main.py
```

Use demo credentials only. Stop the old bot and verify positions/orders are closed before starting. Never commit .env or state files.

Telegram: /auto BTCUSDT then /run. Normal strategy: 3600s window, 500 USDT movement, 600s hold. /test BTCUSDT then /run uses 60s/1 USDT/3s, with the same 30% margin (not a small-order test). /pause stops new entries; /position shows positions. /help lists commands.

Syntax checked only; exchange integration and order behavior require demo testing. Do not assume exact net ROI or guaranteed stops. Use one bot and no manual orders in the demo account.
