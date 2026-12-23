# FlatTrade PiConnect v2 setup

FlatTrade is an optional execution-only broker. Kite remains the market-data source and fallback execution route.

## Required account-side setup

1. Create a Pi API key in FlatTrade WALL > Pi > Create New API Key.
2. Register the EC2 instance's static public IP as the primary API IP.
3. Register the redirect URL as `https://YOUR_HOST/auth/flattrade/callback`.
4. Register the postback URL only after the application exposes and validates the FlatTrade checksum-protected webhook endpoint. The current implementation consumes the broker order WebSocket feed; it does not expose a postback receiver yet.
5. Complete any broker/exchange strategy approval required for fully automated execution. API key creation alone should not be treated as regulatory approval.

## Runtime configuration

Set these as environment variables on the application host. Do not put credentials in application.properties or commit them.

- `BROKER_FLATTRADE_ENABLED=true`
- `BROKER_FLATTRADE_API_KEY`
- `BROKER_FLATTRADE_API_SECRET`
- `BROKER_FLATTRADE_USER_ID` (UCC/client ID)
- `BROKER_FLATTRADE_ACCOUNT_ID` (optional; defaults to user ID)
- `BROKER_FLATTRADE_REDIRECT_URL` (documentation/configuration value; the redirect URL must also be registered with FlatTrade)
- Optional endpoint overrides: `BROKER_FLATTRADE_REST_URL`, `BROKER_FLATTRADE_WS_URL`, `BROKER_FLATTRADE_AUTH_URL`, `BROKER_FLATTRADE_TOKEN_URL`

Defaults:
- REST: `https://piconnect.flattrade.in/PiConnectAPI`
- WebSocket: `wss://piconnect.flattrade.in/PiConnectWSAPI/`
- Authorization: `https://auth.flattrade.in/?app_key=APIKEY`
- Token exchange: `https://authapi.flattrade.in/trade/apitoken`

Login: open `/auth/flattrade`, complete the FlatTrade browser login, and allow the registered callback to return `request_code`. The code is exchanged immediately for a 24-hour token.

## Safety / validation boundaries

- SELL requests are rejected unless submitted inside the existing BrokerOrderRouter authorization context.
- Broker symbols are resolved through FlatTrade SearchScrip; the adapter does not blindly append `-EQ`.
- Holdings sellable quantity uses FlatTrade's documented salable formula and fails closed if required fields are missing.
- Intraday sellable quantity uses PositionBook net quantity minus outstanding open SELL quantity, and fails closed if the product cannot be identified.
- Market orders are intentionally rejected; this integration only enables documented LIMIT and SL-LIMIT order types.
- The adapter does not yet enable automated route selection to FlatTrade. It must first be validated against the live account, order updates, fills, modify/cancel semantics, and reconciliation.
- Do not enable live FlatTrade execution until the broker's product codes for the account, SL-LIMIT behavior, and inventory fields have been confirmed from authenticated responses.
