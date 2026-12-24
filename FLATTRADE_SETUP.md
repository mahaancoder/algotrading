# FlatTrade Pi API integration

## Configuration

Do not commit API secrets or session tokens. Supply these as deployment environment variables / Spring properties:

```properties
broker.flattrade.enabled=true
broker.flattrade.user.id=${FLATTRADE_USER_ID}
broker.flattrade.account.id=${FLATTRADE_ACCOUNT_ID:}
broker.flattrade.api.key=${FLATTRADE_API_KEY}
broker.flattrade.api.secret=${FLATTRADE_API_SECRET}
broker.flattrade.base.url=https://piconnect.flattrade.in/PiConnectAPI/
broker.flattrade.ws.url=wss://piconnect.flattrade.in/PiConnectWSAPI/
broker.execution.default-route=FLATTRADE
```

Register the exact deployed callback URL `https://YOUR_HOST/auth/flattrade/callback` in the FlatTrade API-key configuration. FlatTrade requires the API request to originate from the registered private static IP. The one-time `request_code` is exchanged immediately for the session token; tokens expire daily.

## Login

1. Create/obtain an approved Pi API key and secret in FlatTrade Wall.
2. Configure the API key, secret, UCC and account ID as environment properties.
3. Register the callback URL and primary static IP in the FlatTrade API configuration.
4. Open `/auth/login` and click FlatTrade Login.
5. Complete the FlatTrade browser authorization. The callback exchanges `request_code`, starts order updates and reconciles positions/orders.
6. Verify the broker shows authenticated before setting `broker.execution.default-route=FLATTRADE` and restarting.

## Execution coverage

The adapter implements the broker contract for:
- LIMIT and STOP-LOSS LIMIT placement
- Order modification and cancellation
- Single-order status, filled quantity and average execution price
- Order book, positions, holdings/sellable inventory and funds
- Order-update WebSocket events and periodic order/position reconciliation

Market and SL-Market orders are rejected locally because FlatTrade's current API support documentation lists LIMIT and Stop-Loss LIMIT only. The strategy execution path submits LIMIT BUY/SELL orders.

## Operational and regulatory requirements

FlatTrade's Pi API requires an approved API key and registered static IP. Confirm the account's API/algorithmic-trading permissions and any required exchange/broker approvals before enabling automated live execution. The broker's API terms state that fully automated trading requires the applicable approvals; an API key alone is not approval for every automation use case.

Never switch the default route while open positions or working orders remain on another broker. Reconcile and close/transfer exposure through the broker that owns it first.
