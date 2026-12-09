# Momentum trailing exit (feature-flagged)

This policy applies only to Kite `Dip-Accumulator-Momentum` INTRADAY positions whose every recorded BUY order ID resolves to a momentum BUY for the same broker and symbol in the pending-order ledger. Before any protective or EOD SELL is submitted, all momentum BUYs for that broker/symbol must be terminal and their cumulative fills reconciled. Unattributed/manual positions and momentum HOLDING positions retain their existing fixed-target behaviour. Other strategies are unchanged.

## Strategy parameters

- Activation: first LTP touch at +0.7% from the broker-confirmed average BUY fill price.
- Initial SELL SL-LIMIT trigger: +0.5%.
- Initial SELL limit: 0.05% below the trigger, rounded to the instrument tick.
- Trailing: for each additional +0.1% move from the activation price, raise the trigger by +0.1% of average BUY price.
- The stop only moves upward. Once triggered, trailing stops moving. If the first observed LTP gaps several 0.1% steps beyond activation, all completed steps are applied immediately.
- Partial SELL fills are applied by the existing broker event/reconciliation lifecycle. A replacement is permitted only after the old order is terminal and its cumulative fills have been applied to the local position.
- Repricing floor: estimated net break-even. If LTP is below the floor, do not lower the SELL limit; retain the unresolved position and alert.
- EOD: entry cutoff defaults to 14:55 IST; EOD exit management starts at 15:00 IST. Pending momentum intraday BUYs are cancelled first; no SELL is submitted until they are terminal and any fills are reconciled. Eligible momentum positions are excluded from the legacy MIS-to-holding conversion scheduler.
- Any EOD position still open near the configured MIS square-off deadline raises a critical alert; below-break-even positions explicitly report that the strict floor is blocking repricing. Alerts are written to the trading dashboard log and sent through Telegram when configured. No automatic delivery conversion or loss-making override is performed.

## Configuration

The repository defaults enable Kite momentum trailing and live order placement. The dashboard runtime switch can disable tracking; an existing runtime settings file takes precedence over the repository default. Do not deploy this default to a live account until the Kite SL-LIMIT workflow, charges, cancel/replace gap, partial fills, and EOD behavior have been verified.

```properties
momentum.trailing.enabled=true
momentum.trailing.live-enabled=true
momentum.trailing.entry-cutoff=14:55
momentum.trailing.eod-cutoff=15:00
momentum.trailing.mis-squareoff-deadline=15:20
momentum.trailing.poll-ms=1000
momentum.trailing.worker-threads=4
momentum.trailing.action-interval-ms=1000
momentum.trailing.buy-cancel-retry-ms=5000
momentum.trailing.alert-repeat-ms=60000
momentum.trailing.ltp-stale-ms=5000
momentum.trailing.state-file=/home/ec2-user/momentum_trailing_state.json
```

For shadow-only operation, explicitly set `momentum.trailing.live-enabled=false`. In this shadow mode, existing fixed-target and legacy EOD handling remain active; the new service only records the trailing state.

Live order placement is enabled when both flags are true. The Kite round-trip-cost percentage defaults to `0.0`, which means the trailing floor is gross break-even (average BUY fill price), not a claim that trading charges are zero. This avoids blocking every protective SL-LIMIT when the optional cost estimate is absent. To enforce a net break-even floor, configure a positive, account-calibrated estimate:

```properties
momentum.trailing.round-trip-cost-percent.KITE=${KITE_ROUND_TRIP_COST_PERCENT:0.0}
```

The percentage is an estimate used to calculate the break-even floor; it is not a broker-generated exact charges quote. With the default `0.0`, the stop limit must remain at/above gross break-even. Set `KITE_ROUND_TRIP_COST_PERCENT` (or the Spring property) to a positive value calibrated against actual contract notes if a net-of-cost floor is required. The initial stop is still only submitted after the configured price-recovery activation threshold. Set the MIS square-off deadline per broker; the 15:20 fallback is not a verified universal broker deadline.

## Execution responsiveness

- Each accepted Kite tick updates the latest price snapshot and evaluates the affected momentum position inline. The WebSocket callback does not perform broker REST calls or wait for the order-management workers.
- A meaningful activation, trailing-trigger increase, or trigger crossing dispatches that position immediately to an independent worker pool. Trigger/activation work is prioritised ahead of periodic reconciliation.
- Work is coalesced per position. A newer urgent event while that position is already queued/processing marks it dirty for another pass; it is not allowed to create duplicate concurrent management for the same position.
- The periodic `momentum.trailing.poll-ms` scan remains a recovery/reconciliation fallback, not the primary wake-up mechanism. Broker work for different symbols can proceed on separate workers; the default is four workers, configurable from one to eight.
- The application retains a conservative global order-write ceiling of 9/s and 350/min. BUY writes are capped at 7/s and 300/min, reserving up to two writes/second and 50 writes/minute for SELL operations. These limits are application safety margins below the stated broker ceiling; SELLs still pass through the existing inventory/reservation authorization.
- The existing `momentum.trailing.action-interval-ms` guard remains in place. In particular, a locally detected trigger still observes the configured grace interval before controlled limit repricing; the event-driven worker does not bypass broker-order reconciliation or that grace.

## Broker and market-data limitations

- This implementation routes native SELL SL-LIMIT orders through Kite only. IND Money and Shoonya positions are excluded from this trailing manager and retain their existing exit paths.
- Kite's live trigger/limit behaviour still requires broker-account verification.
- The current market-data path stores LTP but not best-bid depth. The triggered/EOD limit repricer currently uses LTP as a quote proxy, not the actual best bid. This is one reason live order placement requires controlled verification before deployment.
- Stop amendments currently use broker-confirmed cancel-and-replace rather than native order modification. This creates a protection gap during replacement; do not run live trading until this behaviour is accepted and broker-specific modification support is verified.
- If LTP becomes stale while a stop is active, the service pauses trailing and checks broker order status before resuming. Ambiguous terminal states remain blocked for manual reconciliation.
- Live target suppression also requires a writable trailing-state directory; otherwise the existing fixed-target path remains active.
- Tick-size rounding is applied before submission. If a valid SELL SL-LIMIT cannot be formed with the limit at/above the configured break-even floor, the service refuses the order and alerts.
- State is persisted atomically to `/home/ec2-user/momentum_trailing_state.json` by default. An unreadable state file fails startup rather than silently resetting a protective stop.

## Operational safety

- Do not merge/enable for live trading solely because the code compiles.
- Validate SL-LIMIT placement, trigger activation, cancel/replace, partial fills, broker inventory semantics, restart recovery, and EOD square-off behaviour separately for each broker/account.
- The service shares the existing position-level SELL lifecycle lock and BrokerOrderRouter inventory/reservation checks. It does not bypass the short-selling guard.
- Tests/build were not run for this change, per the project's standing instruction.
