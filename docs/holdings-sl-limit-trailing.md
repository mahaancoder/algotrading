# Holdings SL-LIMIT trailing

## Policy

- Holdings only; MIS order flow is unchanged.
- Initial protection activates when LTP is strictly greater than blended buy price by 0.5%.
- Initial SELL SL-LIMIT trigger is 0.35% below activation LTP; limit is one instrument tick below trigger.
- Track the highest observed LTP as the holdings high-water mark (HWM).
- Once HWM is at least 0.1% above the HWM recorded at the last successful broker-confirmed amendment, calculate a tighter stop from HWM using the same 0.35% distance and one-tick limit offset.
- Only raise both trigger and limit. Never lower either price.
- Amend the existing SL-LIMIT order in place. Do not cancel/recreate as a trailing operation.
- Reset the 0.1% reference only after the broker order book confirms the requested trigger, limit, quantity, zero fills and working status.
- If broker state is unavailable, order quantity/fills are inconsistent, or modification is ambiguous, keep the existing order and retry on a later scheduler pass.

## Persistence and migration

HWM, last successful trail reference, trigger and limit are persisted on the Position record. Existing holdings SL orders without these fields are bootstrapped from a fresh broker order-book snapshot. No guessed stop price is used. The first pass stores the broker-confirmed trigger/limit and current LTP as the initial HWM/reference; subsequent 0.1% advances can trail the order.

The scheduler interval remains configurable through `holdings.sl-limit.poll-ms` (default 1000 ms). This is a price-movement threshold, not a promise to amend exactly every 0.1%; instrument tick-size rounding may require a larger move before both prices can be raised.
