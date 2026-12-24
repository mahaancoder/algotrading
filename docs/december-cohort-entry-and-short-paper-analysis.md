# December cohort entry filters and short paper analysis

## Long cohorts

The cohort selector scans the configured `Nifty500Stocks.tradingSymbols` universe on each momentum selection cycle. It does not depend on the legacy Top-10 gainer/loser lists or their percentage threshold.

All prices are live LTP, today's session open from Kite QUOTE/FULL ticks, and the previous close already loaded by the instrument-data job.

| ID | Opening gap (open vs previous close) | LTP vs open |
|---|---:|---:|
| DEC_LONG_C1 | [0%, +0.5%) | [-2%, -1%) |
| DEC_LONG_C2 | [-0.5%, 0%) | [-1%, -0.5%) |
| DEC_LONG_C3 | [0%, +0.5%) | > +2% |

At most five distinct entries per cohort per trading day are reserved. The cap and selected symbols are persisted in the momentum state file. Candidate ranking prefers the midpoint of each historical bucket. The existing symbol blacklist, position check, pending BUY check, capital sizing, and broker authorization remain in place.

The cohort ID is appended to the strategy name for trade attribution. Cohort entries are enabled by default and can be disabled with:

```properties
momentum.cohorts.enabled=false
momentum.cohorts.max-per-cohort-per-day=5
```

## Short-side paper-only cohort

The weakest long win-rate cell is tracked as a paper short candidate:

- Opening gap: [-0.5%, 0%)
- LTP vs open: [-0.5%, 0%)

This service never submits a broker order. It enters one paper share on the first qualifying tick per symbol per day and marks the position at each subsequent qualifying tick. At 15:25 Asia/Kolkata, open paper trades are closed at their last observed LTP. No stop-loss or target is assumed in this baseline experiment; the endpoint reports per-share P/L and return percentage. This is deliberately a simple baseline, not a validated short strategy.

Read-only analytics:

`GET /api/momentum/short-paper/analytics`

History is persisted to `./data/short_cohort_paper_trades.json` by default and can be relocated with `momentum.short-paper.file`.

## Operational caveats

- The opening price is captured from the first valid Kite tick for each symbol after the instrument subscription is active. Symbols without valid previous-close, open, or LTP are ineligible.
- Restarting after the market opens can leave the open baseline unavailable until a tick arrives; no guessed open is used.
- The paper short uses one share, ignores costs as requested, and exits at EOD only. It does not model borrow availability, short-sale restrictions, margin, slippage, stop-losses, or intraday path-dependent exits.
- Do not enable live short orders based on this report. First collect independent sessions and add realistic short execution/stop rules.
