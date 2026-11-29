# ICICI Breeze historical-data download

This downloader is an opt-in utility. It does not place orders and does not change trading strategies.

## Fixed download scope

- Symbols: the 364 unique symbols with `trade_type=buy` in the supplied Nov 25–27, 2026 tradebook.
- Dates: 2026-11-25, 2026-11-26 and 2026-11-27.
- Exchange/product: NSE cash equities.
- Window: 09:15:00 inclusive to 15:00:00 exclusive, Asia/Kolkata.
- Frequency: Breeze Historical Data V2, `1second`.
- Output: one Snappy-compressed Parquet file per symbol per date.

Expected maximum output is 22,604,400 second bars (364 × 3 × 20,700). Missing/no-trade seconds are not synthesized; the downloader stores the candles returned by Breeze.

## Credentials

1. Register an ICICI Direct Breeze API application and obtain its App Key.
2. Complete the ICICI login flow and copy the `API_Session` value from the redirect URL.
3. Set credentials as environment variables. Never commit them to source control.

```bash
export BREEZE_API_KEY='your-app-key'
export BREEZE_API_SESSION='your-api-session'
```

The application exchanges the API session with Breeze CustomerDetails to obtain the session token used by Historical Data V2. No broker order APIs are called.

## Run

From the repository root:

```bash
BREEZE_API_KEY="$BREEZE_API_KEY" BREEZE_API_SESSION="$BREEZE_API_SESSION" \
  ./gradlew bootRun --args='--breeze.history.download.enabled=true'
```

The downloader is disabled by default. It starts only when the explicit `breeze.history.download.enabled=true` flag is supplied.

Optional settings:

- `--breeze.history.data.dir=./data/breeze-history` (default)
- `--breeze.history.daily.request.limit=4500` (default safety cap; below Breeze's 5,000/day limit)
- `--breeze.history.request.delay.ms=650` (default pacing; approximately 92 calls/minute)

## Output layout

```text
data/breeze-history/
  StockScriptNew.csv
  usage/requests-YYYY-MM-DD.txt
  staging/YYYY-MM-DD/SYMBOL/chunk-NN.json
  parquet/YYYY-MM-DD/SYMBOL.parquet
  unresolved-symbols.txt
```

- The official ICICI NSE security master is cached locally and used to map NSE tradebook symbols to Breeze/ISEC stock codes.
- Each successful API chunk is saved before continuing. A rerun reuses valid chunks and skips completed Parquet files.
- The usage counter is persisted per IST calendar day. The downloader stops at the configured daily cap and can be rerun on the next quota day.
- Parquet output is written to a temporary file and atomically renamed after the stock/date is assembled.
- Downloaded data is local runtime output and is excluded from Git by `.gitignore`.

If a stock is not present in the current ICICI security master, it is listed in `unresolved-symbols.txt`. If the security-master mapping needs refreshing, stop the app and delete the cached `StockScriptNew.csv` before rerunning.

## Notes

- The implementation uses the official Breeze Historical Data V2 endpoint and its 1,000-candle request ceiling.
- Endpoint boundary overlap is intentionally deduplicated by timestamp, and the final Parquet filter enforces the exact [09:15, 15:00) IST window.
- The downloader is sequential to stay below the documented API rate limit.
- This implementation has not been authenticated against the user's live Breeze account. First run validates credentials, stock-code resolution, response shape and Parquet output. A live API validation is still required before relying on the resulting dataset.


## Timestamp and empty-output safeguards

Breeze Historical Data V2 examples use India-market wall-clock time in the request timestamp while retaining a literal `Z` suffix. The downloader therefore sends `2026-11-25T09:15:00.000Z` for 09:15 IST; it must not convert that to `03:45Z`, which shifts the request before market open. Empty `Success` arrays are rejected, cached empty chunks are not treated as valid, and existing zero-row/corrupt Parquet files are rebuilt instead of skipped. A Parquet file is only considered complete when its footer reports at least one row.
