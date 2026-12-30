# CryptoHFTData for TradeJS and Codex

[Русский](README.ru.md) · [Marketplace](https://tradejs.dev/marketplace/cryptohftdata) · [Source data](https://www.cryptohftdata.com/exchanges/bybit)

Inspect historical Bybit linear USDT markets with a TradeJS data provider and a local Codex plugin. Both read public CryptoHFTData hourly Parquet files. No API key, account data, trading actions or background jobs are required. The package contains code and a synthetic test fixture in the repository. Downloaded market data stays local.

> **[Trading risks](https://docs.tradejs.dev/introduction/trading-risks)**
>
> Data can be delayed or incomplete. The data and examples do not constitute investment advice. Trading can result in losses.

## TradeJS

Use Node.js 24 and a TradeJS host supporting `dataProviders` and discrete feature datasets. Install `npm install --save-exact @tradejs/plugin-cryptohftdata`. Register the package in your existing `tradejs.config.ts` alongside other providers.

```ts
import { defineConfig } from '@tradejs/core/config';

export default defineConfig({
  dataProviders: ['@tradejs/plugin-cryptohftdata'],
});
```

Registration leaves your strategies unchanged. With local provider storage configured, import two completed hours for BTCUSDT on 2 September 2026 starting at 11:00 UTC. The range excludes 13:00 UTC.

```sh
yarn exec tradejs data:backfill --dataset cryptohftdata.openInterest --subjects BTCUSDT --from 1788346800000 --to 1788354000000 --maxRequests 4
yarn exec tradejs data:coverage --dataset cryptohftdata.openInterest --subjects BTCUSDT --from 1788346800000 --to 1788354000000
```

| Dataset                      | Observations in each closed 15-minute interval                                                                |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `cryptohftdata.openInterest` | `openInterest` in base units, `change1h` and `changePct1h` relative to the exact hour-earlier endpoint        |
| `cryptohftdata.markPrice`    | Latest observed mark, index and indicative funding rate, updated independently                                |
| `cryptohftdata.trades`       | Aggressor buy and sell notional in USDT and observed record count                                             |
| `cryptohftdata.liquidations` | Reported side and price times quantity. These messages cannot establish actual fill prices or account losses. |
| `cryptohftdata.ticker`       | Last price and rolling base and quote volumes                                                                 |

All datasets are version 1 with empty parameters and support observation only. The host supplies network access through `CollectorIO`. Imports accept aligned, completed 15-minute windows and up to 240 symbol-hours per job. Split larger jobs. Download and decode limits per file are 16 MiB compressed, 64 MiB after outer decompression, 96 MiB of Parquet row groups and 600,000 rows. A 404 or empty interval contributes no coverage. A fully empty job fails the host coverage check. Interrupted requests and invalid files propagate errors.

Both exchange time and provider receive time must be inside the interval. The projection uses the final unambiguous update ordered by exchange time and nanosecond receive time. The archive proof records the requested path and SHA-256. Availability at the interval end represents the collector's history. Actual delivery to a trading system and publication of hourly downloads may be later. Missing endpoints, conflicting updates and a zero percentage denominator remain unavailable. For trades and liquidations, the trade and message must fall in the same interval. A missing side stays null. Sparse event files cannot establish complete venue coverage.

For offline analysis, `decodeHour(bytes, symbol, utcHourMs, 'openInterest')` returns the closed points. `project('openInterest', reader)` accepts time-filtered period observations. The package also exports `archivePath` and `closedPoints`. Respect the [provider's access terms and rate limits](https://www.cryptohftdata.com/docs/rest-introduction).

## Local Codex plugin

Install [uv](https://docs.astral.sh/uv/), make it available to your Codex process, then run these commands from a checkout.

```sh
codex plugin marketplace add "$PWD"
codex plugin add cryptohftdata@tradejs-cryptohftdata
```

The `codex/` directory is also included in the npm package. Its stdio server uses Python 3.12 with pinned dependencies. Try “Show the one-hour BTCUSDT open interest change at 2026-09-02T13:00Z”. The four tools are `bybit_oi`, `bybit_oi_events`, `bybit_hour` and `bybit_coverage`. Times must be UTC. Use `lag_minutes=15` to test a publication delay. Set `cache_only=true` to disable downloads. The local inventory is always offline. Each request may download up to 12 files, sequentially. The archive cache is under `~/.local/share/cryptohftdata/cache`. Optionally set `CRYPTOHFTDATA_ARCHIVE` to the parent directory of a read-only `bybit/YYYY-MM-DD/HH/` file tree. The MCP client can also use its own isolated cache.

## Development

Run `corepack enable`, `yarn install --immutable` and `yarn checks`. Tests use synthetic inputs and do not need exchange access. The MIT license covers this software. Market data is subject to its provider's terms.
