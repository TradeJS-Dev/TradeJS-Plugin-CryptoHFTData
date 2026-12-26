import { zstdDecompressSync } from 'node:zlib';
import { parquetMetadata, parquetReadObjects } from 'hyparquet';

export const step = 900000;
export const hour = step * 4;
export const limit = 16 * 1024 * 1024;
export const columns = {
  openInterest: ['timestamp', 'sum_open_interest'],
  markPrice: ['event_time', 'mark_price', 'index_price', 'funding_rate'],
  trades: ['event_time', 'trade_time', 'price', 'quantity', 'is_buyer_maker'],
  liquidations: ['event_time', 'trade_time', 'price', 'quantity', 'side'],
  ticker: [
    'event_time',
    'last_price',
    'quote_asset_volume',
    'base_asset_volume',
  ],
};
export type Stream = keyof typeof columns;
export type Row = Record<string, unknown>;
export type Point = {
  start: number;
  end: number;
  value: Record<string, number | string>;
};
const suffix = {
  openInterest: 'open_interest',
  markPrice: 'mark_price',
  trades: 'trades',
  liquidations: 'liquidations',
  ticker: 'ticker',
};

export function archivePath(
  symbol: string,
  start: number,
  stream: Stream = 'openInterest',
) {
  if (
    !/^[\p{L}\d_-]{1,48}USDT$/u.test(symbol) ||
    !Number.isSafeInteger(start) ||
    start < 0 ||
    start % hour !== 0 ||
    !Object.hasOwn(suffix, stream)
  )
    throw Error('Expected Bybit USDT, known stream and UTC hour');
  const date = new Date(start).toISOString();
  return (
    'bybit/' +
    date.slice(0, 10) +
    '/' +
    date.slice(11, 13) +
    '/' +
    symbol +
    '_' +
    suffix[stream] +
    '.parquet'
  );
}

function numeric(input: unknown) {
  if (
    typeof input !== 'number' &&
    (typeof input !== 'string' || !/^-?\d+(\.\d+)?([Ee][+-]?\d+)?$/.test(input))
  )
    return;
  const n = Number(input);
  return Number.isFinite(n) ? n : undefined;
}

type Sample = { time: number; rx: bigint; value: number; ambiguous: boolean };
type Bucket = { last: Map<string, Sample>; totals: Record<string, number> };
const scalar = {
  openInterest: { sum_open_interest: 'openInterest' },
  markPrice: {
    mark_price: 'markPrice',
    index_price: 'indexPrice',
    funding_rate: 'fundingRate',
  },
  ticker: {
    last_price: 'lastPrice',
    quote_asset_volume: 'quoteVolume',
    base_asset_volume: 'baseVolume',
  },
};

// Use the collector timestamp at nanosecond precision. Never round a late
// message back into a closed bar. A missing bar stays absent.
export function closedPoints(
  rows: Iterable<Row>,
  symbol: string,
  start: number,
  stream: Stream = 'openInterest',
): Point[] {
  archivePath(symbol, start, stream);
  const bars = new Map<number, Bucket>();
  for (const r of rows) {
    if (r.symbol !== symbol) throw Error('Archive symbol mismatch');
    const time = Number(stream === 'openInterest' ? r.timestamp : r.event_time);
    const received = String(r.received_time);
    if (
      !Number.isSafeInteger(time) ||
      time < start ||
      time >= start + hour ||
      !/^\d{19}$/.test(received) ||
      typeof r.received_time === 'number'
    )
      continue;
    const rx = BigInt(received);
    const bar = Math.floor(time / step) * step;
    if (rx < BigInt(time) * 1000000n || rx >= BigInt(bar + step) * 1000000n)
      continue;
    const b: Bucket = bars.get(bar) ?? { last: new Map(), totals: {} };
    bars.set(bar, b);
    if (stream === 'liquidations' || stream === 'trades') {
      const trade = Number(r.trade_time);
      if (
        !Number.isSafeInteger(trade) ||
        trade < bar ||
        BigInt(trade) * 1000000n > rx
      )
        continue;
      const price = numeric(r.price),
        qty = numeric(r.quantity);
      const side =
        stream === 'trades'
          ? typeof r.is_buyer_maker === 'boolean'
            ? r.is_buyer_maker
              ? 'SELL'
              : 'BUY'
            : null
          : r.side;
      if (
        (side !== 'BUY' && side !== 'SELL') ||
        !price ||
        !qty ||
        price <= 0 ||
        qty <= 0 ||
        !Number.isFinite(price * qty)
      )
        continue;
      const name = side === 'BUY' ? 'buyNotional' : 'sellNotional';
      b.totals[name] = (b.totals[name] ?? 0) + price * qty;
      b.totals.records = (b.totals.records ?? 0) + 1;
    } else {
      for (const [key, field] of Object.entries(scalar[stream])) {
        const n = numeric(r[key]);
        if (n === undefined || (n < 0 && field !== 'fundingRate')) continue;
        const old = b.last.get(field);
        if (!old || time > old.time || (time === old.time && rx > old.rx))
          b.last.set(field, { time, rx, value: n, ambiguous: false });
        else if (old.time === time && old.rx === rx && old.value !== n)
          old.ambiguous = true;
      }
    }
  }
  const points: Point[] = [];
  for (const [bar, b] of bars) {
    const value: Point['value'] = { ...b.totals };
    for (const [field, row] of b.last)
      if (!row.ambiguous) {
        value[field] = row.value;
        value[field + 'ExchangeMs'] = row.time;
        value[field + 'ReceivedNs'] = String(row.rx);
      }
    if (Object.keys(value).length)
      points.push({ start: bar, end: bar + step, value });
  }
  return points.sort((a, b) => a.start - b.start);
}

export async function decodeHour(
  raw: Uint8Array,
  symbol: string,
  start: number,
  stream: Stream = 'openInterest',
) {
  archivePath(symbol, start, stream);
  if (raw.length > limit) throw Error('Compressed hour exceeds 16 MiB');
  const bytes =
    raw[0] === 0x28 && raw[1] === 0xb5 && raw[2] === 0x2f && raw[3] === 0xfd
      ? zstdDecompressSync(raw, { maxOutputLength: limit * 4 })
      : raw;
  const file = Uint8Array.from(bytes).buffer;
  const metadata = parquetMetadata(file);
  if (
    Number(metadata.num_rows) > 600000 ||
    metadata.row_groups.reduce((n, r) => n + Number(r.total_byte_size), 0) >
      limit * 6
  )
    throw Error('Parquet hour exceeds row or byte limit');
  const names = ['symbol', 'received_time', ...columns[stream]];
  if (!names.every((name) => metadata.schema.some((c) => c.name === name)))
    throw Error('Unexpected parquet columns');
  const rows = await parquetReadObjects({
    file,
    metadata,
    columns: names,
    compressors: {
      ZSTD: (input, size) => {
        if (size < 1 || size > limit * 4) throw Error('Unexpected page size');
        return zstdDecompressSync(input, { maxOutputLength: size });
      },
    },
  });
  return closedPoints(rows, symbol, start, stream);
}
