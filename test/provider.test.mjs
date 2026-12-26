import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import { zstdCompressSync } from 'node:zlib';
import {
  archivePath,
  closedPoints,
  dataProviderEntries,
  decodeHour,
  project,
} from '../dist/index.js';

const symbol = 'BTCUSDT',
  t = 1788350400000,
  step = 900000;
const fixture = readFileSync(new URL('./synthetic.parquet', import.meta.url));
const ds = dataProviderEntries[0].datasets[0];
const q = {
  from: t,
  to: t + 4 * step,
  params: {},
  signal: new AbortController().signal,
  cursor: null,
  maxRequests: 1,
  subjects: [symbol],
  operation: 'backfill',
};
const row = (ts, rx, oi) => ({
  symbol,
  timestamp: ts,
  received_time: BigInt(rx) * 1000000n,
  sum_open_interest: oi,
});
const run = (query, read) => Array.fromAsync(ds.collect(query, { read }));

test('Node exports and the five streams load offline', () => {
  assert.equal(
    createRequire(import.meta.url)('../dist/index.cjs').dataProviderEntries[0]
      .id,
    'cryptohftdata',
  );
  assert.equal(dataProviderEntries[0].datasets.length, 5);
  assert(
    dataProviderEntries[0].datasets.every((d) => d.observeOnly && d.discrete),
  );
});
test('collector runs through the host, validates hash, ranges, units and both Zstd layers', async () => {
  const [page] = await run({ ...q, from: t + step }, async function* (req) {
    assert.deepEqual(req, {
      resource: 'hour',
      query: { file: 'bybit/2026-09-02/12/BTCUSDT_open_interest.parquet' },
    });
    const data = zstdCompressSync(fixture);
    yield data.subarray(0, 5);
    yield data.subarray(5);
  });
  assert.equal(page.complete, true);
  assert.equal(page.cursor, null);
  assert.equal(page.coverage.length, 3);
  assert.equal(page.rows.at(-1).value.openInterest, 123.45);
  assert.equal(
    page.rows[0].value.openInterestReceivedNs,
    '1788351301010000001',
  );
  assert.equal(page.rows[0].availableAt, t + 2 * step);
  assert.match(page.rows[0].proof, /#sha256=[a-f0-9]{64}$/);
  await assert.rejects(decodeHour(fixture, 'ETHUSDT', t), /symbol mismatch/);
  await assert.rejects(decodeHour(Buffer.from('bad'), symbol, t));
});
test('edge, late, malformed, impossible and conflicting observations cannot enter a completed bucket', () => {
  const rows = [
    row(t, t + 2, '10'),
    row(t + 5, t + 6, '12'),
    row(t + 9, t + step, '500'),
    row(t + step - 1, t + 3, 100),
    row(t + step, t + step + 2, '0'),
    row(t + step * 2, t + step * 2 + 2, ''),
    row(t + step * 3, t + step * 3 + 1, '8'),
    row(t + step * 3, t + step * 3 + 1, '9'),
  ];
  assert.deepEqual(
    closedPoints(rows.reverse(), symbol, t).map((p) => p.value.openInterest),
    [12, 0],
  );
});
test('projection has exact closed endpoints and does not fill a missing, late or foreign value', () => {
  const point = (end, openInterest) => ({
    subject: symbol,
    kind: 'period',
    start: end - step,
    end,
    availableAt: end,
    value: { openInterest },
  });
  const now = t + step * 4,
    previous = point(t, 20),
    latest = point(now, 22);
  const check = (rows) =>
    project('openInterest', { subject: symbol, asOf: now + 13, rows });
  assert.deepEqual(check([previous, latest]).values, {
    openInterest: 22,
    change1h: 2,
    changePct1h: 10,
  });
  for (const prev of [
    point(t - step, 20),
    { ...previous, subject: 'ETHUSDT' },
    { ...previous, availableAt: t + 1 },
  ]) {
    assert.equal(check([prev, latest]).values.change1h, null);
    assert.equal(check([prev, latest]).status, 'partial');
  }
  assert.equal(check([previous]).status, 'unavailable');
  assert.equal(check([point(t, 0), latest]).values.changePct1h, null);
});
test('absent file is a gap and network errors propagate. Invalid ranges fail before I/O', async () => {
  const [gap] = await run(q, async function* () {
    throw Error('Provider HTTP error 404');
  });
  assert.deepEqual(gap.coverage, []);
  await assert.rejects(
    run(q, async function* () {
      throw Error('Provider HTTP error 403');
    }),
    /403/,
  );
  for (const bad of [
    { from: t + 1 },
    { cursor: 'abc' },
    { subjects: ['BTCUSDC'] },
    { subjects: [symbol, symbol] },
    { maxRequests: 0 },
    { params: { key: 'x' } },
  ]) {
    let touched = false;
    await assert.rejects(
      run({ ...q, ...bad }, async function* () {
        touched = true;
      }),
    );
    assert.equal(touched, false);
  }
  assert.throws(() => archivePath('../BTCUSDT', t));
});
test('trade sides, sparse mark fields and reported liquidation side remain distinct', () => {
  const a = {
    symbol,
    event_time: t + 1,
    received_time: BigInt(t + 3) * 1000000n,
    trade_time: t + 1,
    price: '5',
    quantity: '4',
    is_buyer_maker: false,
    side: 'SELL',
  };
  const val = (stream) => closedPoints([a], symbol, t, stream)[0].value;
  assert.deepEqual(val('trades'), { buyNotional: 20, records: 1 });
  assert.deepEqual(val('liquidations'), { sellNotional: 20, records: 1 });
  const p = closedPoints(
    [
      { ...a, funding_rate: '-0.01' },
      { ...a, mark_price: '18' },
    ],
    symbol,
    t,
    'markPrice',
  )[0];
  assert.equal(p.value.markPrice, 18);
  assert.equal(p.value.fundingRate, -0.01);
});
