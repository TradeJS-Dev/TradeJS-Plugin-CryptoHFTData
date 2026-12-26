import { createHash } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import type { AiFeaturePrimitive } from '@tradejs/types';
import {
  archivePath,
  columns,
  decodeHour,
  hour,
  limit,
  step,
  type Stream,
} from './archive';
export {
  archivePath,
  closedPoints,
  decodeHour,
  type Stream,
  type Point,
} from './archive';

// The provider API ships in the host. Keep the public peer compatible with
// stable 3.1.30, which does not yet export those interfaces.
type Params = Readonly<Record<string, AiFeaturePrimitive>>;
export type Request = {
  from: number;
  to: number;
  subjects: readonly string[];
  signal: AbortSignal;
  maxRequests: number;
  cursor: string | null;
  params: Params;
};
export type IO = {
  read(q: {
    resource: string;
    query: Readonly<Record<string, string>>;
  }): AsyncIterable<Uint8Array>;
};
export type Reader = {
  subject: string;
  asOf: number;
  rows: readonly {
    subject: string;
    kind: string;
    start?: number;
    end?: number;
    availableAt: number;
    value: Params;
  }[];
};
type Field = {
  scope: 'target';
  unit: string;
  description: string;
  ai: false;
  nullable: true;
};
const field = (unit: string, description: string): Field => ({
  unit,
  description,
  scope: 'target',
  nullable: true,
  ai: false,
});
const notionals = (side: string) => ({
  records: field('count', 'Number of observed records'),
  buyNotional: field(
    'USDT',
    'Reported price times quantity on the buy side, ' + side,
  ),
  sellNotional: field(
    'USDT',
    'Reported price times quantity on the sell side, ' + side,
  ),
});
const fields: Record<Stream, Record<string, Field>> = {
  openInterest: {
    openInterest: field('base', 'Last observed quantity in the base asset'),
    change1h: field('base', 'Quantity less quantity one hour earlier'),
    changePct1h: field('percent', 'Percentage change from one hour earlier'),
  },
  markPrice: {
    markPrice: field('USDT', 'Last observed mark price'),
    indexPrice: field('USDT', 'Last observed index price'),
    fundingRate: field('fraction', 'Indicative funding rate, not a payment'),
  },
  ticker: {
    lastPrice: field('USDT', 'Last ticker price'),
    quoteVolume: field('USDT', 'Rolling ticker quote volume'),
    baseVolume: field('base', 'Rolling ticker base volume'),
  },
  trades: notionals('aggressor'),
  liquidations: notionals('reported liquidation event'),
};
function parseParams(raw: unknown) {
  if (
    !raw ||
    typeof raw !== 'object' ||
    Array.isArray(raw) ||
    Object.keys(raw).length
  )
    throw Error('Use an empty parameter object');
  return {};
}
async function* collect(stream: Stream, q: Request, io: IO) {
  parseParams(q.params);
  const { from, to, subjects, signal } = q;
  if (
    q.cursor !== null ||
    ![from, to].every(
      (t) => Number.isSafeInteger(t) && t >= 0 && t % step === 0,
    ) ||
    to <= from ||
    to > Date.now() ||
    !subjects.length ||
    subjects.length !== new Set(subjects).size
  )
    throw Error('Expected distinct subjects and a completed 15-minute range');
  const first = Math.floor(from / hour) * hour;
  for (const s of subjects) archivePath(s, first, stream);
  const count = Math.ceil((to - first) / hour) * subjects.length;
  if (
    !Number.isSafeInteger(q.maxRequests) ||
    count > q.maxRequests ||
    count > 240
  )
    throw Error(
      'Split the range or increase maxRequests (up to 240 files per job)',
    );
  let index = 0;
  for (const symbol of subjects)
    for (let t = first; t < to; t += hour) {
      signal.throwIfAborted();
      if (index) await wait(1100, undefined, { signal });
      const name = archivePath(symbol, t, stream);
      const chunks: Uint8Array[] = [];
      let size = 0;
      try {
        for await (const chunk of io.read({
          resource: 'hour',
          query: { file: name },
        })) {
          signal.throwIfAborted();
          size += chunk.byteLength;
          if (size > limit) throw Error('Hour exceeds 16 MiB');
          chunks.push(chunk);
        }
      } catch (error) {
        if (!(
          error instanceof Error && error.message === 'Provider HTTP error 404'
        ))
          throw error;
        chunks.length = 0;
      }
      const bytes = Buffer.concat(chunks);
      const proof =
        name + '#sha256=' + createHash('sha256').update(bytes).digest('hex');
      const decoded = chunks.length
        ? await decodeHour(bytes, symbol, t, stream)
        : [];
      const rows = decoded
        .filter((p) => p.start >= from && p.end <= to)
        .map((p) => ({
          ...p,
          subject: symbol,
          key: symbol + ':' + p.start,
          kind: 'period' as const,
          publishedAt: null,
          availableAt: p.end,
          provenance: 'verified' as const,
          proof,
        }));
      const coverage = rows.map(
        ({ subject, start, end, availableAt, provenance, proof }) => ({
          subject,
          from: start,
          to: end,
          availableAt,
          provenance,
          proof,
        }),
      );
      const complete = ++index === count;
      yield {
        rows,
        coverage,
        complete,
        cursor: complete ? null : String(index),
      };
    }
}

export function project(stream: Stream, reader: Reader) {
  const periodEnd = Math.floor(reader.asOf / step) * step;
  const point = (edge: number) =>
    reader.rows.find(
      (r) =>
        r.subject === reader.subject &&
        r.kind === 'period' &&
        r.start === edge - step &&
        r.end === edge &&
        r.availableAt <= edge,
    )?.value;
  const latest = point(periodEnd);
  const values: Record<string, number | null> = {};
  const missing: Record<string, string> = {};
  for (const key of Object.keys(fields[stream])) {
    const v = latest?.[key];
    values[key] = typeof v === 'number' && Number.isFinite(v) ? v : null;
  }
  if (stream === 'openInterest') {
    const now = values.openInterest,
      prev = point(periodEnd - hour)?.openInterest;
    if (
      typeof now === 'number' &&
      typeof prev === 'number' &&
      Number.isFinite(prev) &&
      prev >= 0
    ) {
      values.change1h = now - prev;
      if (prev > 0) values.changePct1h = (100 * (now - prev)) / prev;
    }
  }
  for (const [key, val] of Object.entries(values))
    if (val === null)
      missing[key] = 'No usable observation at the required boundary';
  return {
    periodEnd,
    values,
    missing,
    ...(!latest
      ? { status: 'unavailable' as const }
      : Object.keys(missing).length
        ? { status: 'partial' as const }
        : {}),
  };
}
function dataset(stream: Stream) {
  return {
    id: 'cryptohftdata.' + stream,
    kind: 'features' as const,
    apiVersion: 1,
    schemaVersion: 1,
    projectionVersion: 1,
    subject: { kind: 'symbol' as const },
    lookbackMs: hour + step * 2,
    maxAgeMs: step,
    discrete: true as const,
    observeOnly: true,
    fields: fields[stream],
    resources: { hour: { url: 'https://api.cryptohftdata.com/v1/download' } },
    parseParams,
    collect: (q: Request, io: IO) => collect(stream, q, io),
    project: (reader: Reader) => project(stream, reader),
  };
}
export const dataProviderEntries = [
  {
    id: 'cryptohftdata',
    apiVersion: 1 as const,
    datasets: (Object.keys(columns) as Stream[]).map(dataset),
  },
];
