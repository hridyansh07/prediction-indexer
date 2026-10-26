// Web Worker: loads the research-series WASM module, streams an event's committed
// transitions file through it, and serves the zoom tiles on request.
import init, { Series } from '@research-series/pkg/research_series.js';
import wasmUrl from '@research-series/pkg/research_series_bg.wasm?url';
import {
  loadSeries,
  type SeriesSession,
  type SeriesInput,
} from './research-series-core';
import type { WorkerRequest, WorkerResponse } from './research-series-client';

const scope = self as unknown as {
  onmessage: ((event: MessageEvent<WorkerRequest>) => void) | null;
  postMessage(message: WorkerResponse): void;
};

let ready: Promise<unknown> | null = null;
let session: SeriesSession | null = null;

async function open(url: string, input: SeriesInput) {
  ready ??= init({ module_or_path: wasmUrl });
  try {
    await ready;
  } catch (error) {
    ready = null; // a failed module load may be retried
    throw error;
  }
  const response = await fetch(url, { credentials: 'omit' });
  if (!response.ok || !response.body)
    throw new Error(`${url}: HTTP ${response.status}`);
  session?.dispose();
  session = null;
  const loaded = await loadSeries(
    (config) => new Series(config),
    input,
    response.body,
  );
  session = loaded.session;
  return { overview: loaded.overview, tiles: loaded.tiles };
}

scope.onmessage = async (event) => {
  const request = event.data;
  try {
    if (request.op === 'open') {
      const { overview, tiles } = await open(request.url, request.input);
      scope.postMessage({
        id: request.id,
        ok: true,
        op: 'open',
        overview,
        tiles,
      });
    } else {
      if (!session) throw new Error('no series is open');
      const document = session.tile(request.kind, request.minute);
      scope.postMessage({ id: request.id, ok: true, op: 'tile', document });
    }
  } catch (error) {
    scope.postMessage({
      id: request.id,
      ok: false,
      error: error instanceof Error ? error.message : String(error),
    });
  }
};
