// Main-thread side of the series worker: one worker per open event.
import type { GridDocument, LogicalIdentity, RawTile } from './research-model';
import type { SeriesInput, TileKind } from './research-series-core';

export type WorkerRequest =
  | { id: number; op: 'open'; url: string; input: SeriesInput }
  | { id: number; op: 'tile'; kind: TileKind; minute: number };

export type WorkerResponse =
  | {
      id: number;
      ok: true;
      op: 'open';
      overview: GridDocument;
      tiles: number[];
    }
  | { id: number; ok: true; op: 'tile'; document: GridDocument | RawTile }
  | { id: number; ok: false; error: string };

/** The part of `Worker` the client uses, so tests can supply a fake. */
export interface WorkerLike {
  postMessage(message: WorkerRequest): void;
  terminate(): void;
  onmessage: ((event: { data: WorkerResponse }) => void) | null;
  onerror: ((event: { message?: string }) => void) | null;
}

export class SeriesClientError extends Error {}

export interface OpenedSeries {
  overview: GridDocument;
  tiles: number[];
}

let clients = 0;

export class SeriesClient {
  /** A stable identity for cache keys. */
  readonly id = ++clients;
  private next = 1;
  private pending = new Map<
    number,
    { resolve: (value: WorkerResponse) => void; reject: (e: Error) => void }
  >();
  private closed = false;

  constructor(private readonly worker: WorkerLike) {
    worker.onmessage = (event) => {
      const waiting = this.pending.get(event.data.id);
      if (!waiting) return;
      this.pending.delete(event.data.id);
      waiting.resolve(event.data);
    };
    worker.onerror = (event) => this.failAll(event.message ?? 'worker error');
  }

  private failAll(reason: string) {
    for (const waiting of this.pending.values())
      waiting.reject(new SeriesClientError(reason));
    this.pending.clear();
  }

  private request(
    build: (id: number) => WorkerRequest,
  ): Promise<WorkerResponse> {
    if (this.closed)
      return Promise.reject(new SeriesClientError('the series is closed'));
    const id = this.next++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.worker.postMessage(build(id));
    });
  }

  async open(url: string, input: SeriesInput): Promise<OpenedSeries> {
    const response = await this.request((id) => ({
      id,
      op: 'open',
      url,
      input,
    }));
    if (!response.ok) throw new SeriesClientError(response.error);
    if (response.op !== 'open')
      throw new SeriesClientError('unexpected worker reply');
    return { overview: response.overview, tiles: response.tiles };
  }

  async tile(kind: TileKind, minute: number): Promise<GridDocument | RawTile> {
    const response = await this.request((id) => ({
      id,
      op: 'tile',
      kind,
      minute,
    }));
    if (!response.ok) throw new SeriesClientError(response.error);
    if (response.op !== 'tile')
      throw new SeriesClientError('unexpected worker reply');
    return response.document;
  }

  dispose() {
    this.closed = true;
    this.failAll('the series is closed');
    this.worker.terminate();
  }
}

export type { LogicalIdentity };
