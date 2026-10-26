// The price series loader around the WASM module (RESEARCH_EVENT_SHOWCASE_V1 §5, §6.3).
//
// Pure TypeScript with the module injected, so it runs in the worker and under
// node:test with a mock. The module verifies the transitions stream's logical
// identity and the rows while it consumes them; any failure rejects with a
// SeriesLoadError and nothing is returned for drawing.
import type { GridDocument, LogicalIdentity, RawTile } from './research-model';

/** What `wasm-bindgen` exposes as `Series` (see wasm/research-series). */
export interface SeriesHandle {
  push(chunk: Uint8Array): void;
  finish(): Uint8Array;
  tiles(): ArrayLike<number>;
  tile(kind: string, minute: number): Uint8Array;
  free?(): void;
}

export type SeriesFactory = (configJson: string) => SeriesHandle;

export interface SeriesInput {
  books: unknown[];
  scopes: unknown[];
  series_config: { max_buckets: number; tile_minutes: number };
  identity: LogicalIdentity;
}

export class SeriesLoadError extends Error {}

const decoder = new TextDecoder();
const message = (error: unknown) =>
  error instanceof Error ? error.message : String(error);

function parse<T>(bytes: Uint8Array): T {
  return JSON.parse(decoder.decode(bytes)) as T;
}

export type TileKind = '1s' | 'raw';

/** A finished series: serves tiles from the columns the module kept. */
export class SeriesSession {
  private handle: SeriesHandle | null;

  constructor(handle: SeriesHandle) {
    this.handle = handle;
  }

  tile(kind: TileKind, minute: number): GridDocument | RawTile {
    if (!this.handle) throw new SeriesLoadError('the series is closed');
    try {
      return parse(this.handle.tile(kind, minute));
    } catch (error) {
      throw new SeriesLoadError(`tile ${kind} ${minute}: ${message(error)}`);
    }
  }

  dispose(): void {
    this.handle?.free?.();
    this.handle = null;
  }
}

export interface LoadedSeries {
  overview: GridDocument;
  /** Tile start minutes the module built. */
  tiles: number[];
  session: SeriesSession;
}

/**
 * Stream ``body`` through the module in one pass, then take the overview. Rejects
 * with a SeriesLoadError on any failure (a stream error, an identity mismatch, an
 * invalid row), releasing the module's memory.
 */
export async function loadSeries(
  create: SeriesFactory,
  input: SeriesInput,
  body: ReadableStream<Uint8Array>,
): Promise<LoadedSeries> {
  let handle: SeriesHandle | null = null;
  try {
    handle = create(JSON.stringify(input));
    const reader = body.getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value.byteLength > 0) handle.push(value);
    }
    const overview = parse<GridDocument>(handle.finish());
    const tiles = Array.from(handle.tiles());
    return { overview, tiles, session: new SeriesSession(handle) };
  } catch (error) {
    handle?.free?.();
    throw new SeriesLoadError(`transitions: ${message(error)}`);
  }
}
