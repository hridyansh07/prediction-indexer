// Loading research files: every byte is checked against its manifest before use (spec §5.1).
import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  parsePackManifest,
  resolveCorpusBase,
  resolveResultsBase,
  verifyIdentity,
  verifyLogical,
  type AvailabilityDocument,
  type CorpusManifest,
  type CurrentPointer,
  type GameDocument,
  type GridDocument,
  type Identity,
  type OverlayDocument,
  type PackManifest,
  type RawTile,
} from './research-model';
import { SeriesClient, type WorkerLike } from './research-series-client';
import { parseProbeChunk, type ProbeRecord } from './research-probes';

export const CORPUS_BASE = resolveCorpusBase(
  import.meta.env.VITE_CORPUS_BASE_URL as string | undefined,
  import.meta.env.DEV,
);
export const RESULTS_BASE = resolveResultsBase(
  import.meta.env.VITE_RESULTS_BASE_URL as string | undefined,
  import.meta.env.DEV,
);
const IMMUTABLE = Number.POSITIVE_INFINITY;
const decoder = new TextDecoder();

export class CorpusUnavailable extends Error {}

async function fetchBytes(path: string): Promise<Uint8Array> {
  if (!CORPUS_BASE)
    throw new CorpusUnavailable(
      'VITE_CORPUS_BASE_URL is not configured for this build.',
    );
  const response = await fetch(`${CORPUS_BASE}/${path}`, {
    credentials: 'omit',
  });
  if (!response.ok)
    throw new CorpusUnavailable(`${path}: HTTP ${response.status}`);
  return new Uint8Array(await response.arrayBuffer());
}

/** Fetch ``path`` and refuse it unless its bytes match ``identity``. */
export async function fetchVerified(
  path: string,
  identity: Identity,
): Promise<Uint8Array> {
  const bytes = await fetchBytes(path);
  await verifyIdentity(bytes, identity, path);
  return bytes;
}

function parse<T>(bytes: Uint8Array): T {
  return JSON.parse(decoder.decode(bytes)) as T;
}

export interface Corpus {
  pointer: CurrentPointer;
  manifest: CorpusManifest;
}

export async function loadCorpus(): Promise<Corpus> {
  // current.json is the one mutable file and the root of the identity chain.
  const pointer = parse<CurrentPointer>(
    await fetchBytes(`current.json?t=${Date.now()}`),
  );
  const manifest = parse<CorpusManifest>(
    await fetchVerified(pointer.manifest_key, {
      sha256: pointer.manifest_sha256,
      byte_length: pointer.manifest_byte_length,
    }),
  );
  return { pointer, manifest };
}

export function corpusFile(corpus: Corpus, name: string): Promise<Uint8Array> {
  const identity = corpus.manifest.files[name];
  if (!identity)
    throw new CorpusUnavailable(
      `${name} is not in corpus version ${corpus.pointer.version}`,
    );
  return fetchVerified(`${corpus.pointer.version}/${name}`, identity);
}

export async function loadPack(
  corpus: Corpus,
  bundleId: string,
): Promise<PackManifest> {
  const entry = corpus.manifest.events[bundleId];
  if (!entry)
    throw new CorpusUnavailable(
      `No research pack for ${bundleId} in version ${corpus.pointer.version}`,
    );
  return parsePackManifest(
    parse<unknown>(
      await fetchVerified(`${corpus.pointer.version}/${entry.pack}`, entry),
    ),
  );
}

/**
 * A pack file's bytes as the browser receives them. A `.zst` file is decoded by the
 * browser (Content-Encoding: zstd), so the bytes are checked against the manifest's
 * logical identity: length, SHA-256 and record count.
 */
export async function packBytes(
  corpus: Corpus,
  pack: PackManifest,
  name: string,
): Promise<Uint8Array> {
  const entry = pack.files[name];
  if (!entry)
    throw new CorpusUnavailable(
      `${name} is not in the pack for ${pack.bundle_id}`,
    );
  const path = `events/${pack.bundle_id}/${name}`;
  const bytes = await fetchBytes(`${corpus.pointer.version}/${path}`);
  await verifyLogical(bytes, entry.logical, path);
  return bytes;
}

export async function packFile<T>(
  corpus: Corpus,
  pack: PackManifest,
  name: string,
): Promise<T> {
  return parse<T>(await packBytes(corpus, pack, name));
}

/** An episode's probe rows: its chunk is fetched and verified, then indexed by episode id. */
export async function probeChunk(
  corpus: Corpus,
  pack: PackManifest,
  chunk: string,
): Promise<Map<string, ProbeRecord[]>> {
  return parseProbeChunk(await packBytes(corpus, pack, chunk));
}

export const researchKeys = {
  corpus: ['research', 'corpus'] as const,
  pack: (version: string, bundle: string) =>
    ['research', version, bundle, 'manifest'] as const,
  file: (version: string, bundle: string, name: string) =>
    ['research', version, bundle, name] as const,
};

export function useProbeChunk(
  corpus: Corpus | undefined,
  pack: PackManifest | undefined,
  chunk: string | null,
) {
  return useQuery({
    queryKey: researchKeys.file(
      corpus?.pointer.version ?? '',
      pack?.bundle_id ?? '',
      chunk ?? '',
    ),
    queryFn: () => probeChunk(corpus!, pack!, chunk!),
    enabled: corpus !== undefined && pack !== undefined && chunk !== null,
    staleTime: IMMUTABLE,
    gcTime: 10 * 60_000,
    retry: false,
  });
}

export function useCorpus() {
  return useQuery({
    queryKey: researchKeys.corpus,
    queryFn: loadCorpus,
    staleTime: 60_000,
    retry: false,
  });
}

export function usePack(corpus: Corpus | undefined, bundleId: string) {
  return useQuery({
    queryKey: researchKeys.pack(corpus?.pointer.version ?? '', bundleId),
    queryFn: () => loadPack(corpus!, bundleId),
    enabled: corpus !== undefined,
    staleTime: IMMUTABLE,
    retry: false,
  });
}

export function usePackFile<T>(
  corpus: Corpus | undefined,
  pack: PackManifest | undefined,
  name: string | null,
) {
  return useQuery({
    queryKey: researchKeys.file(
      corpus?.pointer.version ?? '',
      pack?.bundle_id ?? '',
      name ?? '',
    ),
    queryFn: () => packFile<T>(corpus!, pack!, name!),
    enabled: corpus !== undefined && pack !== undefined && name !== null,
    staleTime: IMMUTABLE,
    gcTime: 10 * 60_000,
    retry: false,
  });
}

export type {
  AvailabilityDocument,
  GameDocument,
  GridDocument,
  OverlayDocument,
  RawTile,
};

export type SeriesState =
  | { status: 'loading' }
  | { status: 'error'; error: Error }
  | {
      status: 'ready';
      client: SeriesClient;
      overview: GridDocument;
      tiles: number[];
    };

/**
 * The event's price series: a worker streams the committed transitions file
 * (Content-Encoding: zstd) through the WASM module, which verifies its logical
 * identity. Nothing is drawn unless that check passes.
 */
export function useSeries(pack: PackManifest): SeriesState {
  const [state, setState] = useState<SeriesState>({ status: 'loading' });
  useEffect(() => {
    if (!RESULTS_BASE) {
      setState({
        status: 'error',
        error: new CorpusUnavailable(
          'VITE_RESULTS_BASE_URL is not configured for this build.',
        ),
      });
      return;
    }
    setState({ status: 'loading' });
    const worker = new Worker(
      new URL('./research-series.worker.ts', import.meta.url),
      { type: 'module' },
    );
    const client = new SeriesClient(worker as unknown as WorkerLike);
    let live = true;
    client
      .open(`${RESULTS_BASE}/${pack.transitions.path}`, {
        books: pack.books,
        scopes: pack.scopes,
        series_config: pack.series_config,
        identity: pack.transitions.logical,
      })
      .then(
        ({ overview, tiles }) =>
          live && setState({ status: 'ready', client, overview, tiles }),
        (error: Error) => live && setState({ status: 'error', error }),
      );
    return () => {
      live = false;
      client.dispose();
    };
  }, [pack]);
  return state;
}
