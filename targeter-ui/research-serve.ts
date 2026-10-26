// Read-only static mount for the research site (RESEARCH_EVENT_SHOWCASE_V1 §4).
//
// One implementation shared by the Vite dev plugin and the e2e server:
//   /corpus  serves RESEARCH_CORPUS_DIR   (the replay.research build output)
//   /results serves RESEARCH_RESULTS_DIR  (the corpus results root)
//   /aggregates serves RESEARCH_AGGREGATES_DIR (the replay.research.aggregate output)
//
// GET and HEAD only. A path must stay inside its root, resolve to a regular file,
// and have no symlink in any component below the root. A `*.zst` file is sent as
// its stored bytes with `Content-Encoding: zstd` (the browser decodes it natively);
// it is never gzipped or recompressed. Every other file is served plain, or
// gzipped when the caller opts in and the client accepts it.
import { createReadStream } from 'node:fs';
import { lstat, readFile, realpath } from 'node:fs/promises';
import type { IncomingMessage, ServerResponse } from 'node:http';
import path from 'node:path';
import { gzipSync } from 'node:zlib';

export interface MountOptions {
  /** Gzip compressible non-zst files for clients that accept it (the e2e does). */
  gzip?: boolean;
}

const TYPES: Record<string, string> = {
  '.json': 'application/json',
  '.ndjson': 'application/x-ndjson',
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.md': 'text/markdown; charset=utf-8',
  '.wasm': 'application/wasm',
};

export function contentTypeOf(file: string): string {
  return TYPES[path.extname(file).toLowerCase()] ?? 'application/octet-stream';
}

/** `.json.zst` is JSON, `.ndjson.zst` is NDJSON: the type comes from the inner extension. */
export function isZstd(file: string): boolean {
  return file.toLowerCase().endsWith('.zst');
}

export function storedContentType(file: string): string {
  return isZstd(file)
    ? contentTypeOf(file.slice(0, -'.zst'.length))
    : contentTypeOf(file);
}

export type Resolved =
  | { ok: true; file: string; size: number }
  | { ok: false; status: 400 | 403 | 404 };

/**
 * Resolve the URL path ``relative`` below ``root``. The root is canonicalised
 * once (its own location may be a symlinked mount point); every component below
 * it is then lstat-ed, so a symlink anywhere inside the served tree is refused.
 */
export async function resolveInside(
  root: string,
  relative: string,
): Promise<Resolved> {
  let decoded: string;
  try {
    decoded = decodeURIComponent(relative.split(/[?#]/)[0]);
  } catch {
    return { ok: false, status: 400 };
  }
  if (decoded.includes('\0') || decoded.includes('\\'))
    return { ok: false, status: 400 };
  const parts = decoded.split('/').filter((part) => part !== '');
  if (parts.some((part) => part === '..' || part === '.'))
    return { ok: false, status: 403 };
  let base: string;
  try {
    base = await realpath(root);
  } catch {
    return { ok: false, status: 404 };
  }
  let current = base;
  let info: Awaited<ReturnType<typeof lstat>> | null = null;
  for (const part of parts) {
    current = path.join(current, part);
    try {
      info = await lstat(current);
    } catch {
      return { ok: false, status: 404 };
    }
    if (info.isSymbolicLink()) return { ok: false, status: 403 };
  }
  if (!info || !info.isFile()) return { ok: false, status: 404 };
  if (current !== base && !current.startsWith(base + path.sep))
    return { ok: false, status: 403 };
  return { ok: true, file: current, size: info.size };
}

function finish(response: ServerResponse, status: number, allow?: string) {
  response.statusCode = status;
  if (allow) response.setHeader('Allow', allow);
  response.end();
}

/** Send one resolved regular file. */
export async function sendFile(
  request: IncomingMessage,
  response: ServerResponse,
  file: string,
  size: number,
  options: MountOptions = {},
): Promise<void> {
  const head = request.method === 'HEAD';
  response.setHeader('Cache-Control', 'no-cache');
  if (isZstd(file)) {
    // The stored bytes, as is. The browser decodes them; nothing here re-encodes.
    response.setHeader('Content-Type', storedContentType(file));
    response.setHeader('Content-Encoding', 'zstd');
    response.setHeader('Vary', 'Accept-Encoding');
    response.setHeader('Content-Length', String(size));
    if (head) return void response.end();
    createReadStream(file).pipe(response);
    return;
  }
  const type = contentTypeOf(file);
  response.setHeader('Content-Type', type);
  const compressible = /json|javascript|css|html|svg|markdown/.test(type);
  if (
    options.gzip &&
    compressible &&
    /\bgzip\b/.test(String(request.headers['accept-encoding'] ?? ''))
  ) {
    const body = gzipSync(await readFile(file), { level: 6 });
    response.setHeader('Content-Encoding', 'gzip');
    response.setHeader('Vary', 'Accept-Encoding');
    response.setHeader('Content-Length', String(body.length));
    return void response.end(head ? undefined : body);
  }
  response.setHeader('Content-Length', String(size));
  if (head) return void response.end();
  createReadStream(file).pipe(response);
}

/** Serve ``urlPath`` (relative to the mount) from ``root``; always ends the response. */
export async function serveMount(
  root: string,
  urlPath: string,
  request: IncomingMessage,
  response: ServerResponse,
  options: MountOptions = {},
): Promise<void> {
  if (request.method !== 'GET' && request.method !== 'HEAD')
    return finish(response, 405, 'GET, HEAD');
  const resolved = await resolveInside(root, urlPath);
  if (!resolved.ok) return finish(response, resolved.status);
  await sendFile(request, response, resolved.file, resolved.size, options);
}

export interface Mounts {
  '/corpus'?: string;
  '/results'?: string;
  '/aggregates'?: string;
}

/** The mounts configured by RESEARCH_CORPUS_DIR, RESEARCH_RESULTS_DIR and RESEARCH_AGGREGATES_DIR. */
export function mountsFromEnv(env: NodeJS.ProcessEnv = process.env): Mounts {
  const mounts: Mounts = {};
  if (env.RESEARCH_CORPUS_DIR)
    mounts['/corpus'] = path.resolve(env.RESEARCH_CORPUS_DIR);
  if (env.RESEARCH_RESULTS_DIR)
    mounts['/results'] = path.resolve(env.RESEARCH_RESULTS_DIR);
  if (env.RESEARCH_AGGREGATES_DIR)
    mounts['/aggregates'] = path.resolve(env.RESEARCH_AGGREGATES_DIR);
  return mounts;
}

/**
 * Handle ``request`` when its path is under a configured mount; resolves true if
 * it did (the response is ended), false to let the caller continue.
 */
export async function handleMounts(
  mounts: Mounts,
  request: IncomingMessage,
  response: ServerResponse,
  options: MountOptions = {},
): Promise<boolean> {
  const url = request.url ?? '/';
  for (const [prefix, root] of Object.entries(mounts)) {
    if (!root) continue;
    if (
      url === prefix ||
      url.startsWith(prefix + '/') ||
      url.startsWith(prefix + '?')
    ) {
      await serveMount(
        root,
        url.slice(prefix.length),
        request,
        response,
        options,
      );
      return true;
    }
  }
  return false;
}
