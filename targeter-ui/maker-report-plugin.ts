import { createReadStream, realpathSync, statSync } from 'node:fs';
import type { ServerResponse } from 'node:http';
import { join, sep } from 'node:path';
import type { Connect, Plugin } from 'vite';

/** The file a request names inside `root`, or null. Links out of `root` do not count. */
export function reportFile(root: string, url: string): string | null {
  const name = url.split('?')[0].slice(1);
  if (!/^(?:[\w.-]+\/)*[\w.-]+\.json$/.test(name)) return null;
  try {
    const base = realpathSync(root);
    const file = realpathSync(join(base, name));
    return file.startsWith(base + sep) && statSync(file).isFile() ? file : null;
  } catch {
    return null;
  }
}

/**
 * Serve one local maker report, read only, at /maker-report. It runs only in the
 * local servers. A build never sees the directory, so results cannot be published
 * with the site.
 */
export function makerReport(root: string | undefined): Plugin {
  const serve = (
    request: Connect.IncomingMessage,
    response: ServerResponse,
  ) => {
    const file = root ? reportFile(root, request.url ?? '') : null;
    response.setHeader('Cache-Control', 'no-store');
    if (!file || !['GET', 'HEAD'].includes(request.method ?? '')) {
      response.statusCode = 404;
      response.end();
      return;
    }
    response.setHeader('Content-Type', 'application/json');
    response.setHeader('Content-Length', statSync(file).size);
    if (request.method === 'HEAD') response.end();
    else createReadStream(file).pipe(response);
  };
  const install = (server: { middlewares: Connect.Server }) => {
    server.middlewares.use('/maker-report', serve);
  };
  return {
    name: 'maker-report',
    configureServer: install,
    configurePreviewServer: install,
  };
}
