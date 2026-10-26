import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { gunzipSync } from 'node:zlib';
import { handleMounts, serveMount } from '../research-serve.js';

// Stored bytes of a zstd frame are opaque to the mount; any bytes prove "never recompressed".
const STORED = Buffer.from([0x28, 0xb5, 0x2f, 0xfd, 0x04, 0x58, 1, 2, 3, 4]);

interface Reply {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
}

function fixture() {
  const base = mkdtempSync(path.join(tmpdir(), 'research-serve-'));
  const root = path.join(base, 'root');
  const outside = path.join(base, 'outside');
  mkdirSync(path.join(root, 'events/b1/overlays'), { recursive: true });
  mkdirSync(path.join(root, 'sub'), { recursive: true });
  mkdirSync(outside);
  writeFileSync(path.join(root, 'events/b1/overlays/cross.json.zst'), STORED);
  writeFileSync(path.join(root, 'events/b1/chunk.ndjson.zst'), STORED);
  writeFileSync(path.join(root, 'events/b1/blob.bin.zst'), STORED);
  writeFileSync(path.join(root, 'current.json'), '{"a":1}\n'.repeat(200));
  writeFileSync(path.join(outside, 'secret.json'), '{"secret":true}\n');
  symlinkSync(path.join(outside, 'secret.json'), path.join(root, 'link.json'));
  symlinkSync(outside, path.join(root, 'sub/escape'));
  symlinkSync(
    path.join(root, 'current.json'),
    path.join(root, 'inside-link.json'),
  );
  return { base, root, outside };
}

async function withServer<T>(
  root: string,
  gzip: boolean,
  run: (
    request: (
      method: string,
      target: string,
      headers?: http.OutgoingHttpHeaders,
    ) => Promise<Reply>,
  ) => Promise<T>,
): Promise<T> {
  const server = http.createServer((request, response) => {
    handleMounts({ '/results': root }, request, response, { gzip }).then(
      (handled) => {
        if (!handled) {
          response.statusCode = 418;
          response.end();
        }
      },
      () => {
        response.statusCode = 500;
        response.end();
      },
    );
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as { port: number };
  const request = (
    method: string,
    target: string,
    headers: http.OutgoingHttpHeaders = {},
  ) =>
    new Promise<Reply>((resolve, reject) => {
      // http.request sends the target verbatim, so '..' reaches the server unnormalised.
      const req = http.request(
        { host: '127.0.0.1', port, method, path: target, headers },
        (reply) => {
          const chunks: Buffer[] = [];
          reply.on('data', (chunk) => chunks.push(chunk));
          reply.on('end', () =>
            resolve({
              status: reply.statusCode ?? 0,
              headers: reply.headers,
              body: Buffer.concat(chunks),
            }),
          );
        },
      );
      req.on('error', reject);
      req.end();
    });
  try {
    return await run(request);
  } finally {
    server.close();
    server.closeAllConnections();
  }
}

test('a .zst file is sent as its stored bytes with Content-Encoding: zstd', async () => {
  const { base, root } = fixture();
  try {
    await withServer(root, true, async (get) => {
      // Even when the client accepts gzip and the mount gzips plain files.
      const reply = await get(
        'GET',
        '/results/events/b1/overlays/cross.json.zst',
        {
          'accept-encoding': 'gzip, zstd',
        },
      );
      assert.equal(reply.status, 200);
      assert.equal(reply.headers['content-encoding'], 'zstd');
      assert.equal(reply.headers['content-type'], 'application/json');
      assert.equal(reply.headers['content-length'], String(STORED.length));
      assert.deepEqual(reply.body, STORED);
      const chunk = await get('GET', '/results/events/b1/chunk.ndjson.zst');
      assert.equal(chunk.headers['content-type'], 'application/x-ndjson');
      assert.equal(chunk.headers['content-encoding'], 'zstd');
      assert.deepEqual(chunk.body, STORED);
      const unknown = await get('GET', '/results/events/b1/blob.bin.zst');
      assert.equal(unknown.headers['content-type'], 'application/octet-stream');
      assert.equal(unknown.headers['content-encoding'], 'zstd');
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('HEAD returns the same headers and no body', async () => {
  const { base, root } = fixture();
  try {
    await withServer(root, false, async (get) => {
      const head = await get(
        'HEAD',
        '/results/events/b1/overlays/cross.json.zst',
      );
      assert.equal(head.status, 200);
      assert.equal(head.headers['content-encoding'], 'zstd');
      assert.equal(head.headers['content-length'], String(STORED.length));
      assert.equal(head.body.length, 0);
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('only GET and HEAD are served', async () => {
  const { base, root } = fixture();
  try {
    await withServer(root, false, async (get) => {
      for (const method of ['POST', 'PUT', 'DELETE', 'PATCH']) {
        const reply = await get(method, '/results/current.json');
        assert.equal(reply.status, 405, method);
        assert.equal(reply.headers.allow, 'GET, HEAD');
      }
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('a path cannot leave its root', async () => {
  const { base, root, outside } = fixture();
  try {
    await withServer(root, false, async (get) => {
      for (const target of [
        '/results/../outside/secret.json',
        '/results/%2e%2e/outside/secret.json',
        '/results/events/../../outside/secret.json',
        '/results//..//outside/secret.json',
        `/results/${encodeURIComponent(outside)}/secret.json`,
        '/results/%2e%2e%2foutside%2fsecret.json',
        '/results/a%00b.json',
        '/results/%ZZ',
      ]) {
        const reply = await get('GET', target);
        assert.ok(
          [400, 403, 404].includes(reply.status),
          `${target} -> ${reply.status}`,
        );
        assert.ok(!reply.body.includes('secret'), target);
      }
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('a symlink in any component is refused, and only regular files are served', async () => {
  const { base, root } = fixture();
  try {
    await withServer(root, false, async (get) => {
      // A file symlink to outside, a file symlink to inside, a symlinked directory.
      for (const target of [
        '/results/link.json',
        '/results/inside-link.json',
        '/results/sub/escape/secret.json',
      ]) {
        const reply = await get('GET', target);
        assert.equal(reply.status, 403, target);
        assert.ok(!reply.body.includes('secret'), target);
      }
      assert.equal((await get('GET', '/results/events/b1')).status, 404); // a directory
      assert.equal((await get('GET', '/results/missing.json')).status, 404);
      assert.equal((await get('GET', '/results/current.json')).status, 200);
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('a symlinked root location is followed once, the tree below it is not', async () => {
  const { base, root } = fixture();
  const alias = path.join(base, 'alias');
  symlinkSync(root, alias);
  try {
    await withServer(alias, false, async (get) => {
      assert.equal((await get('GET', '/results/current.json')).status, 200);
      assert.equal((await get('GET', '/results/link.json')).status, 403);
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('plain files are served as today, gzipped only when the mount is told to', async () => {
  const { base, root } = fixture();
  try {
    const plain = '{"a":1}\n'.repeat(200);
    await withServer(root, false, async (get) => {
      const reply = await get('GET', '/results/current.json', {
        'accept-encoding': 'gzip',
      });
      assert.equal(reply.headers['content-encoding'], undefined);
      assert.equal(reply.headers['content-type'], 'application/json');
      assert.equal(reply.body.toString(), plain);
    });
    await withServer(root, true, async (get) => {
      const reply = await get('GET', '/results/current.json', {
        'accept-encoding': 'gzip',
      });
      assert.equal(reply.headers['content-encoding'], 'gzip');
      assert.equal(gunzipSync(reply.body).toString(), plain);
      const none = await get('GET', '/results/current.json');
      assert.equal(none.headers['content-encoding'], undefined);
    });
  } finally {
    rmSync(base, { recursive: true });
  }
});

test('handleMounts leaves other paths to the caller and routes by prefix', async () => {
  const { base, root } = fixture();
  try {
    await withServer(root, false, async (get) => {
      assert.equal((await get('GET', '/elsewhere/current.json')).status, 418);
      assert.equal((await get('GET', '/resultsx/current.json')).status, 418);
    });
    assert.equal(typeof serveMount, 'function');
  } finally {
    rmSync(base, { recursive: true });
  }
});
