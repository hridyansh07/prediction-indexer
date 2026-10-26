import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';
import { handleMounts, mountsFromEnv } from './research-serve';

const HERE = path.dirname(fileURLToPath(import.meta.url));

// Local research: RESEARCH_CORPUS_DIR (the build output) is served read-only at
// /corpus, RESEARCH_RESULTS_DIR (the corpus results root) at /results and
// RESEARCH_AGGREGATES_DIR (the aggregate output) at /aggregates, so
// /research works offline. The mount logic is shared with the e2e server.
function researchMounts(): Plugin {
  return {
    name: 'research-mounts',
    apply: 'serve',
    configureServer(server) {
      const mounts = mountsFromEnv();
      if (Object.keys(mounts).length === 0) return;
      server.middlewares.use((request, response, next) => {
        handleMounts(mounts, request, response).then(
          (handled) => (handled ? undefined : next()),
          next,
        );
      });
    },
  };
}

export default defineConfig({
  plugins: [react(), researchMounts()],
  resolve: {
    // The wasm-bindgen output of `yarn build:wasm` (wasm/research-series/pkg).
    alias: { '@research-series': path.join(HERE, 'wasm/research-series') },
  },
  // The research worker imports the wasm glue as an ES module.
  worker: { format: 'es' },
});
