// The wasm-bindgen output of `yarn build:wasm`, aliased by vite.config.ts as
// @research-series. Declared here so the client type-checks without a wasm build.
declare module '@research-series/pkg/research_series.js' {
  export default function init(options: {
    module_or_path: string | URL | Request | Response | WebAssembly.Module;
  }): Promise<unknown>;
  export class Series {
    constructor(config: string);
    push(chunk: Uint8Array): void;
    finish(): Uint8Array;
    tiles(): Uint32Array;
    tile(kind: string, minute: number): Uint8Array;
    free(): void;
  }
}
