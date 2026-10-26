//! Price series for the research event terminal: the overview and the zoom tiles
//! of a profile's `transitions` stream, byte-identical to `replay/research/series.py`.
//!
//! The core (`series`, `json`) is plain Rust and tested natively. The browser gets a
//! thin `wasm-bindgen` class, `Series`. There is no zstd decoder here: the browser
//! decodes `Content-Encoding: zstd` and hands over decoded NDJSON in chunks.

pub mod json;
pub mod series;

pub use series::{Config, Identity, SeriesBuilder, SeriesError, TileKind};

#[cfg(target_family = "wasm")]
mod wasm {
    use super::*;
    use wasm_bindgen::prelude::*;

    fn js(e: SeriesError) -> JsError {
        JsError::new(&e.0)
    }

    /// One pass over the decoded transitions stream.
    ///
    /// ```js
    /// const series = new Series(JSON.stringify({ books, scopes, series_config, identity }));
    /// series.push(chunk);                 // Uint8Array, any number of times
    /// const overview = series.finish();   // Uint8Array: verifies the identity first
    /// const minutes = series.tiles();     // Uint32Array of tile start minutes
    /// const tile = series.tile("1s", 0);  // or "raw"; Uint8Array
    /// ```
    /// Each method throws an `Error` on a failed check; after one, the object is spent.
    #[wasm_bindgen]
    pub struct Series {
        inner: SeriesBuilder,
    }

    #[wasm_bindgen]
    impl Series {
        #[wasm_bindgen(constructor)]
        pub fn new(config: &str) -> Result<Series, JsError> {
            let config = Config::from_json(config.as_bytes()).map_err(js)?;
            Ok(Series {
                inner: SeriesBuilder::new(config).map_err(js)?,
            })
        }

        pub fn push(&mut self, chunk: &[u8]) -> Result<(), JsError> {
            self.inner.push(chunk).map_err(js)
        }

        pub fn finish(&mut self) -> Result<Vec<u8>, JsError> {
            self.inner.finish().map_err(js)
        }

        pub fn tiles(&self) -> Vec<u32> {
            self.inner.tiles().into_iter().map(|m| m as u32).collect()
        }

        pub fn tile(&self, kind: &str, minute: u32) -> Result<Vec<u8>, JsError> {
            let kind = TileKind::parse(kind).map_err(js)?;
            self.inner.tile(kind, minute as u64).map_err(js)
        }
    }
}
