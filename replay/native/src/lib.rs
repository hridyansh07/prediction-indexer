//! A cut file is a compact, rebuildable copy of one event file, kept on the machine that replays it.
//! It is never evidence: the event file stays the source, and `replay/cut_file.py` falls back to it.
#![cfg_attr(not(feature = "python"), allow(dead_code))]
pub mod book;
pub mod codec;
pub mod convert;
pub mod model;
#[cfg(feature = "python")]
mod python;
pub mod reader;
