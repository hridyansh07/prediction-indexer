//! Records TxLINE's scores and odds streams, byte for byte, with our receive time.
//!
//! Two connections fill each lane and each message is written once. The tape is the
//! one every other splice writes (`splices/README.md`): v2 envelopes in UTC-aligned
//! segments committed by a seal. Nothing here reads what a message means.

pub mod clock;
pub mod envelope;
pub mod http;
pub mod lane;
pub mod recorder;
pub mod segment;
pub mod sse;
pub mod writer;
