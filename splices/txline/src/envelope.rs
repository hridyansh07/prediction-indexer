//! The v2 capture envelope, in the field order and byte spelling of
//! `splices/common/envelope.py`.

use serde::Serialize;

#[derive(Serialize)]
pub struct Cursor {
    pub r#type: &'static str,
    pub counter: u64,
}

#[derive(Serialize)]
pub struct Envelope<'a> {
    pub envelope_version: u64,
    pub delivery_index: u64,
    pub record_id: String,
    pub visible_ns: u64,
    pub monotonic_ns: u64,
    pub venue: &'a str,
    pub stream: &'a str,
    pub connection_epoch: &'a str,
    pub local_counter: u64,
    pub source_cursor: Option<Cursor>,
    pub kind: &'a str,
    pub raw_payload: &'a str,
}

impl Envelope<'_> {
    pub fn line(&self) -> Vec<u8> {
        let mut line = serde_json::to_vec(self).expect("an envelope is always serializable");
        line.push(b'\n');
        line
    }
}
