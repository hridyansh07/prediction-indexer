//! Server-Sent Events framing: bytes in, whole events out, contents untouched.

use serde_json::value::RawValue;

/// An event larger than this is a broken stream, not a message.
const MAX_EVENT_BYTES: usize = 64 << 20;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Event {
    pub id: Option<String>,
    pub event: Option<String>,
    pub data: Option<String>,
    pub comment: Option<String>,
    /// Bytes that were not UTF-8 were replaced.
    pub damaged: bool,
}

#[derive(Default)]
pub struct Parser {
    line: Vec<u8>,
    after_return: bool,
    event: Event,
    size: usize,
}

impl Parser {
    /// Feeds one network chunk. An event ends at its empty line, wherever chunks are cut.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<Event>, String> {
        let mut events = Vec::new();
        for &byte in bytes {
            let after_return = std::mem::take(&mut self.after_return);
            match byte {
                b'\n' if after_return => {}
                b'\n' | b'\r' => {
                    self.after_return = byte == b'\r';
                    events.extend(self.end_line());
                }
                _ => {
                    self.line.push(byte);
                    self.size += 1;
                    if self.size > MAX_EVENT_BYTES {
                        return Err(format!("an event passed {MAX_EVENT_BYTES} bytes"));
                    }
                }
            }
        }
        Ok(events)
    }

    /// Bytes of an event whose end has not arrived.
    pub fn unfinished(&self) -> usize {
        self.size
    }

    fn end_line(&mut self) -> Option<Event> {
        let line = std::mem::take(&mut self.line);
        if line.is_empty() {
            self.size = 0;
            let event = std::mem::take(&mut self.event);
            return (event != Event::default()).then_some(event);
        }
        let text = String::from_utf8_lossy(&line);
        self.event.damaged |= matches!(text, std::borrow::Cow::Owned(_));
        let (field, value) = text.split_once(':').unwrap_or((&text, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        let slot = match field {
            "data" => &mut self.event.data,
            "" => &mut self.event.comment,
            "id" => {
                self.event.id = Some(value.to_owned());
                return None;
            }
            "event" => {
                self.event.event = Some(value.to_owned());
                return None;
            }
            // `retry`, or something new. Kept whole rather than dropped.
            _ => {
                append(&mut self.event.comment, &text);
                return None;
            }
        };
        append(slot, value);
        None
    }
}

fn append(slot: &mut Option<String>, value: &str) {
    match slot {
        Some(text) => {
            text.push('\n');
            text.push_str(value);
        }
        None => *slot = Some(value.to_owned()),
    }
}

/// `text` as it stands if it is one JSON value, otherwise as a JSON string.
pub fn verbatim(text: &str) -> Box<RawValue> {
    RawValue::from_string(text.to_owned())
        .unwrap_or_else(|_| serde_json::value::to_raw_value(text).expect("a string is JSON"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const WIRE: &[u8] = b"id: 5:1\ndata: {\"a\": 1.50}\n\ndata: {\"Ts\":7}\r\nevent: heartbeat\r\n\r\n: hi\n\nretry: 9\n\ndata:x\ndata: y\n\n";

    #[test]
    fn chunk_boundaries_do_not_matter() {
        let whole = Parser::default().feed(WIRE).unwrap();
        assert_eq!(whole.len(), 5);
        assert_eq!(whole[0].id.as_deref(), Some("5:1"));
        assert_eq!(whole[0].data.as_deref(), Some("{\"a\": 1.50}"));
        assert_eq!(whole[1].event.as_deref(), Some("heartbeat"));
        assert_eq!(whole[2].comment.as_deref(), Some("hi"));
        assert_eq!(whole[3].comment.as_deref(), Some("retry: 9"));
        assert_eq!(whole[4].data.as_deref(), Some("x\ny"));
        for cut in 0..WIRE.len() {
            let mut parser = Parser::default();
            let mut events = parser.feed(&WIRE[..cut]).unwrap();
            events.extend(parser.feed(&WIRE[cut..]).unwrap());
            assert_eq!(events, whole, "cut at {cut}");
            assert_eq!(parser.unfinished(), 0);
        }
    }

    #[test]
    fn an_event_without_its_empty_line_is_not_an_event() {
        let mut parser = Parser::default();
        assert!(parser.feed(b"id: 1:1\ndata: {}\n").unwrap().is_empty());
        assert!(parser.unfinished() > 0);
    }

    #[test]
    fn json_keeps_its_exact_text_and_anything_else_becomes_a_string() {
        assert_eq!(
            verbatim("{\"b\":1.50, \"a\":[]}").get(),
            "{\"b\":1.50, \"a\":[]}"
        );
        assert_eq!(verbatim("data: {}\n").get(), "\"data: {}\\n\"");
        assert_eq!(verbatim("").get(), "\"\"");
    }
}
