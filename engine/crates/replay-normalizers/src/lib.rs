//! Production cross-venue normalization for one canonical window.
//!
//! Production venue adapters cannot be wrapped in a single-venue normalizer.
//! ```compile_fail
//! let _ = canonical_normalizer::Normalizer::new(
//!     replay_normalizers::kalshi::Kalshi::default());
//! ```
//! ```compile_fail
//! let _ = canonical_normalizer::Normalizer::new(
//!     replay_normalizers::limitless::Limitless::default());
//! ```
//! ```compile_fail
//! let _ = canonical_normalizer::Normalizer::new(
//!     replay_normalizers::polymarket::Polymarket::default());
//! ```

use canonical_normalizer::{
    Normalization, Normalize, NormalizerConfigIdentity, NormalizerDescriptor, NormalizerError,
    VenueAdapter, normalize_with_adapter,
};
use indexer_finalize::JoinedCanonicalRecord;
use indexer_types::{EnvelopeView, Sha256, Venue};
use serde::{Deserialize, Serialize};

mod kalshi;
mod lane;
mod limitless;
mod polymarket;
mod side;

// Keep the original single-adapter conformance assertions inside the crate;
// external users can only construct the all-venue production normalizer.
#[cfg(test)]
#[path = "../tests/kalshi_conformance.rs"]
mod kalshi_conformance;
#[cfg(test)]
#[path = "../tests/kalshi_materializer.rs"]
mod kalshi_materializer;
#[cfg(test)]
#[path = "../tests/limitless_conformance.rs"]
mod limitless_conformance;
#[cfg(test)]
#[path = "../tests/limitless_materializer.rs"]
mod limitless_materializer;
#[cfg(test)]
#[path = "../tests/polymarket_conformance.rs"]
mod polymarket_conformance;
#[cfg(test)]
#[path = "../tests/polymarket_materializer.rs"]
mod polymarket_materializer;

const BUNDLE_DOMAIN: &[u8] = b"prediction-indexer/replay-normalizers/bundle/v1\0";
const CONFIG_DOMAIN: &[u8] = b"prediction-indexer/replay-normalizers/config/v1\0";

/// Test-only projection onto the frozen schema-3 bytes. Used to prove that
/// annotations and the version bump do not change the existing interpretation.
#[cfg(test)]
fn schema3_projection(record: &replay_domain::SegmentRecord) -> Vec<u8> {
    use replay_domain::{BookEvent, SegmentEvent};
    let time = match record.event() {
        SegmentEvent::Book(BookEvent::Full(v)) => Some(v.venue_time()),
        SegmentEvent::Book(BookEvent::Delta(v)) => Some(v.venue_time()),
        SegmentEvent::Trade(v) => Some(v.venue_time()),
        _ => None,
    };
    let mut json = String::from_utf8(record.to_canonical_json()).unwrap();
    if let Some(time) = time {
        json = json.replace(
            &format!(",\"venue_time\":{}", serde_json::to_string(&time).unwrap()),
            "",
        );
    }
    json = json.replacen("\"schema_version\":5", "\"schema_version\":3", 1);
    let old = replay_domain::SegmentRecord::from_canonical_json(json.as_bytes()).unwrap();
    assert_eq!(old.to_canonical_json(), json.as_bytes());
    assert_eq!(
        replay_domain::SegmentRecord::from_json(json.as_bytes()).unwrap(),
        old
    );
    json.into_bytes()
}

/// Complete typed semantic identity for the production normalizer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalNormalizerIdentity {
    pub identity_version: u16,
    pub venues: Vec<VenueNormalizerIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueNormalizerIdentity {
    pub venue: String,
    pub bundle_id: String,
    pub parser_version: u32,
    pub config: NormalizerConfigIdentity,
}

/// The only production `Normalize` implementation in this crate. Every
/// canonical record is routed unchanged to exactly one adapter by its envelope
/// venue; adapter state is never shared across venues.
pub struct CanonicalNormalizer {
    kalshi: kalshi::Kalshi,
    limitless: limitless::Limitless,
    polymarket: polymarket::Polymarket,
    hyperliquid: side::Hyperliquid,
    predictfun: side::Predictfun,
    identity: CanonicalNormalizerIdentity,
    descriptor: NormalizerDescriptor,
}

impl Default for CanonicalNormalizer {
    fn default() -> Self {
        Self::new(
            kalshi::Kalshi::default(),
            limitless::Limitless::default(),
            polymarket::Polymarket::default(),
        )
        .expect("default replay normalizer identity is serializable")
    }
}

impl CanonicalNormalizer {
    fn new(
        kalshi: kalshi::Kalshi,
        limitless: limitless::Limitless,
        polymarket: polymarket::Polymarket,
    ) -> Result<Self, NormalizerError> {
        let hyperliquid = side::Hyperliquid::default();
        let predictfun = side::Predictfun;
        let identity = CanonicalNormalizerIdentity {
            identity_version: 1,
            venues: vec![
                venue_identity(&kalshi),
                venue_identity(&limitless),
                venue_identity(&polymarket),
                venue_identity(&hyperliquid),
                venue_identity(&predictfun),
            ],
        };
        let descriptor = identity.descriptor()?;
        Ok(Self {
            kalshi,
            limitless,
            polymarket,
            hyperliquid,
            predictfun,
            descriptor,
            identity,
        })
    }

    pub const fn identity(&self) -> &CanonicalNormalizerIdentity {
        &self.identity
    }
}

impl CanonicalNormalizerIdentity {
    /// Recomputes the addressed descriptor from the typed identity. Consumers
    /// use this rather than trusting caller-supplied digest strings.
    pub fn descriptor(&self) -> Result<NormalizerDescriptor, NormalizerError> {
        self.validate()?;
        let bundle_identity = self
            .venues
            .iter()
            .map(|venue| VenueBundleIdentity {
                venue: &venue.venue,
                bundle_id: &venue.bundle_id,
                parser_version: venue.parser_version,
            })
            .collect::<Vec<_>>();
        let bundle_bytes = serde_json::to_vec(&bundle_identity).map_err(|error| {
            NormalizerError::new(format!(
                "composite bundle identity is not serializable: {error}"
            ))
        })?;
        let config_bytes = serde_json::to_vec(self).map_err(|error| {
            NormalizerError::new(format!(
                "composite config identity is not serializable: {error}"
            ))
        })?;
        Ok(NormalizerDescriptor {
            bundle_sha256: domain_digest(BUNDLE_DOMAIN, &bundle_bytes),
            config_sha256: domain_digest(CONFIG_DOMAIN, &config_bytes),
        })
    }

    /// Returns the exact scales bound for one venue. Identity V1 is closed over
    /// the ordered adapter set and every semantic adapter variable.
    pub fn scales(&self, venue: &str) -> Result<(u8, u8), NormalizerError> {
        self.validate()?;
        let identity = self
            .venues
            .iter()
            .find(|candidate| candidate.venue == venue)
            .ok_or_else(|| {
                NormalizerError::new(format!("normalizer does not contain venue {venue}"))
            })?;
        Ok((
            unsigned_scale(identity, "price_scale")?,
            unsigned_scale(identity, "quantity_scale")?,
        ))
    }

    fn validate(&self) -> Result<(), NormalizerError> {
        if self.identity_version != 1 {
            return Err(NormalizerError::new(
                "unsupported normalizer identity version",
            ));
        }
        let expected = [
            "kalshi",
            "limitless",
            "polymarket",
            "hyperliquid",
            "predictfun",
        ];
        let names = self
            .venues
            .iter()
            .map(|v| v.venue.as_str())
            .collect::<Vec<_>>();
        if names != expected && names != expected[..3] {
            return Err(NormalizerError::new(
                "normalizer identity must contain the ordered legacy or current venues",
            ));
        }
        for venue in &self.venues {
            if venue.bundle_id.is_empty() || venue.parser_version == 0 {
                return Err(NormalizerError::new("invalid venue normalizer identity"));
            }
            let expected_variables = match venue.venue.as_str() {
                "kalshi" if venue.config.schema_version == 2 => {
                    ["price_scale", "quantity_scale"].as_slice()
                }
                "limitless" | "hyperliquid" | "predictfun" if venue.config.schema_version == 1 => {
                    ["price_scale", "quantity_scale"].as_slice()
                }
                "polymarket" if venue.config.schema_version == 1 => {
                    ["accept_additive_fields", "price_scale", "quantity_scale"].as_slice()
                }
                _ => return Err(NormalizerError::new("unsupported venue config identity")),
            };
            if venue
                .config
                .variables
                .keys()
                .map(String::as_str)
                .ne(expected_variables.iter().copied())
            {
                return Err(NormalizerError::new("invalid venue config variables"));
            }
            if venue.venue == "polymarket"
                && !matches!(
                    venue.config.variables.get("accept_additive_fields"),
                    Some(canonical_normalizer::ConfigValue::Boolean(_))
                )
            {
                return Err(NormalizerError::new(
                    "invalid polymarket additive-field identity",
                ));
            }
            unsigned_scale(venue, "price_scale")?;
            unsigned_scale(venue, "quantity_scale")?;
        }
        Ok(())
    }
}

fn unsigned_scale(venue: &VenueNormalizerIdentity, name: &str) -> Result<u8, NormalizerError> {
    match venue.config.variables.get(name) {
        Some(canonical_normalizer::ConfigValue::Unsigned(value)) => u8::try_from(*value)
            .ok()
            .filter(|value| *value <= 18)
            .ok_or_else(|| NormalizerError::new(format!("invalid {name}"))),
        _ => Err(NormalizerError::new(format!("invalid {name}"))),
    }
}

#[derive(Serialize)]
struct VenueBundleIdentity<'a> {
    venue: &'a str,
    bundle_id: &'a str,
    parser_version: u32,
}

fn venue_identity<A: VenueAdapter>(adapter: &A) -> VenueNormalizerIdentity {
    VenueNormalizerIdentity {
        venue: A::VENUE.as_str().to_owned(),
        bundle_id: A::BUNDLE_ID.to_owned(),
        parser_version: A::PARSER_VERSION,
        config: adapter.config_identity(),
    }
}

fn domain_digest(domain: &[u8], bytes: &[u8]) -> Sha256 {
    let mut preimage = Vec::with_capacity(domain.len() + bytes.len());
    preimage.extend_from_slice(domain);
    preimage.extend_from_slice(bytes);
    Sha256::digest(&preimage)
}

impl Normalize for CanonicalNormalizer {
    fn descriptor(&self) -> &NormalizerDescriptor {
        &self.descriptor
    }

    fn normalize(
        &mut self,
        source: &JoinedCanonicalRecord,
    ) -> Result<Normalization, NormalizerError> {
        let envelope = EnvelopeView::parse(&source.envelope).map_err(|error| {
            NormalizerError::new(format!(
                "audited canonical envelope became invalid: {error}"
            ))
        })?;
        match envelope.venue {
            Venue::Kalshi => normalize_with_adapter(&mut self.kalshi, source),
            Venue::Limitless => normalize_with_adapter(&mut self.limitless, source),
            Venue::Polymarket => normalize_with_adapter(&mut self.polymarket, source),
            Venue::Internal => Ok(Normalization::Ignored {
                reason_code: "internal_venue".to_owned(),
            }),
            Venue::Hyperliquid => {
                let result = normalize_with_adapter(&mut self.hyperliquid, source)?;
                if matches!(result, Normalization::Reject(_)) {
                    self.hyperliquid.invalidate_depth();
                }
                Ok(result)
            }
            Venue::Predictfun => normalize_with_adapter(&mut self.predictfun, source),
            Venue::Txline => Ok(Normalization::Ignored {
                reason_code: "txline_not_normalized".to_owned(),
            }),
        }
    }

    fn finish(&mut self) -> Result<(), NormalizerError> {
        finish_in_order(
            || self.kalshi.finish(),
            || self.limitless.finish(),
            || self.polymarket.finish(),
        )
        .and(self.hyperliquid.finish())
        .and(self.predictfun.finish())
    }
}

fn finish_in_order<K, L, P>(kalshi: K, limitless: L, polymarket: P) -> Result<(), NormalizerError>
where
    K: FnOnce() -> Result<(), NormalizerError>,
    L: FnOnce() -> Result<(), NormalizerError>,
    P: FnOnce() -> Result<(), NormalizerError>,
{
    let mut first = None;
    for result in [kalshi(), limitless(), polymarket()] {
        if first.is_none() {
            first = result.err();
        }
    }
    first.map_or(Ok(()), Err)
}

#[cfg(test)]
mod composite_tests {
    use super::*;
    use canonical_normalizer::Normalize;
    use indexer_finalize::{ContinuityVerdict, EventAddress};
    use indexer_types::ContentHash;
    use replay_domain::DecimalScale;
    use serde_json::json;
    use std::cell::RefCell;

    fn source(venue: &str, payload: serde_json::Value) -> JoinedCanonicalRecord {
        in_epoch(venue, payload, "e", "public_book")
    }

    fn in_epoch(
        venue: &str,
        payload: serde_json::Value,
        epoch: &str,
        stream: &str,
    ) -> JoinedCanonicalRecord {
        let payload = payload.to_string();
        let envelope = format!(
            "{}\n",
            json!({
                "envelope_version":2,"delivery_index":1,"record_id":"r",
                "visible_ns":1,"monotonic_ns":1,"venue":venue,
                "stream":stream,"connection_epoch":epoch,"local_counter":1,
                "source_cursor":{"type":"unsequenced","counter":1},
                "kind":"venue_frame","raw_payload":payload,
            })
        )
        .into_bytes();
        JoinedCanonicalRecord {
            envelope,
            canonical_seq: 1,
            order_ns: 1,
            visible_ns: 1,
            visible_tie_group: None,
            event_address: EventAddress {
                canonical_seq: 1,
                lane_id: venue.to_owned(),
                delivery_index: 1,
            },
            record_id: "r".to_owned(),
            source_segment_sha256: Sha256::digest(b"source"),
            source_line_number: 1,
            content_hash: Sha256::from_bytes(*ContentHash::hash(payload.as_bytes()).as_bytes()),
            continuity: ContinuityVerdict::UnsequencedVenue,
        }
    }

    #[test]
    fn position_removals_precede_price_replacement_and_quotes_do_not_replace_depth() {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use replay_domain::{BookEvent, SegmentEvent};
        let mut n = CanonicalNormalizer::default();
        let mut feed = |payload| n.normalize(&source("hyperliquid", payload)).unwrap();
        let diff = json!({"c":"#120","t":2,"r":[[0],[]],"l":[[{"p":"0.3","s":"7"},{"p":"0.45","s":"9"}],[]]});
        assert!(matches!(
            feed(json!({"channel":"l2","data":{"u":diff}})),
            Normalization::Ignored { .. }
        ));
        feed(
            json!({"channel":"l2","data":{"s":{"coin":"#120","time":1,"levels":[[{"px":"0.4","sz":"2"},{"px":"0.3","sz":"3"}],[{"px":"0.6","sz":"4"}]]}}}),
        );
        let book = |result| {
            let Normalization::Events(mut events) = result else {
                panic!("missing book")
            };
            let SegmentEvent::Book(BookEvent::Full(book)) = events.remove(0) else {
                panic!("expected full depth")
            };
            book
        };
        let quote = book(feed(
            json!({"channel":"bbo","data":{"coin":"#120","time":2,"bbo":[null,{"px":"0.7","sz":"1"}]}}),
        ));
        assert_eq!(quote.instrument().as_str(), "hyperliquid:#120:bbo");
        assert!(quote.bids().is_empty());
        let plain = book(feed(json!({"channel":"l2","data":{"u":diff}})));
        assert_eq!(
            plain
                .bids()
                .iter()
                .map(|l| (l.price().atoms(), l.quantity().atoms()))
                .collect::<Vec<_>>(),
            [(45_000_000, 9_000_000), (30_000_000, 7_000_000)]
        );
        let raw = json!({"c":"#120","t":3,"r":[[1],[]],"l":[[],[]]}).to_string();
        let c = STANDARD.encode(miniz_oxide::deflate::compress_to_vec(raw.as_bytes(), 6));
        let compressed = book(feed(json!({"channel":"l2","data":{"c":c}})));
        assert_eq!(compressed.bids(), &plain.bids()[..1]);
        assert_eq!(compressed.asks()[0].price().atoms(), 60_000_000);
        assert!(matches!(
            feed(json!({"channel":"l2","data":{"c":"!"}})),
            Normalization::Reject(_)
        ));
        assert!(matches!(
            feed(json!({"channel":"l2","data":{"u":diff}})),
            Normalization::Ignored { .. }
        ));
    }

    #[test]
    fn live_trades_survive_independent_windows() {
        let trade = json!({"coin":"#120","side":"B","px":"0.44","sz":"3","time":15});
        let batch = json!({"channel":"trades","data":[trade,trade]});
        let live = in_epoch("hyperliquid", batch.clone(), "e", "public_trade");
        for data in [None, Some(json!([])), Some(batch["data"].clone())] {
            let mut window = CanonicalNormalizer::default();
            if let Some(data) = data {
                let history = source("hyperliquid", json!({"channel":"trades","data":data}));
                assert!(matches!(
                    window.normalize(&history).unwrap(),
                    Normalization::Ignored { .. }
                ));
            }
            let Normalization::Events(events) = window.normalize(&live).unwrap() else {
                panic!("lost first live batch")
            };
            assert_eq!(events.len(), 2);
            assert!(
                events
                    .iter()
                    .all(|e| matches!(e, replay_domain::SegmentEvent::Trade(_)))
            );
        }
    }

    #[test]
    fn legacy_trade_history_is_per_coin_and_per_connection() {
        let mut n = CanonicalNormalizer::default();
        for epoch in ["first", "reconnect"] {
            for coin in ["#120", "#121"] {
                let trade = json!({"coin":coin,"side":"B","px":"0.44","sz":"3","time":15});
                let record = in_epoch(
                    "hyperliquid",
                    json!({"channel":"trades","data":[trade,trade]}),
                    epoch,
                    "public_book",
                );
                assert_eq!(
                    n.normalize(&record).unwrap(),
                    Normalization::Ignored {
                        reason_code: "trade_backlog".into()
                    }
                );
                let Normalization::Events(events) = n.normalize(&record).unwrap() else {
                    panic!("live trades")
                };
                assert_eq!(events.len(), 2);
                assert!(matches!(events[0], replay_domain::SegmentEvent::Trade(_)));
            }
        }
    }

    #[test]
    fn predict_rounds_only_sizes_and_never_derives_trades() {
        let mut n = CanonicalNormalizer::default();
        let mut message = json!({"type":"M","topic":"predictOrderbook/42","data":{"marketId":42,"lastOrderSettled":{"price":"0.2"},"bids":[[0.41,1.0000005]],"asks":[[0.55,1.00000049]]}});
        let Normalization::Events(events) =
            n.normalize(&source("predictfun", message.clone())).unwrap()
        else {
            panic!("missing book")
        };
        let [replay_domain::SegmentEvent::Book(replay_domain::BookEvent::Full(book))] =
            events.as_slice()
        else {
            panic!("expected one book")
        };
        assert_eq!(book.bids()[0].quantity().atoms(), 1_000_001);
        assert_eq!(book.asks()[0].quantity().atoms(), 1_000_000);
        message["data"]["bids"][0][0] = json!(0.411);
        assert!(matches!(
            n.normalize(&source("predictfun", message)).unwrap(),
            Normalization::Reject(_)
        ));
    }

    #[test]
    fn internal_is_visible_and_unknown_venue_is_deterministically_rejected() {
        let mut normalizer = CanonicalNormalizer::default();
        assert_eq!(
            normalizer
                .normalize(&source("internal", json!({"event":"audit"})))
                .unwrap(),
            Normalization::Ignored {
                reason_code: "internal_venue".to_owned()
            }
        );
        let error = normalizer
            .normalize(&source("unsupported", json!({})))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "audited canonical envelope became invalid: unknown venue: unsupported"
        );
    }

    #[test]
    fn identity_is_ordered_complete_and_additive_policy_changes_address_inputs() {
        let default = CanonicalNormalizer::default();
        assert_eq!(
            default
                .identity()
                .venues
                .iter()
                .map(|venue| venue.venue.as_str())
                .collect::<Vec<_>>(),
            [
                "kalshi",
                "limitless",
                "polymarket",
                "hyperliquid",
                "predictfun"
            ]
        );
        assert_eq!(
            default
                .identity()
                .venues
                .iter()
                .map(|venue| venue.parser_version)
                .collect::<Vec<_>>(),
            [
                kalshi::PARSER_VERSION,
                limitless::PARSER_VERSION,
                polymarket::PARSER_VERSION,
                2,
                1
            ]
        );
        let mut legacy = default.identity().clone();
        legacy.venues.truncate(3);
        let old = legacy.descriptor().unwrap();
        assert_ne!(default.descriptor(), &old);
        assert_eq!(
            old.bundle_sha256.as_hex(),
            "44339a405d447d262f0b48442faa8e055a6bdb31ad1f0edc1d7902190df88cea"
        );
        assert_eq!(
            old.config_sha256.as_hex(),
            "ed4d4760f2caf452d4628737da14a305bf4291f294bab66339e46e9f7331ecd0"
        );
        let changed = CanonicalNormalizer::new(
            kalshi::Kalshi::default(),
            limitless::Limitless::default(),
            polymarket::Polymarket::new(polymarket::Config {
                price_scale: DecimalScale::new(4).unwrap(),
                quantity_scale: DecimalScale::new(6).unwrap(),
                accept_additive_fields: false,
            }),
        )
        .unwrap();
        assert_ne!(default.descriptor(), changed.descriptor());
        assert_ne!(default.identity(), changed.identity());
    }

    #[test]
    fn finish_calls_every_adapter_in_required_order_and_returns_first_error() {
        let calls = RefCell::new(Vec::new());
        let result = finish_in_order(
            || {
                calls.borrow_mut().push("kalshi");
                Err(NormalizerError::new("first"))
            },
            || {
                calls.borrow_mut().push("limitless");
                Err(NormalizerError::new("second"))
            },
            || {
                calls.borrow_mut().push("polymarket");
                Ok(())
            },
        );
        assert_eq!(&*calls.borrow(), &["kalshi", "limitless", "polymarket"]);
        assert_eq!(result.unwrap_err().to_string(), "first");
    }
}
