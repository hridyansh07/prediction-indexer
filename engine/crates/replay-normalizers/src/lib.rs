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
        // This order is part of the identity contract, independent of finish
        // order (Kalshi, Limitless, Polymarket).
        let identity = CanonicalNormalizerIdentity {
            identity_version: 1,
            venues: vec![
                venue_identity(&kalshi),
                venue_identity(&limitless),
                venue_identity(&polymarket),
            ],
        };
        let descriptor = identity.descriptor()?;
        Ok(Self {
            kalshi,
            limitless,
            polymarket,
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
    /// the three production adapters and every semantic adapter variable.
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
        let expected = ["kalshi", "limitless", "polymarket"];
        if self.venues.len() != expected.len()
            || self
                .venues
                .iter()
                .map(|venue| venue.venue.as_str())
                .ne(expected)
        {
            return Err(NormalizerError::new(
                "normalizer identity must contain ordered kalshi, limitless, polymarket venues",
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
                "limitless" if venue.config.schema_version == 1 => {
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
            // Recorded on its own tape; nothing here reads it yet.
            Venue::Hyperliquid | Venue::Predictfun => Ok(Normalization::Ignored {
                reason_code: format!("{}_not_normalized", envelope.venue.as_str()),
            }),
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
        let payload = payload.to_string();
        let envelope = format!(
            "{}\n",
            json!({
                "envelope_version":2,"delivery_index":1,"record_id":"r",
                "visible_ns":1,"monotonic_ns":1,"venue":venue,
                "stream":"public_book","connection_epoch":"e","local_counter":1,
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
            ["kalshi", "limitless", "polymarket"]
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
                polymarket::PARSER_VERSION
            ]
        );
        assert_eq!(
            default.descriptor().bundle_sha256.as_hex(),
            "44339a405d447d262f0b48442faa8e055a6bdb31ad1f0edc1d7902190df88cea"
        );
        assert_eq!(
            default.descriptor().config_sha256.as_hex(),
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
