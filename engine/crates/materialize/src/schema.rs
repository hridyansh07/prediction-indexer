use canonical_normalizer::validate_code;
use replay_domain::{EventHeader, FaultImpact, InstrumentId, SEGMENT_SCHEMA_VERSION, Sha256};
use serde::{Deserialize, Serialize};

pub const MANIFEST_VERSION: u16 = 2;
pub const RECEIPT_VERSION: u16 = 2;
pub const REJECT_VERSION: u16 = 1;
pub const EVENT_SERIALIZATION_VERSION: u16 = 1;
pub const REJECT_SERIALIZATION_VERSION: u16 = 1;
pub const MATERIALIZER_VERSION: u16 = 2;

/// Frozen first deployed-readable profile. New writers must add dispatch, not
/// change this profile or reinterpret its existing wire types.
fn validate_profile(schema: u16, materializer: u16) -> Result<(), String> {
    match (schema, materializer) {
        (replay_domain::SEGMENT_SCHEMA_V3, 1 | 2) => Ok(()),
        (replay_domain::SEGMENT_SCHEMA_V4 | replay_domain::SEGMENT_SCHEMA_V5, 2) => Ok(()),
        _ => Err("unsupported derivative schema/materializer profile".to_owned()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizationPolicy {
    pub policy_sha256: Sha256,
    pub effective_from_ns: u64,
    pub effective_until_ns: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeSpec {
    pub normalized_schema_version: u16,
    pub normalizer_bundle_sha256: Sha256,
    pub normalizer_config_sha256: Sha256,
    pub policy: NormalizationPolicy,
}

impl DerivativeSpec {
    pub fn validate_for(&self, start_ns: u64, end_ns: u64) -> Result<(), String> {
        if self.normalized_schema_version != SEGMENT_SCHEMA_VERSION {
            return Err(format!(
                "normalized schema version {} is unsupported; expected {SEGMENT_SCHEMA_VERSION}",
                self.normalized_schema_version
            ));
        }
        if self.policy.effective_from_ns > start_ns
            || self
                .policy
                .effective_until_ns
                .is_some_and(|until| until < end_ns)
        {
            return Err(
                "normalizer policy does not cover the complete canonical window".to_owned(),
            );
        }
        Ok(())
    }
}

/// Materializer-owned projection of the canonical receipt identity. This wire
/// shape is intentionally independent of additions to Phase 0's reader type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceReceipt {
    pub window_start_ns: u64,
    pub window_end_ns: u64,
    pub byte_length: u64,
    pub sha256: Sha256,
    pub certified: bool,
    /// Profile 2 only: exact upstream commit marker, not reserialized JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document: Option<String>,
}

impl From<&indexer_finalize::ReceiptIdentity> for SourceReceipt {
    fn from(value: &indexer_finalize::ReceiptIdentity) -> Self {
        Self {
            window_start_ns: value.window_start_ns,
            window_end_ns: value.window_end_ns,
            byte_length: value.byte_length,
            sha256: value.sha256,
            certified: value.certified,
            document: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalIdentity {
    pub sha256: Sha256,
    pub byte_length: u64,
    pub line_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredIdentity {
    pub sha256: Sha256,
    pub byte_length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompressionContract {
    pub algorithm: String,
    pub level: i32,
    pub frame_checksum: bool,
    pub dictionary: Option<String>,
    pub frame_count: u8,
    pub encoder: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompressedOutput {
    pub file: String,
    pub content_encoding: String,
    pub logical: LogicalIdentity,
    pub stored: StoredIdentity,
    pub compression: CompressionContract,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlainOutput {
    pub file: String,
    pub sha256: Sha256,
    pub byte_length: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeCounts {
    pub input_records: u64,
    pub accepted_source_records: u64,
    pub accepted_events: u64,
    pub rejected_source_records: u64,
    pub normalization_fault_events: u64,
    pub intentionally_ignored_records: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeManifest {
    pub manifest_version: u16,
    pub derivative_address: String,
    pub source_receipt: SourceReceipt,
    pub requested_start_ns: u64,
    pub requested_end_ns: u64,
    pub effective_start_ns: u64,
    pub effective_end_ns: u64,
    pub normalized_schema_version: u16,
    pub event_serialization_version: u16,
    pub reject_serialization_version: u16,
    pub materializer_version: u16,
    pub normalizer_bundle_sha256: Sha256,
    pub normalizer_config_sha256: Sha256,
    pub policy: NormalizationPolicy,
    pub counts: DerivativeCounts,
    pub events: CompressedOutput,
    pub rejects: CompressedOutput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<CompressedOutput>,
}

impl DerivativeManifest {
    pub fn outputs(&self) -> impl Iterator<Item = &CompressedOutput> {
        [&self.events, &self.rejects]
            .into_iter()
            .chain(self.sources.iter())
    }

    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            (self.manifest_version, self.materializer_version),
            (1, 1) | (2, 2)
        ) {
            return Err(format!(
                "unsupported derivative manifest version {}",
                self.manifest_version
            ));
        }
        if self.event_serialization_version != 1 || self.reject_serialization_version != 1 {
            return Err("unsupported derivative serialization version".to_owned());
        }
        validate_profile(self.normalized_schema_version, self.materializer_version)?;
        if self.source_receipt.window_start_ns >= self.source_receipt.window_end_ns
            || self.policy.effective_from_ns > self.source_receipt.window_start_ns
            || self
                .policy
                .effective_until_ns
                .is_some_and(|end| end < self.source_receipt.window_end_ns)
        {
            return Err("invalid derivative window or policy interval".to_owned());
        }
        validate_address(&self.derivative_address, "derivative_address")?;
        validate_output(&self.events, "events.ndjson.zst")?;
        validate_output(&self.rejects, "rejects.ndjson.zst")?;
        match (
            self.materializer_version,
            &self.sources,
            &self.source_receipt.document,
        ) {
            (1, None, None) => {}
            (2, Some(output), Some(_)) => {
                validate_output(output, "sources.ndjson.zst")?;
                if output.logical.line_count != self.counts.input_records {
                    return Err("verified derivative lines disagree with manifest counts".into());
                }
                crate::evidence::CoverageEvidence::from_source(&self.source_receipt)?;
            }
            _ => return Err("source evidence disagrees with derivative profile".into()),
        }
        if self.requested_start_ns != self.source_receipt.window_start_ns
            || self.requested_end_ns != self.source_receipt.window_end_ns
            || self.effective_start_ns != self.requested_start_ns
            || self.effective_end_ns != self.requested_end_ns
        {
            return Err("derivative interval is not the exact source window".to_owned());
        }
        if self
            .counts
            .accepted_events
            .checked_add(self.counts.normalization_fault_events)
            != Some(self.events.logical.line_count)
            || self
                .counts
                .rejected_source_records
                .checked_add(self.counts.intentionally_ignored_records)
                != Some(self.rejects.logical.line_count)
            || self
                .counts
                .accepted_source_records
                .checked_add(self.counts.rejected_source_records)
                .and_then(|n| n.checked_add(self.counts.intentionally_ignored_records))
                != Some(self.counts.input_records)
        {
            return Err("derivative counts disagree with output identities".to_owned());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeReceipt {
    pub receipt_version: u16,
    pub derivative_address: String,
    pub source_receipt_sha256: Sha256,
    pub normalized_schema_version: u16,
    pub materializer_version: u16,
    pub normalizer_bundle_sha256: Sha256,
    pub normalizer_config_sha256: Sha256,
    pub policy_sha256: Sha256,
    pub manifest: PlainOutput,
    pub events: CompressedOutput,
    pub rejects: CompressedOutput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<CompressedOutput>,
}

impl DerivativeReceipt {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            (self.receipt_version, self.materializer_version),
            (1, 1) | (2, 2)
        ) {
            return Err(format!(
                "unsupported derivative receipt version {}",
                self.receipt_version
            ));
        }
        validate_profile(self.normalized_schema_version, self.materializer_version)?;
        validate_address(&self.derivative_address, "derivative_address")?;
        if self.manifest.file != "manifest.json" {
            return Err("receipt names an unsupported manifest file".to_owned());
        }
        validate_output(&self.events, "events.ndjson.zst")?;
        validate_output(&self.rejects, "rejects.ndjson.zst")?;
        match (self.materializer_version, &self.sources) {
            (1, None) => Ok(()),
            (2, Some(output)) => validate_output(output, "sources.ndjson.zst"),
            _ => Err("source evidence disagrees with derivative profile".into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RejectRecord {
    reject_version: u16,
    header: EventHeader,
    disposition: RejectDisposition,
    canonical_envelope: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum RejectDisposition {
    ParseReject {
        reject_id: String,
        parser_version: u32,
        error_code: String,
        instrument_hint: Option<InstrumentId>,
        impact: FaultImpact,
        normalizer_bundle_sha256: Sha256,
        normalizer_config_sha256: Sha256,
    },
    IntentionallyIgnored {
        reason_code: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RejectRecordWire {
    reject_version: u16,
    header: EventHeader,
    disposition: RejectDisposition,
    canonical_envelope: String,
}

impl RejectRecord {
    pub fn parse_reject(
        header: EventHeader,
        canonical_envelope: String,
        disposition: RejectDisposition,
    ) -> Result<Self, String> {
        Self::from_wire(RejectRecordWire {
            reject_version: REJECT_VERSION,
            header,
            disposition,
            canonical_envelope,
        })
    }

    pub fn ignored(
        header: EventHeader,
        canonical_envelope: String,
        reason_code: String,
    ) -> Result<Self, String> {
        Self::from_wire(RejectRecordWire {
            reject_version: REJECT_VERSION,
            header,
            disposition: RejectDisposition::IntentionallyIgnored { reason_code },
            canonical_envelope,
        })
    }

    pub fn to_canonical_json(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|error| format!("serializing reject: {error}"))
    }

    pub fn header(&self) -> &EventHeader {
        &self.header
    }

    pub fn disposition(&self) -> &RejectDisposition {
        &self.disposition
    }

    pub fn canonical_envelope(&self) -> &str {
        &self.canonical_envelope
    }

    pub fn from_canonical_json(bytes: &[u8]) -> Result<Self, String> {
        let wire: RejectRecordWire = serde_json::from_slice(bytes)
            .map_err(|error| format!("decoding reject record: {error}"))?;
        let record = Self::from_wire(wire)?;
        if record.to_canonical_json()? != bytes {
            return Err("reject record is not canonically encoded".to_owned());
        }
        Ok(record)
    }

    /// The pinned replay read's single-pass decode: the same closed wire type
    /// and validation as [`Self::from_canonical_json`], without the re-encode
    /// equality check. The pin's install-time SHA-256 binding proves the bytes.
    pub(crate) fn from_json(bytes: &[u8]) -> Result<Self, String> {
        let wire: RejectRecordWire = serde_json::from_slice(bytes)
            .map_err(|error| format!("decoding reject record: {error}"))?;
        Self::from_wire(wire)
    }

    fn from_wire(wire: RejectRecordWire) -> Result<Self, String> {
        if wire.reject_version != 1 {
            return Err(format!(
                "unsupported reject version {}",
                wire.reject_version
            ));
        }
        if !wire.canonical_envelope.ends_with('\n') {
            return Err("canonical reject envelope must end in LF".to_owned());
        }
        wire.header
            .validate()
            .map_err(|_| "reject header contains an invalid normalized state".to_owned())?;
        match &wire.disposition {
            RejectDisposition::ParseReject {
                reject_id,
                parser_version,
                error_code,
                ..
            } => {
                validate_address(reject_id, "reject_id")?;
                if *parser_version == 0 {
                    return Err("reject parser_version must be positive".to_owned());
                }
                validate_code(error_code, "error_code").map_err(|error| error.to_string())?;
            }
            RejectDisposition::IntentionallyIgnored { reason_code } => {
                validate_code(reason_code, "reason_code").map_err(|error| error.to_string())?;
            }
        }
        Ok(Self {
            reject_version: wire.reject_version,
            header: wire.header,
            disposition: wire.disposition,
            canonical_envelope: wire.canonical_envelope,
        })
    }
}

impl<'de> Deserialize<'de> for RejectRecord {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Self::from_wire(RejectRecordWire::deserialize(deserializer)?)
            .map_err(serde::de::Error::custom)
    }
}

pub fn validate_address(value: &str, field: &str) -> Result<(), String> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(format!(
            "{field} must be 64 lowercase hexadecimal characters"
        ));
    }
    Ok(())
}

fn validate_output(output: &CompressedOutput, expected_file: &str) -> Result<(), String> {
    if output.file != expected_file || output.content_encoding != "zstd" {
        return Err(format!(
            "invalid compressed output contract for {expected_file}"
        ));
    }
    if output.compression.algorithm != "zstd"
        || output.compression.level != 3
        || !output.compression.frame_checksum
        || output.compression.dictionary.is_some()
        || output.compression.frame_count != 1
        || output.compression.encoder.is_empty()
    {
        return Err(format!("invalid compression profile for {expected_file}"));
    }
    Ok(())
}
