use std::fs;
use std::io::{BufRead, BufReader, Cursor};
use std::panic;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;

use canonical_normalizer::{
    Normalization, Normalize, NormalizerDescriptor, NormalizerError, ParseReject,
};
use indexer_finalize::{
    CanonicalOutput, CompressionContract as CanonicalCompression, DecodedIdentity, InputSegment,
    Receipt as CanonicalReceipt, StoredIdentity as CanonicalStored, window_directory,
};
use prediction_encoder::{
    DEFAULT_ZSTD_LEVEL, LogicalIdentity as CodecLogical, StoredIdentity as CodecStored,
    StreamingDecoder, encode_stream, encoder_version,
};
use replay_domain::{ControlEvent, FaultImpact, LaneId, SEGMENT_SCHEMA_VERSION, SegmentEvent};
use serde_json::{Value, json};
use tempdir::TempDir;

use super::*;

const SOURCE_SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn digest(byte: char) -> Sha256 {
    Sha256::from_hex(&byte.to_string().repeat(64)).unwrap()
}

#[derive(Clone)]
enum FakeMode {
    Normal,
    Divergent,
    FailRecord,
    Panic,
    FailFinish,
    UnpairedFault,
    ControlLineBytes(usize),
}

struct FakeNormalizer {
    mode: FakeMode,
    finished: bool,
    descriptor: NormalizerDescriptor,
}

struct IgnoreAllNormalizer {
    descriptor: NormalizerDescriptor,
}

struct RejectAllNormalizer {
    descriptor: NormalizerDescriptor,
}

impl RejectAllNormalizer {
    fn new() -> Self {
        Self {
            descriptor: NormalizerDescriptor {
                bundle_sha256: digest('b'),
                config_sha256: digest('c'),
            },
        }
    }
}

impl Normalize for RejectAllNormalizer {
    fn descriptor(&self) -> &NormalizerDescriptor {
        &self.descriptor
    }

    fn normalize(
        &mut self,
        _source: &indexer_finalize::JoinedCanonicalRecord,
    ) -> Result<Normalization, NormalizerError> {
        Ok(Normalization::Reject(ParseReject {
            parser_version: 1,
            error_code: "synthetic_reject".to_owned(),
            instrument_hint: None,
            impact: FaultImpact::UnattributedLane(LaneId::new("polymarket").unwrap()),
        }))
    }

    fn finish(&mut self) -> Result<(), NormalizerError> {
        Ok(())
    }
}

impl IgnoreAllNormalizer {
    fn new() -> Self {
        Self {
            descriptor: NormalizerDescriptor {
                bundle_sha256: digest('b'),
                config_sha256: digest('c'),
            },
        }
    }
}

impl Normalize for IgnoreAllNormalizer {
    fn descriptor(&self) -> &NormalizerDescriptor {
        &self.descriptor
    }

    fn normalize(
        &mut self,
        _source: &indexer_finalize::JoinedCanonicalRecord,
    ) -> Result<Normalization, NormalizerError> {
        Ok(Normalization::Ignored {
            reason_code: "test_ignored".to_owned(),
        })
    }

    fn finish(&mut self) -> Result<(), NormalizerError> {
        Ok(())
    }
}

impl FakeNormalizer {
    fn new(mode: FakeMode) -> Self {
        Self {
            mode,
            finished: false,
            descriptor: NormalizerDescriptor {
                bundle_sha256: digest('b'),
                config_sha256: digest('c'),
            },
        }
    }
}

impl Normalize for FakeNormalizer {
    fn descriptor(&self) -> &NormalizerDescriptor {
        &self.descriptor
    }

    fn normalize(
        &mut self,
        source: &indexer_finalize::JoinedCanonicalRecord,
    ) -> Result<Normalization, NormalizerError> {
        match self.mode {
            FakeMode::FailRecord => return Err(NormalizerError::new("internal defect")),
            FakeMode::Panic => panic!("adapter panic"),
            FakeMode::Normal | FakeMode::Divergent | FakeMode::FailFinish => {}
            FakeMode::ControlLineBytes(length) => {
                let header = event_header(source, 0).unwrap();
                let small =
                    SegmentEvent::Control(ControlEvent::ConnectionClosed { epoch: "x".into() });
                let overhead = replay_domain::SegmentRecord::new(header, small)
                    .unwrap()
                    .to_canonical_json()
                    .len();
                // One existing epoch byte is replaced by padding; the LF adds
                // one byte, cancelling that removed byte.
                return Ok(Normalization::Events(vec![SegmentEvent::Control(
                    ControlEvent::ConnectionClosed {
                        epoch: "x".repeat(length - overhead),
                    },
                )]));
            }
            FakeMode::UnpairedFault => {
                return Ok(Normalization::Events(vec![
                    SegmentEvent::NormalizationFault(
                        NormalizationFault::new(
                            "a".repeat(64),
                            FaultImpact::UnattributedLane(LaneId::new("polymarket").unwrap()),
                        )
                        .unwrap(),
                    ),
                ]));
            }
        }
        match source.canonical_seq {
            1 => {
                let count = if matches!(self.mode, FakeMode::Divergent) {
                    1
                } else {
                    2
                };
                Ok(Normalization::Events(
                    (0..count)
                        .map(|index| {
                            SegmentEvent::Control(ControlEvent::ConnectionClosed {
                                epoch: format!("epoch-{index}"),
                            })
                        })
                        .collect(),
                ))
            }
            2 => Ok(Normalization::Events(Vec::new())),
            3 => Ok(Normalization::Reject(ParseReject {
                parser_version: 7,
                error_code: "malformed_payload".to_owned(),
                instrument_hint: None,
                impact: FaultImpact::UnattributedLane(LaneId::new("polymarket").unwrap()),
            })),
            _ => unreachable!(),
        }
    }

    fn finish(&mut self) -> Result<(), NormalizerError> {
        self.finished = true;
        if matches!(self.mode, FakeMode::FailFinish) {
            Err(NormalizerError::new("finish invariant"))
        } else {
            Ok(())
        }
    }
}

fn spec() -> DerivativeSpec {
    DerivativeSpec {
        normalized_schema_version: SEGMENT_SCHEMA_VERSION,
        normalizer_bundle_sha256: digest('b'),
        normalizer_config_sha256: digest('c'),
        policy: NormalizationPolicy {
            policy_sha256: digest('d'),
            effective_from_ns: 0,
            effective_until_ns: Some(10),
        },
    }
}

fn envelope(seq: i64) -> Vec<u8> {
    format!(
        "{{\"delivery_index\":{seq},\"record_id\":\"record-{seq}\",\"visible_ns\":{seq},\"venue\":\"polymarket\",\"stream\":\"public_book\",\"connection_epoch\":\"epoch\",\"local_counter\":{seq},\"source_cursor\":{{\"type\":\"unsequenced\",\"counter\":{seq}}},\"kind\":\"venue_frame\",\"raw_payload\":\"{{}}\"}}\n"
    )
    .into_bytes()
}

fn encoded_output(directory: &Path, name: &str, logical: &[u8]) -> CanonicalOutput {
    let mut stored = Vec::new();
    let result = encode_stream(Cursor::new(logical), &mut stored, DEFAULT_ZSTD_LEVEL).unwrap();
    fs::write(directory.join(name), stored).unwrap();
    CanonicalOutput {
        file: name.to_owned(),
        content_encoding: "zstd".to_owned(),
        decoded: DecodedIdentity {
            byte_length: result.logical.byte_length,
            line_count: result.logical.line_count,
            sha256: result.logical.sha256,
        },
        stored: CanonicalStored {
            byte_length: result.stored.byte_length,
            sha256: result.stored.sha256,
        },
        compression: CanonicalCompression {
            algorithm: "zstd".to_owned(),
            level: DEFAULT_ZSTD_LEVEL,
            frame_checksum: true,
            dictionary: None,
            frame_count: 1,
            encoder: encoder_version(),
        },
    }
}

fn canonical_fixture(root: &Path) {
    canonical_fixture_count(root, 3, 10);
}

#[test]
fn derivative_records_transport_and_receipt_evidence() {
    let canonical = TempDir::new("source-evidence-input").unwrap();
    let output = TempDir::new("source-evidence-output").unwrap();
    canonical_fixture(canonical.path());
    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert!(
        built
            .derivative
            .directory
            .join("sources.ndjson.zst")
            .is_file(),
        "accepted, rejected and ignored deliveries lose their connection identity"
    );
    let manifest = serde_json::to_value(&built.derivative.manifest).unwrap();
    assert!(
        manifest["source_receipt"]["document"].is_string(),
        "the derivative loses receipt-bound lane and clock evidence"
    );
    let input = PinnedDerivative {
        directory: built.derivative.directory,
        pin: built.derivative.pin,
    };
    let mut reader = open_pinned(&input, &ReadLimits::default()).unwrap();
    assert!(reader.metadata().supports_source_evidence());
    for count in [2, 0, 1] {
        let delivery = reader.next_delivery().unwrap().unwrap();
        assert_eq!(delivery.connection_epoch(), Some("epoch"));
        assert_eq!(delivery.records().len(), count);
    }
    assert!(reader.next_delivery().unwrap().is_none());
    assert!(
        reader
            .finish()
            .unwrap()
            .metadata()
            .supports_source_evidence()
    );
}

#[test]
fn frozen_profile1_exact_pin_and_missing_capability() {
    let root = TempDir::new("frozen-profile1").unwrap();
    let address = "5b2a4358be376144d898f0c0671b25c23dc2f8de946d16cc049b3b9f92685ea4";
    let directory = root.path().join(address);
    fs::create_dir(&directory).unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/profile1");
    for name in [
        "events.ndjson.zst",
        "rejects.ndjson.zst",
        "manifest.json",
        "receipt.json",
    ] {
        fs::copy(fixture.join(name), directory.join(name)).unwrap();
    }
    let pin = DerivativePin {
        derivative_address: address.into(),
        receipt_sha256: Sha256::from_hex(
            "4ecc6f2b25224e2988cb2879575fa4d8800a5c5d4dc7470dbbaba518d29fe5b8",
        )
        .unwrap(),
    };
    assert_eq!(verify_derivative(&directory).unwrap().pin, pin);
    let old_receipt = fs::read_to_string(directory.join("receipt.json")).unwrap();
    let extra = old_receipt.replacen(
        "\"receipt_version\":1",
        "\"receipt_version\":1,\"sources\":null",
        1,
    );
    assert!(
        verify::decode_receipt_document(extra.as_bytes(), &directory.join("receipt.json")).is_err()
    );
    let old_manifest = fs::read_to_string(directory.join("manifest.json")).unwrap();
    let extra = old_manifest.replacen(
        "\"certified\":true",
        "\"certified\":true,\"document\":null",
        1,
    );
    assert!(
        verify::decode_canonical_document::<crate::profile1::Manifest>(
            extra.as_bytes(),
            &directory.join("manifest.json")
        )
        .is_err()
    );
    let mut reader = open_pinned(
        &PinnedDerivative {
            directory,
            pin: pin.clone(),
        },
        &ReadLimits::default(),
    )
    .unwrap();
    assert!(!reader.metadata().supports_source_evidence());
    assert!(reader.metadata().coverage().is_none());
    let mut positions = Vec::new();
    while let Some(delivery) = reader.next_delivery().unwrap() {
        assert_eq!(delivery.connection_epoch(), None);
        positions.push((
            delivery.header().address().canonical_seq(),
            delivery.records().len(),
        ));
    }
    assert_eq!(positions, [(1, 2), (2, 0), (3, 1)]);
    assert_eq!(reader.finish().unwrap().metadata().pin(), &pin);
}

#[test]
fn receipt_evidence_rejects_tampering_and_inconsistent_upstream_claims() {
    let canonical = TempDir::new("coverage-validation").unwrap();
    canonical_fixture(canonical.path());
    let document =
        fs::read_to_string(window_directory(canonical.path(), 0).join("receipt.json")).unwrap();
    let baseline = SourceReceipt {
        window_start_ns: 0,
        window_end_ns: 10,
        byte_length: document.len() as u64,
        sha256: Sha256::digest(document.as_bytes()),
        certified: true,
        document: Some(document.clone()),
    };
    assert!(CoverageEvidence::from_source(&baseline).is_ok());
    let mut changed = baseline.clone();
    changed.document.as_mut().unwrap().push(' ');
    assert_eq!(
        CoverageEvidence::from_source(&changed).unwrap_err(),
        "source receipt document identity mismatch"
    );
    for mutation in [
        "expected",
        "present",
        "missing",
        "invalid",
        "clock",
        "empty",
        "count",
        "sequence",
        "unknown",
        "unrecorded_clock",
    ] {
        let mut receipt: Value = serde_json::from_str(&document).unwrap();
        match mutation {
            "expected" => receipt["expected_lanes"] = json!(["polymarket", "absent"]),
            "present" => receipt["present_lanes"] = json!([]),
            "missing" => {
                receipt["missing_lanes"] =
                    json!([{"lane":"polymarket","reason":"lane_missing","detail":null}])
            }
            "invalid" => {
                receipt["invalid_lanes"] =
                    json!([{"lane":"other","reason":"guessed","detail":"broken"}])
            }
            "clock" => {
                receipt["clock_faults"] = json!([{"lane":"polymarket","window_start_ns":1,"previous_visible_ns":3,"observed_visible_ns":5}])
            }
            "empty" => receipt["inputs"] = json!([]),
            "count" => receipt["inputs"][0]["line_count"] = json!(2),
            "sequence" => receipt["first_canonical_seq"] = json!(2),
            "unknown" => receipt["invented"] = json!(true),
            "unrecorded_clock" => {
                receipt.as_object_mut().unwrap().remove("clock_faults");
            }
            _ => unreachable!(),
        }
        let mut source = baseline.clone();
        let altered = serde_json::to_string(&receipt).unwrap();
        source.sha256 = Sha256::digest(altered.as_bytes());
        source.byte_length = altered.len() as u64;
        source.document = Some(altered);
        assert!(
            CoverageEvidence::from_source(&source).is_err(),
            "{mutation}"
        );
    }
}

#[test]
fn clock_quarantine_is_walkable_but_observation_must_match_delivery() {
    for observed in [1, 2] {
        let canonical = TempDir::new("clock-coverage").unwrap();
        let output = TempDir::new("clock-output").unwrap();
        canonical_fixture(canonical.path());
        let path = window_directory(canonical.path(), 0).join("receipt.json");
        let mut receipt: CanonicalReceipt =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        receipt.certified = false; // complete inventory, quarantined clock
        receipt.clock_faults.push(indexer_finalize::ClockFault {
            window_start_ns: 0,
            lane: "polymarket".into(),
            previous_visible_ns: 9,
            observed_visible_ns: observed,
        });
        fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&receipt).unwrap()),
        )
        .unwrap();
        let result = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
        );
        if observed == 1 {
            let built = result.unwrap();
            let mut reader = open_pinned(
                &PinnedDerivative {
                    directory: built.derivative.directory,
                    pin: built.derivative.pin,
                },
                &ReadLimits::default(),
            )
            .unwrap();
            assert!(!reader.metadata().manifest().source_receipt.certified);
            assert_eq!(reader.metadata().coverage().unwrap().faults().len(), 1);
            while reader.next_delivery().unwrap().is_some() {}
            reader.finish().unwrap();
        } else {
            assert_eq!(
                result.unwrap_err(),
                BuildError::Verification(
                    "source clock diagnosis disagrees with first delivery".into()
                )
            );
            assert!(output_directories(output.path()).is_empty());
        }
    }
}

fn canonical_fixture_count(root: &Path, count: i64, window_end_ns: u64) {
    let directory = window_directory(root, 0);
    fs::create_dir_all(&directory).unwrap();
    let mut evidence = Vec::new();
    let mut provenance = Vec::new();
    for seq in 1..=count {
        let encoded = envelope(seq);
        let view = indexer_types::EnvelopeView::parse(&encoded).unwrap();
        evidence.extend_from_slice(&encoded);
        provenance.extend_from_slice(
            format!(
                "{}\n",
                json!({
                    "canonical_seq": seq,
                    "lane_id": "polymarket",
                    "source_segment_sha256": SOURCE_SHA,
                    "source_line_number": seq,
                    "record_id": view.record_id.as_str(),
                    "content_hash": indexer_types::ContentHash::hash(view.raw_payload.as_bytes()).to_hex(),
                    "continuity_verdict": "unsequenced_venue",
                    "visible_tie_group": null,
                })
            )
            .as_bytes(),
        );
    }
    let receipt = CanonicalReceipt {
        receipt_version: 1,
        window_start_ns: 0,
        window_end_ns,
        completeness: "complete".to_owned(),
        certified: true,
        expected_lanes: vec!["polymarket".to_owned()],
        present_lanes: vec!["polymarket".to_owned()],
        unexpected_lanes: Vec::new(),
        missing_lanes: Vec::new(),
        invalid_lanes: Vec::new(),
        finalization_deadline_seconds: 300,
        deadline_expired: false,
        finalized_at_ns: window_end_ns,
        inputs: vec![InputSegment {
            lane: "polymarket".to_owned(),
            data_file: "source.ndjson".to_owned(),
            segment_index: 0,
            line_count: count as u64,
            sha256: SOURCE_SHA.to_owned(),
            first_delivery_index: Some(1),
            last_delivery_index: Some(count as u64),
        }],
        evidence: encoded_output(&directory, "evidence.ndjson.zst", &evidence),
        provenance: encoded_output(&directory, "provenance.ndjson.zst", &provenance),
        first_canonical_seq: Some(1),
        last_canonical_seq: Some(count),
        carried: Default::default(),
        clock_faults: Vec::new(),
        finalizer_version: 1,
    };
    let mut bytes = serde_json::to_vec_pretty(&receipt).unwrap();
    bytes.push(b'\n');
    fs::write(directory.join("receipt.json"), bytes).unwrap();
}

fn output_directories(root: &Path) -> Vec<std::path::PathBuf> {
    let window = root.join("window=0");
    if !window.is_dir() {
        return Vec::new();
    }
    fs::read_dir(window)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| !entry.file_name().to_string_lossy().starts_with('.'))
        .map(|entry| entry.path())
        .collect()
}

fn event_indexes(derivative: &VerifiedDerivative) -> Vec<(i64, u32)> {
    let output = &derivative.manifest.events;
    let file = fs::File::open(derivative.directory.join("events.ndjson.zst")).unwrap();
    let logical = CodecLogical {
        sha256: output.logical.sha256.as_hex(),
        byte_length: output.logical.byte_length,
        line_count: output.logical.line_count,
    };
    let stored = CodecStored {
        sha256: output.stored.sha256.as_hex(),
        byte_length: output.stored.byte_length,
    };
    let decoder =
        StreamingDecoder::new(file, &logical, Some(&stored), Some(logical.byte_length)).unwrap();
    let mut reader = BufReader::new(decoder);
    let mut result = Vec::new();
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line).unwrap() != 0 {
        let record =
            replay_domain::SegmentRecord::from_canonical_json(&line[..line.len() - 1]).unwrap();
        result.push((
            record.header().address().canonical_seq(),
            record.header().address().event_index(),
        ));
        line.clear();
    }
    reader.into_inner().finish().unwrap();
    result
}

#[test]
fn verifier_requires_zero_based_contiguous_child_indexes() {
    assert!(super::verify::verify_event_order(None, (1, 0)).is_ok());
    assert!(super::verify::verify_event_order(Some((1, 0)), (1, 1)).is_ok());
    assert!(super::verify::verify_event_order(Some((1, 1)), (3, 0)).is_ok());
    assert!(super::verify::verify_event_order(None, (1, 1)).is_err());
    assert!(super::verify::verify_event_order(Some((1, 0)), (2, 1)).is_err());
    assert!(super::verify::verify_event_order(Some((2, 0)), (1, 0)).is_err());
}

fn first_reject_json(derivative: &VerifiedDerivative) -> Vec<u8> {
    let output = &derivative.manifest.rejects;
    let file = fs::File::open(derivative.directory.join("rejects.ndjson.zst")).unwrap();
    let logical = CodecLogical {
        sha256: output.logical.sha256.as_hex(),
        byte_length: output.logical.byte_length,
        line_count: output.logical.line_count,
    };
    let stored = CodecStored {
        sha256: output.stored.sha256.as_hex(),
        byte_length: output.stored.byte_length,
    };
    let decoder =
        StreamingDecoder::new(file, &logical, Some(&stored), Some(logical.byte_length)).unwrap();
    let mut reader = BufReader::new(decoder);
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line).unwrap();
    line.pop();
    line
}

#[test]
fn streams_zero_many_and_rejects_then_commits_a_verified_derivative() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let mut normalizer = FakeNormalizer::new(FakeMode::Normal);
    let selection = indexer_finalize::select_canonical_windows(
        canonical.path(),
        0,
        10,
        indexer_finalize::SelectionPolicy {
            certified: indexer_finalize::CertifiedPolicy::AllowUncertified,
            lower_bound: indexer_finalize::LowerBoundPolicy::RequireWindowBoundary,
        },
    )
    .unwrap();
    let built = materialize_window(selection, output.path(), &spec(), &mut normalizer).unwrap();

    assert_eq!(built.disposition, BuildDisposition::Committed);
    assert!(normalizer.finished);
    assert_eq!(
        built.derivative.manifest.counts,
        DerivativeCounts {
            input_records: 3,
            accepted_source_records: 1,
            accepted_events: 2,
            rejected_source_records: 1,
            normalization_fault_events: 1,
            intentionally_ignored_records: 1,
        }
    );
    assert_eq!(event_indexes(&built.derivative), [(1, 0), (1, 1), (3, 0)]);
    assert_eq!(built.derivative.pin.derivative_address.len(), 64);
    assert_eq!(built.derivative.pin.receipt_sha256.as_bytes().len(), 32);
    assert!(built.derivative.directory.join("receipt.json").is_file());
}

#[test]
fn verifier_rejects_rehashed_inflated_input_and_accepted_source_counts() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();

    let manifest_path = built.derivative.directory.join("manifest.json");
    let mut manifest = built.derivative.manifest.clone();
    manifest.counts.input_records += 1;
    manifest.counts.accepted_source_records += 1;
    let mut manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    manifest_bytes.push(b'\n');
    fs::write(&manifest_path, &manifest_bytes).unwrap();

    let receipt_path = built.derivative.directory.join("receipt.json");
    let mut receipt = built.derivative.receipt.clone();
    receipt.manifest.byte_length = manifest_bytes.len() as u64;
    receipt.manifest.sha256 = Sha256::digest(&manifest_bytes);
    let mut receipt_bytes = serde_json::to_vec(&receipt).unwrap();
    receipt_bytes.push(b'\n');
    fs::write(receipt_path, receipt_bytes).unwrap();

    let error = verify_derivative(&built.derivative.directory).unwrap_err();
    assert_eq!(
        error,
        "verified derivative lines disagree with manifest counts"
    );
}

#[test]
fn verifier_rejects_mismatched_child_source_header() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    let directory = &built.derivative.directory;
    let output = &built.derivative.manifest.events;
    let logical = CodecLogical {
        sha256: output.logical.sha256.as_hex(),
        byte_length: output.logical.byte_length,
        line_count: output.logical.line_count,
    };
    let stored = CodecStored {
        sha256: output.stored.sha256.as_hex(),
        byte_length: output.stored.byte_length,
    };
    let decoder = StreamingDecoder::new(
        File::open(directory.join("events.ndjson.zst")).unwrap(),
        &logical,
        Some(&stored),
        Some(logical.byte_length),
    )
    .unwrap();
    let mut lines = BufReader::new(decoder);
    let mut payload = Vec::new();
    let mut index = 0;
    let mut line = String::new();
    while lines.read_line(&mut line).unwrap() != 0 {
        let text = line.trim_end_matches('\n').to_owned();
        let text = if index == 1 {
            text.replace("\"lane\":\"polymarket\"", "\"lane\":\"other\"")
        } else {
            text
        };
        payload.extend_from_slice(text.as_bytes());
        payload.push(b'\n');
        index += 1;
        line.clear();
    }
    lines.into_inner().finish().unwrap();
    let result = encode_stream(
        Cursor::new(payload),
        File::create(directory.join("events.ndjson.zst")).unwrap(),
        DEFAULT_ZSTD_LEVEL,
    )
    .unwrap();
    let events = compressed_output("events.ndjson.zst", result).unwrap();
    let mut manifest = built.derivative.manifest.clone();
    manifest.events = events.clone();
    let bytes = canonical_document(&manifest).unwrap();
    fs::write(directory.join("manifest.json"), &bytes).unwrap();
    let mut receipt = built.derivative.receipt.clone();
    receipt.events = events;
    receipt.manifest.sha256 = Sha256::digest(&bytes);
    receipt.manifest.byte_length = bytes.len() as u64;
    fs::write(
        directory.join("receipt.json"),
        canonical_document(&receipt).unwrap(),
    )
    .unwrap();
    assert!(
        verify_derivative(directory).is_err(),
        "different source lanes within one delivery must fail"
    );
}

#[test]
fn identical_retry_is_noop_and_divergent_same_address_conflicts() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let first = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    let retry = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert_eq!(retry.disposition, BuildDisposition::VerifiedNoOp);
    assert_eq!(first.derivative.pin, retry.derivative.pin);

    let error = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Divergent),
    )
    .unwrap_err();
    assert!(matches!(error, BuildError::Conflict(_)));
}

#[test]
fn fatal_normalizer_failures_and_panics_commit_nothing() {
    for mode in [FakeMode::FailRecord, FakeMode::Panic, FakeMode::FailFinish] {
        let canonical = TempDir::new("canonical").unwrap();
        let output = TempDir::new("normalized").unwrap();
        canonical_fixture(canonical.path());
        let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            build_window(
                canonical.path(),
                output.path(),
                0,
                10,
                &spec(),
                &mut FakeNormalizer::new(mode),
            )
        }))
        .expect("materializer catches adapter panic");
        assert!(result.is_err());
        assert!(output_directories(output.path()).is_empty());
    }
}

#[test]
fn invalid_candidate_is_verified_before_receipt_publication() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let error = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::UnpairedFault),
    )
    .unwrap_err();
    assert!(matches!(error, BuildError::Verification(_)));
    assert!(output_directories(output.path()).is_empty());
}

#[test]
fn mismatched_normalizer_descriptor_commits_nothing() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let mut normalizer = FakeNormalizer::new(FakeMode::Normal);
    normalizer.descriptor.config_sha256 = digest('e');
    let error = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut normalizer,
    )
    .unwrap_err();
    assert!(matches!(error, BuildError::InvalidSpec(_)));
    assert!(output_directories(output.path()).is_empty());
}

#[test]
fn audit_truncation_commits_nothing() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let path = window_directory(canonical.path(), 0).join("evidence.ndjson.zst");
    let mut bytes = fs::read(&path).unwrap();
    bytes.pop();
    fs::write(path, bytes).unwrap();
    let error = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap_err();
    assert!(matches!(error, BuildError::Audit(_)));
    assert!(output_directories(output.path()).is_empty());
}

#[test]
fn address_binds_every_version_and_policy_input() {
    let source = SourceReceipt {
        window_start_ns: 0,
        window_end_ns: 10,
        byte_length: 100,
        sha256: digest('a'),
        certified: true,
        document: None,
    };
    let mut base = spec();
    base.normalized_schema_version = replay_domain::SEGMENT_SCHEMA_V3;
    let base_address = derivative_address_versions(&source, &base, 1, 1, 1).unwrap();
    assert_eq!(
        base_address,
        "71df204dafc347cee916dcf38a9ffcc4b765f2bd612e5cbc65300885f35268b0"
    );
    // A newer writer selection must not retarget historical address verification.
    assert_eq!(
        derivative_address_versions(&source, &base, 1, 1, 1).unwrap(),
        base_address
    );
    for versions in [(2, 1, 1), (1, 2, 1), (1, 1, 2)] {
        assert_ne!(
            derivative_address_versions(&source, &base, versions.0, versions.1, versions.2)
                .unwrap(),
            base_address,
        );
    }
    let mut variants = Vec::new();
    let mut changed = base.clone();
    changed.normalized_schema_version += 1;
    variants.push(derivative_address(&source, &changed).unwrap());
    changed = base.clone();
    changed.normalizer_bundle_sha256 = digest('e');
    variants.push(derivative_address(&source, &changed).unwrap());
    changed = base.clone();
    changed.normalizer_config_sha256 = digest('e');
    variants.push(derivative_address(&source, &changed).unwrap());
    changed = base.clone();
    changed.policy.policy_sha256 = digest('e');
    variants.push(derivative_address(&source, &changed).unwrap());
    changed = base.clone();
    changed.policy.effective_until_ns = Some(11);
    variants.push(derivative_address(&source, &changed).unwrap());
    let mut changed_source = source;
    changed_source.sha256 = digest('f');
    variants.push(derivative_address(&changed_source, &base).unwrap());
    assert!(variants.iter().all(|address| address != &base_address));
    assert_eq!(
        variants
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        variants.len()
    );
}

#[test]
fn crash_boundaries_recover_and_receipt_rename_is_commit_point() {
    for point in [
        Checkpoint::FramesFinished,
        Checkpoint::FilesSynced,
        Checkpoint::BeforeManifestSerialization,
        Checkpoint::CandidateVerified,
        Checkpoint::DirectoryPublished,
        Checkpoint::ReceiptSynced,
        Checkpoint::ReceiptRenamed,
    ] {
        let canonical = TempDir::new("canonical").unwrap();
        let output = TempDir::new("normalized").unwrap();
        canonical_fixture(canonical.path());
        let mut fired = false;
        let selection = indexer_finalize::select_canonical_windows(
            canonical.path(),
            0,
            10,
            indexer_finalize::SelectionPolicy {
                certified: indexer_finalize::CertifiedPolicy::AllowUncertified,
                lower_bound: indexer_finalize::LowerBoundPolicy::RequireWindowBoundary,
            },
        )
        .unwrap();
        let result = build_window_inner(
            selection,
            output.path(),
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
            |current| {
                if current == point {
                    fired = true;
                    return Err(if current == Checkpoint::BeforeManifestSerialization {
                        BuildError::Serialization("injected".to_owned())
                    } else {
                        BuildError::Io("injected crash".to_owned())
                    });
                }
                Ok(())
            },
        );
        assert!(fired);
        assert!(result.is_err());
        let committed = output_directories(output.path());
        if point == Checkpoint::ReceiptRenamed {
            assert_eq!(committed.len(), 1);
            verify_derivative(&committed[0]).unwrap();
        } else {
            assert!(
                committed.is_empty() || !committed[0].join("receipt.json").exists(),
                "no pre-marker checkpoint may commit"
            );
        }
        let recovered = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
        )
        .unwrap();
        verify_derivative(&recovered.derivative.directory).unwrap();
    }
}

#[test]
fn startup_prunes_only_abandoned_stages_across_windows() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let old_window = output.path().join("window=99");
    fs::create_dir(&old_window).unwrap();
    let address = "a".repeat(64);
    let orphan = old_window.join(format!(".{address}.123.0.open"));
    fs::create_dir(&orphan).unwrap();
    fs::write(
        orphan.join("events.ndjson.zst.open"),
        b"torn frame, not decodable",
    )
    .unwrap();

    let active_address = "b".repeat(64);
    let active = old_window.join(format!(".{active_address}.456.0.open"));
    fs::create_dir(&active).unwrap();
    let active_lock = acquire_lock(&old_window, &active_address).unwrap();
    let committed = old_window.join(&address);
    let marked_stage = old_window.join(format!(".{address}.123.1.open"));
    let unrelated = old_window.join(".unrelated.open");
    for directory in [&active, &committed, &marked_stage, &unrelated] {
        fs::create_dir_all(directory).unwrap();
        fs::write(directory.join("keep"), b"unchanged").unwrap();
    }
    fs::write(committed.join("receipt.json"), b"commit marker").unwrap();
    fs::write(marked_stage.join("receipt.json"), b"never delete a marker").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            &unrelated,
            old_window.join(format!(".{address}.123.2.open")),
        )
        .unwrap();
        std::os::unix::fs::symlink(&old_window, output.path().join("window=100")).unwrap();
    }

    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert!(
        !orphan.exists(),
        "startup must prune the abandoned private stage"
    );
    for directory in [&active, &committed, &marked_stage, &unrelated] {
        assert_eq!(fs::read(directory.join("keep")).unwrap(), b"unchanged");
    }
    verify_derivative(&built.derivative.directory).unwrap();
    drop(active_lock);
    build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert!(
        !active.exists(),
        "released ownership makes the old stage eligible"
    );
    assert!(old_window.join(format!(".{active_address}.lock")).exists());
}

#[test]
fn hard_killed_builder_leaves_stage_that_next_run_prunes() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    const CHILD_ROOT: &str = "REPLAY_MATERIALIZE_CRASH_TEST_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let selection = select_canonical_windows(
            &root.join("canonical"),
            0,
            10,
            SelectionPolicy {
                certified: CertifiedPolicy::AllowUncertified,
                lower_bound: LowerBoundPolicy::RequireWindowBoundary,
            },
        )
        .unwrap();
        build_window_inner(
            selection,
            &root.join("normalized"),
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
            |point| {
                if point == Checkpoint::FramesFinished {
                    fs::write(root.join("ready"), b"ready").unwrap();
                    thread::sleep(Duration::from_secs(30));
                    panic!("parent did not kill paused builder");
                }
                Ok(())
            },
        )
        .unwrap();
        panic!("child unexpectedly finished");
    }
    let root = TempDir::new("hard-kill").unwrap();
    let canonical = root.path().join("canonical");
    let output = root.path().join("normalized");
    fs::create_dir_all(&canonical).unwrap();
    canonical_fixture(&canonical);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::hard_killed_builder_leaves_stage_that_next_run_prunes",
            "--nocapture",
        ])
        .env(CHILD_ROOT, root.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !root.path().join("ready").exists() && start.elapsed() < Duration::from_secs(10) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "builder exited before checkpoint"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let ready = root.path().join("ready").exists();
    let window = output.join("window=0");
    if ready {
        let stages = sorted_directories(&window).unwrap();
        assert_eq!(stages.len(), 1);
        prune_abandoned_stages(&output, None).unwrap();
        assert!(stages[0].exists(), "a live builder must retain its stage");
    }
    child.kill().unwrap(); // SIGKILL on Unix: no Rust destructors run.
    assert!(!child.wait().unwrap().success());
    assert!(ready, "builder did not reach checkpoint before timeout");
    let stages = sorted_directories(&window).unwrap();
    assert_eq!(stages.len(), 1);
    assert!(stages[0].join("events.ndjson.zst.open").is_file());
    let built = build_window(
        &canonical,
        &output,
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert!(!stages[0].exists());
    verify_derivative(&built.derivative.directory).unwrap();
}

#[test]
fn concurrent_identical_builders_publish_one_derivative() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let canonical_path = canonical.path().to_path_buf();
    let output_path = output.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(2));
    let handles = (0..2)
        .map(|_| {
            let canonical_path = canonical_path.clone();
            let output_path = output_path.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                build_window(
                    &canonical_path,
                    &output_path,
                    0,
                    10,
                    &spec(),
                    &mut FakeNormalizer::new(FakeMode::Normal),
                )
                .unwrap()
                .disposition
            })
        })
        .collect::<Vec<_>>();
    let dispositions = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    assert!(dispositions.contains(&BuildDisposition::Committed));
    assert!(dispositions.contains(&BuildDisposition::VerifiedNoOp));
    assert_eq!(output_directories(output.path()).len(), 1);
}

#[test]
fn strict_reader_rejects_unknown_versions_fields_and_corrupt_frames() {
    let canonical = TempDir::new("canonical").unwrap();
    canonical_fixture(canonical.path());
    for mutation in ["version", "field"] {
        let output = TempDir::new("normalized").unwrap();
        let built = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
        )
        .unwrap();
        let path = built.derivative.directory.join("receipt.json");
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        if mutation == "version" {
            value["receipt_version"] = json!(999);
        } else {
            value["unknown"] = json!(true);
        }
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&value).unwrap()),
        )
        .unwrap();
        assert!(verify_derivative(&built.derivative.directory).is_err());
    }

    let output = TempDir::new("normalized").unwrap();
    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    let reject_json = first_reject_json(&built.derivative);
    let valid_reject = String::from_utf8(reject_json.clone()).unwrap();
    assert!(RejectRecord::from_canonical_json(valid_reject.as_bytes()).is_ok());
    for invalid_id in ["", "bad\\nrecord"] {
        let invalid_reject = valid_reject.replacen(
            "\"record_id\":\"record-2\"",
            &format!("\"record_id\":\"{invalid_id}\""),
            1,
        );
        assert_ne!(invalid_reject, valid_reject);
        assert!(serde_json::from_str::<RejectRecord>(&invalid_reject).is_err());
        assert!(RejectRecord::from_canonical_json(invalid_reject.as_bytes()).is_err());
    }
    let mut reject: Value = serde_json::from_slice(&reject_json).unwrap();
    reject["unknown"] = json!(true);
    assert!(
        RejectRecord::from_canonical_json(serde_json::to_string(&reject).unwrap().as_bytes())
            .is_err()
    );
    reject.as_object_mut().unwrap().remove("unknown");
    reject["reject_version"] = json!(999);
    assert!(
        RejectRecord::from_canonical_json(serde_json::to_string(&reject).unwrap().as_bytes())
            .is_err()
    );
    let mut manifest = serde_json::to_value(&built.derivative.manifest).unwrap();
    manifest["unknown"] = json!(true);
    assert!(serde_json::from_value::<DerivativeManifest>(manifest).is_err());
    let mut manifest = serde_json::to_value(&built.derivative.manifest).unwrap();
    manifest["normalizer_bundle_sha256"] = json!("B".repeat(64));
    assert!(serde_json::from_value::<DerivativeManifest>(manifest).is_err());

    let frame = built.derivative.directory.join("events.ndjson.zst");
    let mut bytes = fs::read(&frame).unwrap();
    bytes.push(0);
    fs::write(frame, bytes).unwrap();
    assert!(verify_derivative(&built.derivative.directory).is_err());
}

#[test]
fn changed_source_receipt_and_normalizer_versions_coexist() {
    let canonical = TempDir::new("canonical").unwrap();
    let output = TempDir::new("normalized").unwrap();
    canonical_fixture(canonical.path());
    let first = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    let mut newer = spec();
    newer.normalizer_bundle_sha256 = digest('e');
    let mut newer_normalizer = FakeNormalizer::new(FakeMode::Normal);
    newer_normalizer.descriptor.bundle_sha256 = digest('e');
    let second = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &newer,
        &mut newer_normalizer,
    )
    .unwrap();
    assert_ne!(first.derivative.pin, second.derivative.pin);
    assert_eq!(output_directories(output.path()).len(), 2);

    let receipt_path = window_directory(canonical.path(), 0).join("receipt.json");
    let mut receipt: Value = serde_json::from_slice(&fs::read(&receipt_path).unwrap()).unwrap();
    receipt["finalized_at_ns"] = json!(11);
    fs::write(
        receipt_path,
        format!("{}\n", serde_json::to_string_pretty(&receipt).unwrap()),
    )
    .unwrap();
    let third = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    assert_ne!(
        first.derivative.pin.derivative_address,
        third.derivative.pin.derivative_address
    );
    assert_eq!(output_directories(output.path()).len(), 3);
}

#[test]
fn large_synthetic_window_uses_the_same_streaming_path() {
    const RECORDS: i64 = 10_000;
    const END_NS: u64 = RECORDS as u64 + 1;
    let canonical = TempDir::new("canonical-large").unwrap();
    let output = TempDir::new("normalized-large").unwrap();
    canonical_fixture_count(canonical.path(), RECORDS, END_NS);
    let mut large_spec = spec();
    large_spec.policy.effective_until_ns = Some(END_NS);

    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        END_NS,
        &large_spec,
        &mut IgnoreAllNormalizer::new(),
    )
    .unwrap();

    assert_eq!(
        built.derivative.manifest.counts.input_records,
        RECORDS as u64
    );
    assert_eq!(
        built
            .derivative
            .manifest
            .counts
            .intentionally_ignored_records,
        RECORDS as u64
    );
    assert_eq!(built.derivative.manifest.events.logical.line_count, 0);
    assert_eq!(
        built.derivative.manifest.rejects.logical.line_count,
        RECORDS as u64
    );
}

#[test]
fn large_reject_window_pairs_faults_in_stream_order() {
    const RECORDS: i64 = 10_000;
    const END_NS: u64 = RECORDS as u64 + 1;
    let canonical = TempDir::new("canonical-rejects").unwrap();
    let output = TempDir::new("normalized-rejects").unwrap();
    canonical_fixture_count(canonical.path(), RECORDS, END_NS);
    let mut large_spec = spec();
    large_spec.policy.effective_until_ns = Some(END_NS);

    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        END_NS,
        &large_spec,
        &mut RejectAllNormalizer::new(),
    )
    .unwrap();

    assert_eq!(
        built.derivative.manifest.counts.rejected_source_records,
        RECORDS as u64
    );
    assert_eq!(
        built.derivative.manifest.counts.normalization_fault_events,
        RECORDS as u64
    );
    verify_derivative(&built.derivative.directory).unwrap();
}

#[test]
fn pinned_snapshot_races_and_post_verification_io_errors_fail_closed() {
    use crate::reader::{ReadCheckpoint, open_pinned_with_checkpoint};

    for stage in [
        ReadCheckpoint::MetadataCaptured,
        ReadCheckpoint::SnapshotCopied,
        ReadCheckpoint::ReaderOpened,
    ] {
        let canonical = TempDir::new("read-race-source").unwrap();
        let output = TempDir::new("read-race-output").unwrap();
        canonical_fixture(canonical.path());
        let built = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(FakeMode::Normal),
        )
        .unwrap();
        let input = PinnedDerivative {
            directory: built.derivative.directory,
            pin: built.derivative.pin,
        };
        let original = fs::read(input.directory.join("events.ndjson.zst")).unwrap();
        let result =
            open_pinned_with_checkpoint(&input, &ReadLimits::default(), |checkpoint, path| {
                if checkpoint == stage {
                    // After copy, destroy the ORIGINAL. After decoder open, inject
                    // a private-file I/O failure before its first delivery read.
                    let directory = if stage == ReadCheckpoint::SnapshotCopied {
                        &input.directory
                    } else {
                        path
                    };
                    fs::write(directory.join("events.ndjson.zst"), []).unwrap();
                }
            });
        if stage == ReadCheckpoint::MetadataCaptured {
            assert!(result.is_err());
        } else {
            let mut reader = result.unwrap();
            if stage == ReadCheckpoint::ReaderOpened {
                assert!(reader.next_delivery().is_err());
                assert_eq!(
                    reader.next_delivery().unwrap_err(),
                    "derivative reader is poisoned"
                );
                assert!(reader.finish().is_err());
            } else {
                let mut sequences = Vec::new();
                while let Some(delivery) = reader.next_delivery().unwrap() {
                    sequences.push(delivery.header().address().canonical_seq());
                }
                assert_eq!(sequences, [1, 2, 3]);
                assert_eq!(reader.finish().unwrap().metadata().pin(), &input.pin);
            }
        }
        fs::write(input.directory.join("events.ndjson.zst"), original).unwrap();
        let mut retry = open_pinned(&input, &ReadLimits::default()).unwrap();
        let mut sources = 0;
        while retry.next_delivery().unwrap().is_some() {
            sources += 1;
        }
        assert_eq!(sources, 3);
        assert_eq!(retry.finish().unwrap().metadata().pin(), &input.pin);
    }
}

#[test]
fn snapshot_root_is_used_without_fallback_and_cleaned_on_drop_or_failure() {
    use crate::reader::{ReadCheckpoint, open_pinned_with_checkpoint};
    let canonical = TempDir::new("scratch-source").unwrap();
    let output = TempDir::new("scratch-output").unwrap();
    let scratch = tempfile::tempdir().unwrap();
    canonical_fixture(canonical.path());
    let built = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
    )
    .unwrap();
    let input = PinnedDerivative {
        directory: built.derivative.directory,
        pin: built.derivative.pin,
    };
    let mut limits = ReadLimits {
        snapshot_root: Some(scratch.path().to_path_buf()),
        ..ReadLimits::default()
    };
    let reader = open_pinned_with_checkpoint(&input, &limits, |stage, path| {
        if stage == ReadCheckpoint::SnapshotCopied {
            assert_eq!(path.parent(), Some(scratch.path()));
            assert!(path.join("events.ndjson.zst").is_file());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    fs::metadata(path).unwrap().permissions().mode() & 0o777,
                    0o700
                );
            }
        }
    })
    .unwrap();
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 1);
    drop(reader);
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    // The snapshot was bound to the receipt as it was copied, and open runs no
    // decode pass, so a snapshot replaced afterwards fails on its first read.
    let mut reader = open_pinned_with_checkpoint(&input, &limits, |stage, path| {
        if stage == ReadCheckpoint::SnapshotCopied {
            fs::write(path.join("events.ndjson.zst"), []).unwrap();
        }
    })
    .unwrap();
    assert!(reader.next_delivery().is_err());
    assert!(reader.finish().is_err());
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
    limits.snapshot_root = Some(scratch.path().join("missing-volume"));
    assert!(open_pinned(&input, &limits).is_err());
    assert!(!limits.snapshot_root.as_ref().unwrap().exists());
    limits.snapshot_root = Some(input.directory.join("receipt.json"));
    assert!(open_pinned(&input, &limits).is_err());
}

#[test]
fn default_build_line_limit_includes_lf_and_fails_before_commit() {
    for extra in [0, 1] {
        let canonical = TempDir::new("line-limit-source").unwrap();
        let output = TempDir::new("line-limit-output").unwrap();
        canonical_fixture_count(canonical.path(), 1, 10);
        let result = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(FakeMode::ControlLineBytes(
                ReadLimits::default().max_line_bytes as usize + extra,
            )),
        );
        if extra == 0 {
            let built = result.unwrap();
            assert_eq!(
                built.derivative.manifest.events.logical.byte_length,
                ReadLimits::default().max_line_bytes
            );
            verify_derivative(&built.derivative.directory).unwrap();
        } else {
            assert!(
                matches!(result, Err(BuildError::Verification(ref message)) if message == "normalized line exceeds read limit")
            );
            assert!(output_directories(output.path()).is_empty());
        }
    }
}

fn fixture_selection(root: &Path) -> indexer_finalize::CanonicalSelection {
    indexer_finalize::select_canonical_windows(
        root,
        0,
        10,
        indexer_finalize::SelectionPolicy {
            certified: indexer_finalize::CertifiedPolicy::AllowUncertified,
            lower_bound: indexer_finalize::LowerBoundPolicy::RequireWindowBoundary,
        },
    )
    .unwrap()
}

#[test]
fn staged_bytes_changed_after_writing_fail_the_stored_identity_check() {
    let canonical = TempDir::new("tamper-source").unwrap();
    let output = TempDir::new("tamper-output").unwrap();
    canonical_fixture(canonical.path());
    let window_root = output.path().join("window=0");
    let result = build_window_inner(
        fixture_selection(canonical.path()),
        output.path(),
        &spec(),
        &mut FakeNormalizer::new(FakeMode::Normal),
        |point| {
            if point == Checkpoint::FilesSynced {
                let stage = fs::read_dir(&window_root)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| path.is_dir() && path.extension().is_some_and(|e| e == "open"))
                    .unwrap();
                let mut sink = OpenOptions::new()
                    .append(true)
                    .open(stage.join("events.ndjson.zst"))
                    .unwrap();
                sink.write_all(b"\0").unwrap();
            }
            Ok(())
        },
    );
    assert_eq!(
        result.unwrap_err(),
        BuildError::Verification("staged events.ndjson.zst disagrees with the receipt".into())
    );
    assert!(output_directories(output.path()).is_empty());
}

#[test]
fn every_committed_build_passes_the_full_independent_verifier() {
    // Fresh builds skip the full re-read, so the full verifier runs here over
    // writer output instead: a writer bug fails CI rather than production.
    let modes = [FakeMode::Normal, FakeMode::Divergent];
    for mode in modes {
        let canonical = TempDir::new("independent-source").unwrap();
        let output = TempDir::new("independent-output").unwrap();
        canonical_fixture(canonical.path());
        let built = build_window(
            canonical.path(),
            output.path(),
            0,
            10,
            &spec(),
            &mut FakeNormalizer::new(mode),
        )
        .unwrap();
        let verified = verify_derivative(&built.derivative.directory).unwrap();
        assert_eq!(verified, built.derivative);
    }
}

// ---- Streaming pinned reads -------------------------------------------------
//
// Pinned reads bind stored bytes while copying the snapshot, then run every
// semantic check in one decode pass per file while records are traversed.
// Records may stream before a late violation is found; completion may not.

const STREAM_RECORDS: i64 = 64;
const STREAM_FILES: [&str; 3] = [
    "events.ndjson.zst",
    "rejects.ndjson.zst",
    "sources.ndjson.zst",
];

/// A window of `STREAM_RECORDS` rejected sources: one fault event, one parse
/// reject and one source record per delivery, so every output has many lines.
fn reject_window(output: &Path) -> (TempDir, VerifiedDerivative) {
    let canonical = TempDir::new("stream-source").unwrap();
    let end_ns = STREAM_RECORDS as u64 + 1;
    canonical_fixture_count(canonical.path(), STREAM_RECORDS, end_ns);
    let mut window_spec = spec();
    window_spec.policy.effective_until_ns = Some(end_ns);
    let built = build_window(
        canonical.path(),
        output,
        0,
        end_ns,
        &window_spec,
        &mut RejectAllNormalizer::new(),
    )
    .unwrap();
    (canonical, built.derivative)
}

fn pinned(derivative: &VerifiedDerivative) -> PinnedDerivative {
    PinnedDerivative {
        directory: derivative.directory.clone(),
        pin: derivative.pin.clone(),
    }
}

fn output_of<'a>(manifest: &'a mut DerivativeManifest, file: &str) -> &'a mut CompressedOutput {
    match file {
        "events.ndjson.zst" => &mut manifest.events,
        "rejects.ndjson.zst" => &mut manifest.rejects,
        "sources.ndjson.zst" => manifest.sources.as_mut().unwrap(),
        _ => panic!("unknown output {file}"),
    }
}

/// Replaces one output's stored bytes and rebinds its stored identity (and its
/// logical identity when given) in both manifest and receipt, returning the new
/// pin. Corruption fixtures therefore pass every outer hash check.
fn republish(
    derivative: &VerifiedDerivative,
    file: &str,
    stored: &[u8],
    logical: Option<LogicalIdentity>,
) -> PinnedDerivative {
    let directory = &derivative.directory;
    fs::write(directory.join(file), stored).unwrap();
    let mut manifest = derivative.manifest.clone();
    let output = output_of(&mut manifest, file);
    output.stored = StoredIdentity {
        sha256: Sha256::digest(stored),
        byte_length: stored.len() as u64,
    };
    if let Some(logical) = logical {
        output.logical = logical;
    }
    let manifest_bytes = canonical_document(&manifest).unwrap();
    fs::write(directory.join("manifest.json"), &manifest_bytes).unwrap();
    let mut receipt = derivative.receipt.clone();
    receipt.events = manifest.events.clone();
    receipt.rejects = manifest.rejects.clone();
    receipt.sources = manifest.sources.clone();
    receipt.manifest.sha256 = Sha256::digest(&manifest_bytes);
    receipt.manifest.byte_length = manifest_bytes.len() as u64;
    let receipt_bytes = canonical_document(&receipt).unwrap();
    fs::write(directory.join("receipt.json"), &receipt_bytes).unwrap();
    PinnedDerivative {
        directory: directory.clone(),
        pin: DerivativePin {
            derivative_address: receipt.derivative_address,
            receipt_sha256: Sha256::digest(&receipt_bytes),
        },
    }
}

fn decoded_text(derivative: &VerifiedDerivative, file: &str) -> String {
    use std::io::Read as _;
    let mut manifest = derivative.manifest.clone();
    let output = output_of(&mut manifest, file);
    let logical = CodecLogical {
        sha256: output.logical.sha256.as_hex(),
        byte_length: output.logical.byte_length,
        line_count: output.logical.line_count,
    };
    let mut decoder = StreamingDecoder::new(
        fs::File::open(derivative.directory.join(file)).unwrap(),
        &logical,
        None,
        Some(logical.byte_length),
    )
    .unwrap();
    let mut text = String::new();
    decoder.read_to_string(&mut text).unwrap();
    decoder.finish().unwrap();
    text
}

/// Re-encodes one output after `change` and rebinds both of its identities.
fn reencode(
    derivative: &VerifiedDerivative,
    file: &str,
    change: impl FnOnce(&mut String),
) -> PinnedDerivative {
    let mut text = decoded_text(derivative, file);
    change(&mut text);
    let mut stored = Vec::new();
    let result = encode_stream(
        Cursor::new(text.into_bytes()),
        &mut stored,
        DEFAULT_ZSTD_LEVEL,
    )
    .unwrap();
    let logical = LogicalIdentity {
        sha256: Sha256::from_hex(&result.logical.sha256).unwrap(),
        byte_length: result.logical.byte_length,
        line_count: result.logical.line_count,
    };
    republish(derivative, file, &stored, Some(logical))
}

/// Drains a reader that must fail: it may expose a prefix, but the failure
/// poisons it and `finish` never mints a completion capability.
fn fails_without_completion(mut reader: VerifiedWindowReader) -> (usize, String) {
    let mut exposed = 0;
    let error = loop {
        match reader.next_delivery() {
            Ok(Some(_)) => exposed += 1,
            Ok(None) => panic!("corrupt window reached clean EOF"),
            Err(error) => break error,
        }
    };
    assert_eq!(
        reader.next_delivery().unwrap_err(),
        "derivative reader is poisoned"
    );
    assert_eq!(
        reader.finish().err().unwrap(),
        "derivative reader requires verified EOF before finish"
    );
    (exposed, error)
}

#[test]
fn pinned_open_runs_no_verification_pass_before_the_first_record() {
    let output = TempDir::new("stream-first-record").unwrap();
    let (_canonical, derivative) = reject_window(output.path());

    verify::probe::reset();
    let mut reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
    for file in STREAM_FILES {
        assert_eq!(
            verify::probe::lines(file),
            0,
            "{file} decoded before open returned"
        );
    }
    let first = reader.next_delivery().unwrap().unwrap();
    assert_eq!(first.header().address().canonical_seq(), 1);
    for file in STREAM_FILES {
        // One delivery plus at most one line of join lookahead.
        assert!(verify::probe::lines(file) <= 2, "{file} was pre-scanned");
    }
    let mut deliveries = 1;
    while reader.next_delivery().unwrap().is_some() {
        deliveries += 1;
    }
    assert_eq!(deliveries, STREAM_RECORDS);
    assert_eq!(reader.finish().unwrap().metadata().pin(), &derivative.pin);
    for file in STREAM_FILES {
        assert_eq!(
            verify::probe::opens(file),
            1,
            "{file} decoded more than once"
        );
        assert_eq!(verify::probe::lines(file), STREAM_RECORDS as u64, "{file}");
    }
}

#[test]
fn full_verifier_decodes_each_output_exactly_once() {
    let output = TempDir::new("stream-verifier").unwrap();
    let (_canonical, derivative) = reject_window(output.path());
    verify::probe::reset();
    assert_eq!(
        verify_derivative(&derivative.directory).unwrap(),
        derivative
    );
    for file in STREAM_FILES {
        assert_eq!(verify::probe::opens(file), 1, "{file}");
        assert_eq!(verify::probe::lines(file), STREAM_RECORDS as u64, "{file}");
    }
}

/// Formerly `stored_identity_is_bound_while_copying_before_any_decode`. The
/// pinned read no longer re-hashes stored bytes while copying (the install
/// boundary binds them by SHA-256, see `replay/jobs/bundle.py`
/// `_check_pinned_files` and its same-length tamper test), so a same-length
/// byte flip now passes the copy's exact-length check and is caught by the
/// Zstandard frame during traversal instead. It still never completes, and
/// the audit verifier still rejects it by stored digest.
#[test]
fn same_length_stored_corruption_poisons_the_read_and_fails_the_audit() {
    let output = TempDir::new("stream-stored").unwrap();
    let (_canonical, derivative) = reject_window(output.path());
    let path = derivative.directory.join("rejects.ndjson.zst");
    let mut bytes = fs::read(&path).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1; // same length, different stored digest
    fs::write(&path, bytes).unwrap();
    verify::probe::reset();
    let reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
    for file in STREAM_FILES {
        assert_eq!(verify::probe::lines(file), 0, "{file} decoded before open");
    }
    // Zstandard checks its content checksum at frame end, so the damaged block
    // may first decode to lines that fail a semantic check (or, in principle,
    // to plausible records released before EOF). Either way the attempt is
    // poisoned and cannot finish; downstream writers stage until `finish`.
    let (_, error) = fails_without_completion(reader);
    assert!(!error.is_empty());
    assert!(verify_derivative(&derivative.directory).is_err());
}

/// A length change is still refused before anything is decoded.
#[test]
fn stored_length_is_bound_while_copying_before_any_decode() {
    let output = TempDir::new("stream-stored-length").unwrap();
    let (_canonical, derivative) = reject_window(output.path());
    let path = derivative.directory.join("rejects.ndjson.zst");
    let mut bytes = fs::read(&path).unwrap();
    bytes.pop();
    fs::write(&path, bytes).unwrap();
    verify::probe::reset();
    assert_eq!(
        open_pinned(&pinned(&derivative), &ReadLimits::default())
            .err()
            .unwrap(),
        "snapshot stored length mismatch"
    );
    for file in STREAM_FILES {
        assert_eq!(
            verify::probe::opens(file),
            0,
            "{file} decoded before binding"
        );
    }
    assert!(verify_derivative(&derivative.directory).is_err());
}

/// The replay read's redundant work is gone: no decoder computes a SHA-256
/// identity and no line is re-encoded for comparison. The audit verifier over
/// the same derivative still does both, for every output and every line.
#[test]
fn pinned_read_neither_rehashes_nor_reencodes_but_the_audit_does() {
    let output = TempDir::new("stream-no-rehash").unwrap();
    let (_canonical, derivative) = reject_window(output.path());

    verify::probe::reset();
    let mut reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
    while reader.next_delivery().unwrap().is_some() {}
    reader.finish().unwrap();
    for file in STREAM_FILES {
        assert_eq!(verify::probe::opens(file), 1, "{file}");
        assert_eq!(verify::probe::hashed_opens(file), 0, "{file} was hashed");
    }
    assert_eq!(verify::probe::canonical_checks(), 0);

    verify::probe::reset();
    verify_derivative(&derivative.directory).unwrap();
    for file in STREAM_FILES {
        assert_eq!(verify::probe::hashed_opens(file), 1, "{file}");
    }
    assert_eq!(
        verify::probe::canonical_checks(),
        3 * STREAM_RECORDS as u64,
        "every event, reject and source line"
    );
}

/// The read hashes each stored (compressed) frame but not the decoded bytes.
/// A receipt rebound to a wrong logical digest over unchanged, valid bytes
/// therefore still reads identically and only the audit rejects it, while a
/// wrong stored digest fails the read itself, so the bytes Rust decodes are
/// always the pinned frame (no gap between the install hash and the open).
#[test]
fn logical_digest_mismatch_is_an_audit_finding_stored_mismatch_fails_the_read() {
    for (file, which) in [
        ("events.ndjson.zst", "logical"),
        ("sources.ndjson.zst", "logical"),
        ("rejects.ndjson.zst", "stored"),
    ] {
        let output = TempDir::new("stream-digest-only").unwrap();
        let (_canonical, derivative) = reject_window(output.path());
        let mut expected = Vec::new();
        let mut reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
        while let Some(delivery) = reader.next_delivery().unwrap() {
            expected.push(delivery);
        }
        reader.finish().unwrap();

        let stored = fs::read(derivative.directory.join(file)).unwrap();
        let mut manifest = derivative.manifest.clone();
        let mut logical = output_of(&mut manifest, file).logical.clone();
        let input = if which == "logical" {
            logical.sha256 = digest('0');
            republish(&derivative, file, &stored, Some(logical))
        } else {
            // republish always rebinds the stored identity to the bytes; forge
            // only its digest afterwards, keeping the exact stored length.
            let input = republish(&derivative, file, &stored, None);
            let receipt_path = input.directory.join("receipt.json");
            let manifest_path = input.directory.join("manifest.json");
            let mut manifest: DerivativeManifest =
                serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
            output_of(&mut manifest, file).stored.sha256 = digest('0');
            let manifest_bytes = canonical_document(&manifest).unwrap();
            fs::write(&manifest_path, &manifest_bytes).unwrap();
            let mut receipt: DerivativeReceipt =
                serde_json::from_slice(&fs::read(&receipt_path).unwrap()).unwrap();
            receipt.rejects = manifest.rejects.clone();
            receipt.manifest.sha256 = Sha256::digest(&manifest_bytes);
            receipt.manifest.byte_length = manifest_bytes.len() as u64;
            let receipt_bytes = canonical_document(&receipt).unwrap();
            fs::write(&receipt_path, &receipt_bytes).unwrap();
            PinnedDerivative {
                directory: input.directory,
                pin: DerivativePin {
                    derivative_address: receipt.derivative_address,
                    receipt_sha256: Sha256::digest(&receipt_bytes),
                },
            }
        };
        if which == "stored" {
            let read = (|| {
                let mut reader = open_pinned(&input, &ReadLimits::default())?;
                while reader.next_delivery()?.is_some() {}
                reader.finish().map(|_| ())
            })();
            let error = read.expect_err("a wrong stored digest fails the read");
            assert!(error.contains("sha256"), "{file}: {error}");
        } else {
            let mut reader = open_pinned(&input, &ReadLimits::default()).unwrap();
            let mut actual = Vec::new();
            while let Some(delivery) = reader.next_delivery().unwrap() {
                actual.push(delivery);
            }
            assert_eq!(reader.finish().unwrap().metadata().pin(), &input.pin);
            assert_eq!(actual, expected, "{file}");
        }
        let audit = verify_derivative(&input.directory).unwrap_err();
        assert!(audit.contains(file) && audit.contains("sha256"), "{audit}");
    }
}

/// The read decodes each line once without re-encoding it, so a
/// non-canonical spelling of valid records (bound to the pin) yields the same
/// records. Canonical encoding is a writer and audit property: the audit still
/// rejects it.
#[test]
fn noncanonical_spelling_reads_identically_but_fails_the_audit() {
    // Everything but the delivery's logical byte count, which the respacing changes.
    type Semantic = (
        replay_domain::EventHeader,
        Vec<SegmentRecord>,
        Option<RejectDisposition>,
        Option<String>,
    );
    fn semantic(delivery: SourceDelivery) -> Semantic {
        (
            delivery.header().clone(),
            delivery.records().to_vec(),
            delivery.disposition().cloned(),
            delivery.connection_epoch().map(str::to_owned),
        )
    }
    for file in STREAM_FILES {
        let output = TempDir::new("stream-noncanonical").unwrap();
        let (_canonical, derivative) = reject_window(output.path());
        let mut expected = Vec::new();
        let mut reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
        while let Some(delivery) = reader.next_delivery().unwrap() {
            expected.push(semantic(delivery));
        }
        reader.finish().unwrap();

        let input = reencode(&derivative, file, |text| {
            *text = text.replace("{\"", "{ \"");
        });
        let mut reader = open_pinned(&input, &ReadLimits::default()).unwrap();
        let mut actual = Vec::new();
        while let Some(delivery) = reader.next_delivery().unwrap() {
            actual.push(semantic(delivery));
        }
        reader.finish().unwrap();
        assert_eq!(actual, expected, "{file}");
        assert!(verify_derivative(&input.directory).is_err(), "{file}");
    }
}

#[test]
fn older_schema_derivatives_coexist_and_keep_their_exact_event_bytes() {
    for schema in [
        replay_domain::SEGMENT_SCHEMA_V3,
        replay_domain::SEGMENT_SCHEMA_V4,
    ] {
        older_schema_derivative_stays_readable(schema);
    }
}

fn older_schema_derivative_stays_readable(schema: u16) {
    struct Books(FakeNormalizer);
    impl Normalize for Books {
        fn descriptor(&self) -> &NormalizerDescriptor {
            self.0.descriptor()
        }
        fn normalize(
            &mut self,
            _: &indexer_finalize::JoinedCanonicalRecord,
        ) -> Result<Normalization, NormalizerError> {
            Ok(Normalization::Events(vec![SegmentEvent::Book(
                replay_domain::BookEvent::Full(
                    replay_domain::FullBook::new(
                        replay_domain::InstrumentId::new("kalshi:OLD").unwrap(),
                        replay_domain::ContractOrientation::Outcome,
                        vec![],
                        vec![],
                        None,
                        None,
                    )
                    .unwrap(),
                ),
            )]))
        }
        fn finish(&mut self) -> Result<(), NormalizerError> {
            Ok(())
        }
    }
    let canonical = TempDir::new("schema3-profile2-source").unwrap();
    let output = TempDir::new("schema3-profile2-output").unwrap();
    canonical_fixture(canonical.path());
    let current = build_window(
        canonical.path(),
        output.path(),
        0,
        10,
        &spec(),
        &mut Books(FakeNormalizer::new(FakeMode::Normal)),
    )
    .unwrap()
    .derivative;
    let mut old_text = decoded_text(&current, "events.ndjson.zst").replace(
        "\"schema_version\":5",
        &format!("\"schema_version\":{schema}"),
    );
    if schema == replay_domain::SEGMENT_SCHEMA_V3 {
        old_text = old_text.replace(",\"venue_time\":null", "");
    }
    let mut old_spec = spec();
    old_spec.normalized_schema_version = schema;
    let address =
        derivative_address_versions(&current.manifest.source_receipt, &old_spec, 1, 1, 2).unwrap();
    assert_ne!(address, current.pin.derivative_address);
    let directory = current.directory.parent().unwrap().join(&address);
    fs::create_dir(&directory).unwrap();
    for file in ["rejects.ndjson.zst", "sources.ndjson.zst"] {
        fs::copy(current.directory.join(file), directory.join(file)).unwrap();
    }
    let mut stored = Vec::new();
    let encoded = encode_stream(
        Cursor::new(old_text.as_bytes()),
        &mut stored,
        DEFAULT_ZSTD_LEVEL,
    )
    .unwrap();
    fs::write(directory.join("events.ndjson.zst"), stored).unwrap();
    let mut manifest = current.manifest.clone();
    manifest.derivative_address = address.clone();
    manifest.normalized_schema_version = schema;
    manifest.events.logical = LogicalIdentity {
        sha256: Sha256::from_hex(&encoded.logical.sha256).unwrap(),
        byte_length: encoded.logical.byte_length,
        line_count: encoded.logical.line_count,
    };
    manifest.events.stored = StoredIdentity {
        sha256: Sha256::from_hex(&encoded.stored.sha256).unwrap(),
        byte_length: encoded.stored.byte_length,
    };
    let manifest_bytes = canonical_document(&manifest).unwrap();
    fs::write(directory.join("manifest.json"), &manifest_bytes).unwrap();
    let mut receipt = current.receipt.clone();
    receipt.derivative_address = address.clone();
    receipt.normalized_schema_version = schema;
    receipt.events = manifest.events.clone();
    receipt.manifest.sha256 = Sha256::digest(&manifest_bytes);
    receipt.manifest.byte_length = manifest_bytes.len() as u64;
    let receipt_bytes = canonical_document(&receipt).unwrap();
    fs::write(directory.join("receipt.json"), &receipt_bytes).unwrap();
    let old = verify_derivative(&directory).unwrap();
    assert_eq!(old.manifest.normalized_schema_version, schema);
    assert_eq!(old.manifest.materializer_version, 2);
    let mut reader = open_pinned(&pinned(&old), &ReadLimits::default()).unwrap();
    let mut reconstructed = String::new();
    while let Some(delivery) = reader.next_delivery().unwrap() {
        for record in delivery.records() {
            assert_eq!(record.schema_version(), schema);
            reconstructed.push_str(&String::from_utf8(record.to_canonical_json()).unwrap());
            reconstructed.push('\n');
        }
    }
    reader.finish().unwrap();
    assert_eq!(reconstructed, old_text);
    assert_eq!(
        fs::read(directory.join("receipt.json")).unwrap(),
        receipt_bytes
    );
    assert_eq!(
        verify_derivative(&current.directory).unwrap().pin,
        current.pin
    );
}

/// What the single-pass read must still reject, after every outer identity
/// has been rebound so that only the read's own checks can catch it.
#[test]
fn pinned_read_still_rejects_malformed_unsupported_reordered_and_bad_frames() {
    /// (output file, expected error fragment, line rewrite)
    type Case = (&'static str, &'static str, fn(&mut String));
    let cases: [Case; 8] = [
        (
            "events.ndjson.zst",
            "normalized event schema disagrees with manifest",
            |text| {
                let start = text[..text.len() - 1].rfind('\n').unwrap() + 1;
                let last =
                    text[start..].replacen("\"schema_version\":5", "\"schema_version\":3", 1);
                text.replace_range(start.., &last);
            },
        ),
        (
            "events.ndjson.zst",
            "normalized events are not in canonical child order",
            |text| {
                *text = text.replacen("\"canonical_seq\":2,", "\"canonical_seq\":1,", 1);
            },
        ),
        ("events.ndjson.zst", "invalid normalized event", |text| {
            *text = text.replacen("{\"schema_version\":5", "{\"schema_version\":5,", 1);
        }),
        (
            "events.ndjson.zst",
            "unsupported segment schema version 99",
            |text| {
                let start = text[..text.len() - 1].rfind('\n').unwrap() + 1;
                let last =
                    text[start..].replacen("\"schema_version\":5", "\"schema_version\":99", 1);
                text.replace_range(start.., &last);
            },
        ),
        // Out-of-order sources. With one fault per source the join's pairing
        // check sees the reorder before the next line's order check does.
        (
            "events.ndjson.zst",
            "normalization fault events do not pair exactly with parse rejects",
            |text| {
                let mut lines: Vec<&str> = text.lines().collect();
                lines.swap(0, 1);
                *text = lines.join("\n") + "\n";
            },
        ),
        ("events.ndjson.zst", "invalid normalized event", |text| {
            *text = text.replacen(
                "{\"schema_version\":5",
                "{\"unknown\":0,\"schema_version\":5",
                1,
            );
        }),
        ("rejects.ndjson.zst", "decoding reject record", |text| {
            *text = text.replacen("{\"reject_version\":1", "{\"reject_version\":1,", 1);
        }),
        ("sources.ndjson.zst", "unknown field", |text| {
            *text = text.replacen(
                "{\"source_version\":1",
                "{\"unknown\":0,\"source_version\":1",
                1,
            );
        }),
    ];
    for (file, expected, change) in cases {
        let output = TempDir::new("stream-still-rejects").unwrap();
        let (_canonical, derivative) = reject_window(output.path());
        let input = reencode(&derivative, file, change);
        let reader = open_pinned(&input, &ReadLimits::default()).unwrap();
        let (_, error) = fails_without_completion(reader);
        assert!(error.contains(expected), "{file}: {error}");
        let audit = verify_derivative(&input.directory).unwrap_err();
        assert!(audit.contains(expected), "{file}: {audit}");
    }

    // Frame damage rebound to its stored identity still fails at the frame.
    for damage in ["truncated", "checksum"] {
        let output = TempDir::new("stream-still-rejects-frame").unwrap();
        let (_canonical, derivative) = reject_window(output.path());
        let mut stored = fs::read(derivative.directory.join("events.ndjson.zst")).unwrap();
        if damage == "truncated" {
            stored.truncate(stored.len() - 3);
        } else {
            let last = stored.len() - 1;
            stored[last] ^= 1;
        }
        let input = republish(&derivative, "events.ndjson.zst", &stored, None);
        let reader = open_pinned(&input, &ReadLimits::default()).unwrap();
        let (_, error) = fails_without_completion(reader);
        assert!(error.contains("events.ndjson.zst"), "{damage}: {error}");
    }
}

#[test]
fn late_semantic_corruption_streams_a_prefix_but_never_completes() {
    let output = TempDir::new("stream-late").unwrap();
    let (_canonical, derivative) = reject_window(output.path());
    let input = reencode(&derivative, "rejects.ndjson.zst", |text| {
        // Only the final parse reject stops binding its reject_id.
        let start = text[..text.len() - 1].rfind('\n').unwrap() + 1;
        let last = text[start..].replacen("synthetic_reject", "synthetic_rejecx", 1);
        text.replace_range(start.., &last);
    });
    let reader = open_pinned(&input, &ReadLimits::default()).unwrap();
    let (exposed, error) = fails_without_completion(reader);
    assert_eq!(
        error,
        "parse reject_id does not bind its source and parser result"
    );
    assert!(
        exposed > 0 && exposed < STREAM_RECORDS as usize,
        "{exposed}"
    );
    assert_eq!(verify_derivative(&input.directory).unwrap_err(), error);
}

#[test]
fn trailing_frame_rebound_to_its_stored_identity_fails_at_eof() {
    let output = TempDir::new("stream-trailing").unwrap();
    let (_canonical, derivative) = reject_window(output.path());
    let mut stored = fs::read(derivative.directory.join("events.ndjson.zst")).unwrap();
    stored.extend(stored.clone()); // a second complete, valid frame
    let input = republish(&derivative, "events.ndjson.zst", &stored, None);
    let reader = open_pinned(&input, &ReadLimits::default()).unwrap();
    let (exposed, error) = fails_without_completion(reader);
    assert_eq!(
        exposed, STREAM_RECORDS as usize,
        "every record precedes the EOF check"
    );
    assert!(error.contains("events.ndjson.zst"), "{error}");
    assert!(verify_derivative(&input.directory).is_err());
}

#[test]
fn streamed_deliveries_equal_an_independent_decode_of_the_window() {
    type Joined = (Vec<SegmentRecord>, Option<RejectDisposition>);
    for reject in [false, true] {
        let canonical = TempDir::new("stream-equal-source").unwrap();
        let output = TempDir::new("stream-equal").unwrap();
        let derivative = if reject {
            reject_window(output.path()).1
        } else {
            canonical_fixture(canonical.path());
            build_window(
                canonical.path(),
                output.path(),
                0,
                10,
                &spec(),
                &mut FakeNormalizer::new(FakeMode::Normal),
            )
            .unwrap()
            .derivative
        };
        // Independent oracle: decode each file and join by canonical sequence.
        let mut expected = std::collections::BTreeMap::<i64, Joined>::new();
        for line in decoded_text(&derivative, "events.ndjson.zst").lines() {
            let record = SegmentRecord::from_canonical_json(line.as_bytes()).unwrap();
            let seq = record.header().address().canonical_seq();
            expected.entry(seq).or_default().0.push(record);
        }
        for line in decoded_text(&derivative, "rejects.ndjson.zst").lines() {
            let record = RejectRecord::from_canonical_json(line.as_bytes()).unwrap();
            let seq = record.header().address().canonical_seq();
            expected.entry(seq).or_default().1 = Some(record.disposition().clone());
        }
        let epochs: Vec<String> = decoded_text(&derivative, "sources.ndjson.zst")
            .lines()
            .map(|line| {
                let value: Value = serde_json::from_str(line).unwrap();
                value["connection_epoch"].as_str().unwrap().to_owned()
            })
            .collect();
        let mut reader = open_pinned(&pinned(&derivative), &ReadLimits::default()).unwrap();
        let mut actual = std::collections::BTreeMap::<i64, Joined>::new();
        let mut actual_epochs = Vec::new();
        while let Some(delivery) = reader.next_delivery().unwrap() {
            actual_epochs.push(delivery.connection_epoch().unwrap().to_owned());
            actual.insert(
                delivery.header().address().canonical_seq(),
                (delivery.records().to_vec(), delivery.disposition().cloned()),
            );
        }
        let finished = reader.finish().unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual_epochs, epochs);
        assert_eq!(finished.metadata().pin(), &derivative.pin);
        assert_eq!(finished.metadata().manifest(), &derivative.manifest);
    }
}
