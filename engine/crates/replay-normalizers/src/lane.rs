//! Control records of a capture lane filled by several sockets.
//!
//! `splices/common/merged.py` writes one tape from all of them, so a socket coming
//! or going says nothing about any book. The two records that do say something name
//! the markets: `books_ended`, when no socket could carry them on, and
//! `subscription_updated`, for markets taken out without a reconnect.

use replay_domain::{BooksEndedCause, ControlEvent, InstrumentId};
use serde::Deserialize;
use serde_json::Value;

const EVENTS: [&str; 6] = [
    "books_ended",
    "books_requested",
    "socket_closed",
    "socket_opened",
    "socket_report",
    "subscription_updated",
];

#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
#[allow(dead_code)] // Naming a field is what checks it.
enum LaneControl {
    BooksEnded {
        asset_ids: Vec<String>,
    },
    SubscriptionUpdated {
        from_digest: Option<String>,
        to_digest: String,
        added: Vec<String>,
        removed: Vec<String>,
    },
    // Capture diagnostics. Their shape is checked, their content is not: an error
    // text is whatever the network library said, and must not invalidate a book.
    BooksRequested {
        socket: u64,
        reason: String,
        asset_ids: Vec<String>,
    },
    SocketOpened {
        socket: u64,
        sockets: u64,
        target_digest: String,
    },
    SocketClosed {
        socket: u64,
        reason: String,
        error_type: Option<String>,
        error: Option<String>,
        seconds_open: f64,
    },
    SocketReport {
        socket: u64,
        frames: u64,
        written: u64,
        trimmed: u64,
        repeats: u64,
        early: u64,
        holes: u64,
    },
}

/// The books this record ends (`None` when it ends none), or `Ok(None)` outside
/// this vocabulary.
pub(crate) fn lane_control(
    venue: &str,
    value: &Value,
) -> Option<Result<Option<ControlEvent>, &'static str>> {
    let event = value.get("event")?.as_str()?;
    if !EVENTS.contains(&event) {
        return None;
    }
    Some(match LaneControl::deserialize(value) {
        Ok(LaneControl::BooksEnded { asset_ids }) if asset_ids.is_empty() => {
            Err("invalid_control_asset_ids")
        }
        Ok(LaneControl::BooksEnded { asset_ids }) => {
            ended(venue, asset_ids, BooksEndedCause::ConnectionLost)
        }
        Ok(LaneControl::SubscriptionUpdated {
            from_digest,
            to_digest,
            added,
            removed,
        }) => {
            if to_digest.is_empty() || from_digest.is_some_and(|digest| digest.is_empty()) {
                Err("invalid_control_field")
            } else {
                // Added markets have no book yet, but their names must still be valid.
                ended(venue, added, BooksEndedCause::Unsubscribed)
                    .and_then(|_| ended(venue, removed, BooksEndedCause::Unsubscribed))
            }
        }
        Ok(
            LaneControl::BooksRequested { .. }
            | LaneControl::SocketOpened { .. }
            | LaneControl::SocketClosed { .. }
            | LaneControl::SocketReport { .. },
        ) => Ok(None),
        Err(error) if error.to_string().contains("unknown field") => Err("unknown_field"),
        Err(_) => Err("invalid_control_field"),
    })
}

fn ended(
    venue: &str,
    assets: Vec<String>,
    cause: BooksEndedCause,
) -> Result<Option<ControlEvent>, &'static str> {
    if assets.is_empty() {
        return Ok(None);
    }
    let mut instruments = Vec::with_capacity(assets.len());
    for asset in assets {
        if asset.is_empty() {
            return Err("invalid_control_asset_ids");
        }
        instruments.push(
            InstrumentId::new(format!("{venue}:{asset}"))
                .map_err(|_| "invalid_control_asset_ids")?,
        );
    }
    instruments.sort();
    if instruments.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("duplicate_control_asset_id");
    }
    Ok(Some(ControlEvent::BooksEnded { instruments, cause }))
}
