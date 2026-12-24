//! Closed normalized events, grouped by domain responsibility.

mod book;
mod control;
mod error;
mod fault;
mod identity;
mod provenance;
mod record;
mod schema3;
mod time;
mod trade;

pub use book::{
    AuditAnchor, BookDelta, BookEvent, BookKey, ContractOrientation, FullBook, Level, LevelChange,
    Side,
};
pub use control::{BooksEndedCause, ControlEvent};
pub use error::DomainError;
pub use fault::{FaultImpact, NormalizationFault};
pub use identity::{InstrumentId, LaneId};
pub use provenance::{CanonicalProvenance, ContinuityVerdict, EventAddress, EventHeader};
pub use record::{RawSegmentRecord, SegmentEvent, SegmentRecord};
pub use time::{EventKind, Resolution, VenueTime};
pub use trade::TradeEvent;

fn validate_text(value: &str, field: &'static str) -> Result<(), DomainError> {
    if value.is_empty() || value.chars().any(char::is_control) {
        Err(DomainError::Empty(field))
    } else {
        Ok(())
    }
}

fn validate_optional_text(value: &Option<String>, field: &'static str) -> Result<(), DomainError> {
    match value {
        Some(value) => validate_text(value, field),
        None => Ok(()),
    }
}
