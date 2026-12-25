use base64::{Engine, engine::general_purpose::STANDARD};
use canonical_normalizer::{
    CanonicalEnvelope, ConfigValue, Normalization, NormalizerConfigIdentity, NormalizerError,
    VenueAdapter,
};
use indexer_types::{RecordKind, Stream, Venue};
use replay_domain::{
    BookEvent, ConditionalMarketPrice, ContractOrientation::Outcome, ControlEvent, DecimalScale,
    EventKind, FullBook, InstrumentId, Level, PositiveQty, Qty, Resolution, SegmentEvent, Side,
    TradeEvent, VenueTime,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

type Parsed<T> = Result<T, &'static str>;

fn config(price: u8) -> NormalizerConfigIdentity {
    NormalizerConfigIdentity {
        schema_version: 1,
        variables: BTreeMap::from([
            ("price_scale".into(), ConfigValue::Unsigned(price.into())),
            ("quantity_scale".into(), ConfigValue::Unsigned(6)),
        ]),
    }
}
fn ignored(code: &str) -> Normalization {
    Normalization::Ignored {
        reason_code: code.into(),
    }
}
fn instrument(venue: Venue, id: &str) -> Parsed<InstrumentId> {
    let digits = if venue == Venue::Hyperliquid {
        id.strip_prefix('#').ok_or("invalid_coin")?
    } else {
        id
    };
    if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return Err("invalid_asset");
    }
    InstrumentId::new(format!("{}:{id}", venue.as_str())).map_err(|_| "invalid_asset")
}
fn time(value: &Value, kind: EventKind) -> Parsed<Option<VenueTime>> {
    let ns = value
        .as_u64()
        .and_then(|n| n.checked_mul(1_000_000))
        .ok_or("invalid_timestamp")?;
    VenueTime::new(Some(ns), Some(Resolution::Millisecond), Some(kind), None)
        .map(Some)
        .map_err(|_| "invalid_timestamp")
}
fn control(input: &CanonicalEnvelope<'_>) -> Parsed<Normalization> {
    let env = input.envelope();
    let data = input.payload();
    let epoch = env.connection_epoch.as_str().to_owned();
    if env.stream != Stream::Process || !matches!(env.kind, RecordKind::Control | RecordKind::Fault)
    {
        return Err("message_stream_mismatch");
    }
    let event = match data["event"].as_str() {
        Some("connection_opened") => {
            let mut instruments = Vec::new();
            for id in data["asset_ids"].as_array().ok_or("invalid_assets")? {
                let native = id.as_str().ok_or("invalid_asset")?;
                instruments.push(instrument(env.venue, native)?);
                if env.venue == Venue::Hyperliquid {
                    instruments.push(quote_id(native)?);
                }
            }
            ControlEvent::ConnectionOpened {
                epoch,
                instruments,
                delivers_deltas: env.venue == Venue::Hyperliquid,
                target_digest: data["target_digest"].as_str().map(str::to_owned),
            }
        }
        Some("connection_closed") => ControlEvent::ConnectionClosed { epoch },
        Some("connection_failed") => ControlEvent::ConnectionFailed {
            epoch,
            reason: "connection_failed".into(),
        },
        Some("subscription_sent" | "connection_closing" | "targets_unreadable") => {
            return Ok(ignored("capture_diagnostic"));
        }
        Some("subscription_changed" | "target_metadata_changed") => {
            let (before, after) = if data["event"] == "subscription_changed" {
                ("from_digest", "to_digest")
            } else {
                ("from_metadata_digest", "to_metadata_digest")
            };
            let from = data[before].as_str().map(str::to_owned);
            let to = data[after]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("missing_digest")?
                .to_owned();
            if data["event"] == "subscription_changed" {
                ControlEvent::SubscriptionChanged { from, to }
            } else {
                ControlEvent::MetadataChanged { from, to }
            }
        }
        _ => return Err("unknown_capture_control"),
    };
    Ok(Normalization::Events(vec![SegmentEvent::Control(event)]))
}

pub struct Predictfun;
impl VenueAdapter for Predictfun {
    const VENUE: Venue = Venue::Predictfun;
    const PARSER_VERSION: u32 = 1;
    const BUNDLE_ID: &'static str = "prediction-indexer/predictfun-normalizer/v1";
    fn config_identity(&self) -> NormalizerConfigIdentity {
        config(2)
    }
    fn normalize(
        &mut self,
        input: CanonicalEnvelope<'_>,
    ) -> Result<Normalization, NormalizerError> {
        let result = if input.envelope().stream == Stream::PublicBook
            && input.envelope().kind == RecordKind::VenueFrame
        {
            predict(input.payload())
        } else {
            control(&input)
        };
        Ok(result.unwrap_or_else(|code| input.reject(Self::PARSER_VERSION, code, None)))
    }
}

// Round the captured positive decimal to the nearest micro-contract, ties up.
fn predict_level(pair: &Value) -> Parsed<Level> {
    let [p, q] = pair.as_array().ok_or("invalid_level")?.as_slice() else {
        return Err("invalid_level");
    };
    let price = ConditionalMarketPrice::parse(
        p.as_number().ok_or("invalid_price")?.as_str(),
        DecimalScale::new(2).unwrap(),
    )
    .map_err(|_| "invalid_price")?;
    let text = q.as_number().ok_or("invalid_size")?.as_str();
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid_size");
    }
    let scale = DecimalScale::new(6).unwrap();
    let truncated = if frac.len() > 6 {
        &text[..whole.len() + 7]
    } else {
        text
    };
    let atoms = Qty::parse(truncated, scale)
        .map_err(|_| "invalid_size")?
        .atoms()
        .checked_add(u64::from(
            frac.as_bytes().get(6).is_some_and(|&b| b >= b'5'),
        ))
        .ok_or("size_overflow")?;
    let size = Qty::from_atoms(atoms, scale)
        .and_then(PositiveQty::new)
        .map_err(|_| "invalid_size")?;
    Ok(Level::new(price, size))
}
fn predict(msg: &Value) -> Parsed<Normalization> {
    if msg["type"] == "R" {
        return if msg["success"] == true {
            Ok(ignored("subscription_reply"))
        } else {
            Err("subscription_failed")
        };
    }
    if msg["type"] != "M" {
        return Err("unknown_message");
    }
    let topic = msg["topic"].as_str().ok_or("invalid_topic")?;
    if matches!(topic, "heartbeat" | "system") {
        return Ok(ignored("socket_control"));
    }
    let (channel, id) = topic.split_once('/').ok_or("invalid_topic")?;
    let data = &msg["data"];
    if data["marketId"]
        .as_u64()
        .ok_or("invalid_market")?
        .to_string()
        != id
    {
        return Err("market_mismatch");
    }
    if channel == "predictTradingStatus" {
        return Ok(ignored("trading_status"));
    }
    if channel != "predictOrderbook" {
        return Err("unknown_topic");
    }
    let levels = |field: &str| {
        data[field]
            .as_array()
            .ok_or("invalid_side")?
            .iter()
            .map(predict_level)
            .collect::<Parsed<Vec<_>>>()
    };
    let timestamp = data
        .get("updateTimestampMs")
        .map(|v| time(v, EventKind::BookUpdate))
        .transpose()?
        .flatten();
    let book = FullBook::new(
        instrument(Venue::Predictfun, id)?,
        Outcome,
        levels("bids")?,
        levels("asks")?,
        None,
        None,
    )
    .map_err(|_| "invalid_book")?
    .with_venue_time(timestamp);
    Ok(Normalization::Events(vec![SegmentEvent::Book(
        BookEvent::Full(book),
    )]))
}

#[derive(Default)]
pub struct Hyperliquid {
    epoch: String,
    depth: BTreeMap<String, FullBook>,
    trade_history: BTreeSet<String>,
}
impl VenueAdapter for Hyperliquid {
    const VENUE: Venue = Venue::Hyperliquid;
    const PARSER_VERSION: u32 = 2;
    const BUNDLE_ID: &'static str = "prediction-indexer/hyperliquid-normalizer/v2";
    fn config_identity(&self) -> NormalizerConfigIdentity {
        config(8)
    }
    fn normalize(
        &mut self,
        input: CanonicalEnvelope<'_>,
    ) -> Result<Normalization, NormalizerError> {
        let env = input.envelope();
        if self.epoch != env.connection_epoch.as_str() {
            self.epoch = env.connection_epoch.as_str().to_owned();
            self.depth.clear();
            self.trade_history.clear();
        }
        let result = match (env.kind, env.stream) {
            (RecordKind::VenueFrame, Stream::PublicBook) => self.message(input.payload()),
            (RecordKind::VenueFrame, Stream::PublicTrade)
                if input.payload()["channel"] == "trades" =>
            {
                self.trades(&input.payload()["data"], true)
            }
            _ => control(&input),
        };
        Ok(result.unwrap_or_else(|code| input.reject(Self::PARSER_VERSION, code, None)))
    }
}
fn quote_id(coin: &str) -> Parsed<InstrumentId> {
    InstrumentId::new(format!("hyperliquid:{coin}:bbo")).map_err(|_| "invalid_coin")
}
fn level(item: &Value, p: &str, q: &str) -> Parsed<Level> {
    let px = ConditionalMarketPrice::parse(
        item[p].as_str().ok_or("invalid_price")?,
        DecimalScale::new(8).unwrap(),
    )
    .map_err(|_| "invalid_price")?;
    let sz = PositiveQty::parse(
        item[q].as_str().ok_or("invalid_size")?,
        DecimalScale::new(6).unwrap(),
    )
    .map_err(|_| "invalid_size")?;
    Ok(Level::new(px, sz))
}
fn sides(value: &Value) -> Parsed<&[Value; 2]> {
    value
        .as_array()
        .ok_or("invalid_sides")?
        .as_slice()
        .try_into()
        .map_err(|_| "invalid_sides")
}
fn update(previous: &[Level], remove: &Value, add: &Value) -> Parsed<Vec<Level>> {
    let mut removed = BTreeSet::new();
    for position in remove.as_array().ok_or("invalid_removals")? {
        let index = position.as_u64().ok_or("invalid_position")?;
        if index >= previous.len() as u64 || !removed.insert(index as usize) {
            return Err("invalid_position");
        }
    }
    let mut prices: BTreeMap<_, _> = previous
        .iter()
        .enumerate()
        .filter(|(i, _)| !removed.contains(i))
        .map(|(_, l)| (l.price().atoms(), *l))
        .collect();
    for item in add.as_array().ok_or("invalid_levels")? {
        let l = level(item, "p", "s")?;
        prices.insert(l.price().atoms(), l);
    }
    Ok(prices.into_values().collect())
}
impl Hyperliquid {
    pub fn invalidate_depth(&mut self) {
        self.depth.clear()
    }
    fn message(&mut self, msg: &Value) -> Parsed<Normalization> {
        let data = &msg["data"];
        let channel = msg["channel"].as_str().ok_or("invalid_channel")?;
        let book = match channel {
            "pong" | "subscriptionResponse" => return Ok(ignored("socket_control")),
            "trades" => return self.trades(data, false),
            "bbo" => snapshot(data, true)?,
            "l2Book" => {
                // Independent windows can start between subscription and reconnect.
                // Seed only a missing ladder; never roll a running diff stream back.
                let book = snapshot(data, false)?;
                self.depth
                    .entry(book.instrument().as_str().into())
                    .or_insert_with(|| book.clone());
                book
            }
            "l2" => {
                if data.as_object().is_none_or(|o| o.len() != 1) {
                    return Err("invalid_l2");
                }
                let book = if let Some(s) = data.get("s") {
                    snapshot(s, false)?
                } else {
                    let decoded;
                    let diff = if let Some(c) = data.get("c") {
                        let bytes = STANDARD
                            .decode(c.as_str().ok_or("invalid_base64")?)
                            .map_err(|_| "invalid_base64")?;
                        let raw =
                            miniz_oxide::inflate::decompress_to_vec_with_limit(&bytes, 1024 * 1024)
                                .map_err(|_| "invalid_deflate")?;
                        decoded =
                            serde_json::from_slice::<Value>(&raw).map_err(|_| "invalid_l2_json")?;
                        &decoded
                    } else {
                        data.get("u").ok_or("invalid_l2")?
                    };
                    let id = instrument(
                        Venue::Hyperliquid,
                        diff["c"].as_str().ok_or("invalid_coin")?,
                    )?;
                    let r = sides(&diff["r"])?;
                    let l = sides(&diff["l"])?;
                    let Some(old) = self.depth.get(id.as_str()) else {
                        return Ok(ignored("l2_missing_snapshot"));
                    };
                    let timestamp = time(&diff["t"], EventKind::BookUpdate)?;
                    if old.venue_time().is_some_and(|v| {
                        v.event_kind() == Some(EventKind::BookAsOf)
                            && v.event_ns() == timestamp.and_then(|t| t.event_ns())
                    }) {
                        return Ok(ignored("l2_covered_by_snapshot"));
                    }
                    FullBook::new(
                        id,
                        Outcome,
                        update(old.bids(), &r[0], &l[0])?,
                        update(old.asks(), &r[1], &l[1])?,
                        None,
                        None,
                    )
                    .map_err(|_| "invalid_book")?
                    .with_venue_time(timestamp)
                };
                self.depth
                    .insert(book.instrument().as_str().into(), book.clone());
                book
            }
            _ => return Err("unknown_channel"),
        };
        Ok(Normalization::Events(vec![SegmentEvent::Book(
            BookEvent::Full(book),
        )]))
    }
    fn trades(&mut self, data: &Value, live: bool) -> Parsed<Normalization> {
        let trades = data.as_array().ok_or("invalid_trades")?;
        let Some(first) = trades.first() else {
            return Ok(ignored("empty_trades"));
        };
        let coin = first["coin"].as_str().ok_or("invalid_coin")?;
        let id = instrument(Venue::Hyperliquid, coin)?;
        if trades.iter().any(|t| t["coin"] != coin) {
            return Err("mixed_trade_coins");
        }
        // Older tapes put all batches on public_book. Only those unmarked
        // deliveries need the conservative per-window fallback.
        if !live && self.trade_history.insert(coin.into()) {
            return Ok(ignored("trade_backlog"));
        }
        let mut events = Vec::new();
        for trade in trades {
            let l = level(trade, "px", "sz")?;
            let side = match trade["side"].as_str() {
                Some("B") => Side::Bid,
                Some("A") => Side::Ask,
                _ => return Err("invalid_aggressor"),
            };
            events.push(SegmentEvent::Trade(
                TradeEvent::new(id.clone(), Outcome, l.price(), l.quantity(), Some(side))
                    .with_venue_time(time(&trade["time"], EventKind::TradeReport)?),
            ));
        }
        Ok(Normalization::Events(events))
    }
}
fn snapshot(data: &Value, quote: bool) -> Parsed<FullBook> {
    let coin = data["coin"].as_str().ok_or("invalid_coin")?;
    let mut id = instrument(Venue::Hyperliquid, coin)?;
    if quote {
        id = quote_id(coin)?;
    }
    let [bids, asks] = sides(&data[if quote { "bbo" } else { "levels" }])?;
    let parse = |v: &Value| {
        if quote {
            if v.is_null() {
                Ok(vec![])
            } else {
                Ok(vec![level(v, "px", "sz")?])
            }
        } else {
            v.as_array()
                .ok_or("invalid_side")?
                .iter()
                .map(|l| level(l, "px", "sz"))
                .collect::<Parsed<Vec<_>>>()
        }
    };
    let book = FullBook::new(id, Outcome, parse(bids)?, parse(asks)?, None, None)
        .map_err(|_| "invalid_book")?;
    Ok(book.with_venue_time(time(&data["time"], EventKind::BookAsOf)?))
}
