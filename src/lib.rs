//! Chatango room and private-message protocol types, framing, and asynchronous sessions.
//!
//! Start with [`client`] for sessions, public account metadata and resource URLs.
//! [`room`] and [`pm`] provide local framing helpers for custom integrations;
//! they perform no network I/O. The types at the crate root preserve incoming
//! message data and support applications that decode their own socket streams.
#![doc = include_str!("../README.md")]

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub mod client;
pub mod pm;
pub mod room;

/// Maximum buffered frame, to avoid unbounded growth on a malformed socket.
pub const MAX_FRAME_BYTES: usize = 64 * 1024;
const MAX_PENDING_MESSAGE_IDS: usize = 1024;

/// Raw frame bytes or a recognized message payload could not be decoded.
#[derive(Debug, PartialEq, Eq)]
pub enum FrameError {
    /// A buffered frame exceeded [`MAX_FRAME_BYTES`].
    TooLarge,
    /// A complete frame contained invalid UTF-8.
    InvalidUtf8,
    /// A recognized message frame had missing or invalid required fields.
    Malformed,
}

/// Incrementally splits transport bytes into NUL-terminated UTF-8 text frames.
///
/// Use this when owning a raw transport; high-level [`client`] sessions already
/// manage their receive path. Partial frames are buffered, completed frames have
/// trailing CR/LF removed, and commands are not interpreted here.
///
/// # Examples
///
/// ```
/// use chatango::FrameDecoder;
///
/// let mut decoder = FrameDecoder::default();
/// assert!(decoder.push(b"premium:2").unwrap().is_empty());
/// assert_eq!(decoder.push(b"10\r\n\0").unwrap(), ["premium:210"]);
/// ```
#[derive(Default)]
pub struct FrameDecoder {
    pending: Vec<u8>,
}

impl FrameDecoder {
    /// Feed bytes from either room or PM transport. Frames are NUL delimited.
    ///
    /// # Errors
    ///
    /// Oversized frames return [`FrameError::TooLarge`]; invalid text returns
    /// [`FrameError::InvalidUtf8`]. A failed batch may already have consumed
    /// bytes, so retrying the same input is not a safe recovery strategy.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<String>, FrameError> {
        let mut frames = Vec::new();
        for segment in bytes.split_inclusive(|byte| *byte == 0) {
            if segment.last() == Some(&0) {
                if self.pending.len() + segment.len() - 1 > MAX_FRAME_BYTES {
                    self.pending.clear();
                    return Err(FrameError::TooLarge);
                }
                self.pending
                    .extend_from_slice(&segment[..segment.len() - 1]);
                let raw = std::mem::take(&mut self.pending);
                let frame = String::from_utf8(raw).map_err(|_| FrameError::InvalidUtf8)?;
                frames.push(frame.trim_end_matches(['\r', '\n']).to_owned());
            } else {
                if self.pending.len() + segment.len() > MAX_FRAME_BYTES {
                    self.pending.clear();
                    return Err(FrameError::TooLarge);
                }
                self.pending.extend_from_slice(segment);
            }
        }
        Ok(frames)
    }
}

/// Message-level results from [`RoomMessages`] and [`parse_pm`].
/// High-level sessions wrap these distinctions in room/PM event streams.
#[derive(Clone, PartialEq, Eq)]
pub enum ChatEvent {
    /// A live room message, possibly with a provisional server ID.
    LiveRoom(RoomMessage),
    /// A permanent-ID update to an already delivered live message.
    RoomMessageConfirmed(RoomMessageConfirmation),
    /// A historical room message.
    RoomHistory(RoomMessage),
    /// An incoming live private message.
    LivePm(PmMessage),
    /// An incoming PM stored by Chatango while the recipient was offline.
    OfflinePm(PmMessage),
}

/// ID correlation for an already delivered room message; do not deliver its body twice.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomMessageConfirmation {
    /// Room in which the message was observed.
    pub room: String,
    /// The provisional ID used before confirmation.
    pub provisional_id: String,
    /// The permanent ID supplied by the server.
    pub server_id: String,
    /// The original live message with its permanent server ID.
    pub message: Box<RoomMessage>,
}

/// Decoded room content with original presentation and moderation evidence.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomMessage {
    /// Room associated with this message.
    pub room: String,
    /// Canonical sender identity, including temporary/anonymous identity markers.
    pub sender: String,
    /// Decoded visible text; escape it when embedding it in application HTML.
    pub body: String,
    /// Permanent ID for history/confirmed messages, or a `~`-prefixed provisional
    /// ID while a live message awaits its confirmation update.
    pub server_id: String,
    /// Original server message time, when present and valid on the wire.
    pub sent_at: Option<SystemTime>,
    /// Original presentation data, retained separately from decoded text.
    pub source: Option<RoomMessageSource>,
    /// Protocol evidence used to address moderation commands.
    pub evidence: MessageEvidence,
}

/// Original room presentation data. Raw markup is not sanitized application HTML.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomMessageSource {
    /// Original account spelling (the lookup identity remains normalized).
    pub sender: String,
    /// Original message markup, including font/name colors and scoped styles.
    pub markup: String,
    /// The original room message flags, independent of markup tags.
    pub flags: Option<u32>,
}

/// Server evidence used to address moderation operations.
/// Private sender evidence. Never infer either field from a message ID.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct RoomIdentifiers {
    /// Participant UID.
    pub puid: Option<String>,
    /// User network identifier.
    pub unid: Option<String>,
}

/// IP/session evidence may be sensitive; avoid routine logging or persistence.
#[derive(Clone, PartialEq, Eq)]
pub struct MessageEvidence {
    /// Independent participant and network identifiers from the room frame.
    /// Keep the pair behind one pointer to avoid inflating every event variant.
    pub identifiers: Option<Box<RoomIdentifiers>>,
    /// Sender IP evidence, when exposed to this connection.
    pub ip: Option<String>,
    /// Session-related sender evidence supplied with the message.
    pub session_id: Option<String>,
    /// Opaque per-message identifier required by Chatango moderation commands.
    pub moderation_id: Option<String>,
}

/// Decoded incoming private-message content; this is not an outgoing receipt.
#[derive(Clone, PartialEq, Eq)]
pub struct PmMessage {
    /// Canonical account or anonymous sender identity.
    pub sender: String,
    /// Visible text decoded without application-specific filtering.
    pub body: String,
    /// Original server time when the PM frame contains a valid timestamp.
    pub sent_at: Option<SystemTime>,
    /// Original presentation data, independent of the decoded message body.
    pub source: Option<PmMessageSource>,
}

/// Original sender and presentation fields from an incoming PM frame.
#[derive(Clone, PartialEq, Eq)]
pub struct PmMessageSource {
    /// Original spelling of the sender field used for the lookup identity.
    pub sender: String,
    /// The original display-name field, when present on the wire.
    pub display_name: Option<String>,
    /// Original Chatango markup; untrusted when rendered in another application.
    pub markup: String,
    /// Original numeric message flags when parsable from the wire.
    pub flags: Option<u32>,
}

/// A room `b` frame is delivered immediately under its temporary ID. Its
/// matching `u` frame later upgrades that ID without delivering the body twice.
#[derive(Default)]
pub struct RoomMessages {
    pending: HashMap<String, RoomMessage>,
    pending_order: VecDeque<String>,
    early_ids: HashMap<String, String>,
    early_id_order: VecDeque<String>,
}

impl RoomMessages {
    /// Accepts one room message/confirmation frame and updates ID correlation.
    ///
    /// Unrelated commands and confirmations held for a future message return
    /// `Ok(None)`. A recognized invalid frame returns [`FrameError::Malformed`].
    pub fn accept(&mut self, room: &str, frame: &str) -> Result<Option<ChatEvent>, FrameError> {
        self.parse(room, frame, false)
    }

    pub(crate) fn accept_websocket(
        &mut self,
        room: &str,
        frame: &str,
    ) -> Result<Option<ChatEvent>, FrameError> {
        self.parse(room, frame, true)
    }

    fn parse(
        &mut self,
        room: &str,
        frame: &str,
        websocket: bool,
    ) -> Result<Option<ChatEvent>, FrameError> {
        let (command, rest) = frame.split_once(':').unwrap_or((frame, ""));
        match command {
            "b" | "i" => {
                let count = if websocket { 10 } else { 9 };
                let fields: Vec<&str> = rest.splitn(count, ':').collect();
                if fields.len() != count {
                    return Err(FrameError::Malformed);
                }
                let body = fields[count - 1];
                let sender = room_sender(fields[1], fields[2], fields[3], body);
                let source = RoomMessageSource {
                    sender: if !fields[1].is_empty() {
                        fields[1].to_owned()
                    } else if !fields[2].is_empty() {
                        fields[2].to_owned()
                    } else {
                        sender.clone()
                    },
                    markup: body.to_owned(),
                    flags: fields[7].parse().ok(),
                };
                let mut message = RoomMessage {
                    room: canonical_name(room).ok_or(FrameError::Malformed)?,
                    sender,
                    sent_at: message_timestamp(fields[0]),
                    source: Some(source),
                    body: clean_room_body(body),
                    server_id: if command == "i" {
                        fields[5].to_owned()
                    } else {
                        String::new()
                    },
                    evidence: MessageEvidence {
                        identifiers: Some(Box::new(RoomIdentifiers {
                            puid: nonempty(fields[3]),
                            unid: nonempty(fields[4]),
                        })),
                        ip: nonempty(fields[6]),
                        session_id: nonempty(if websocket { fields[3] } else { fields[4] }),
                        moderation_id: nonempty(fields[4]),
                    },
                };
                if command == "i" {
                    if message.server_id.is_empty() {
                        return Err(FrameError::Malformed);
                    }
                    Ok(Some(ChatEvent::RoomHistory(message)))
                } else {
                    let temporary_id = fields[5];
                    if temporary_id.is_empty() {
                        return Err(FrameError::Malformed);
                    }
                    if let Some(server_id) = self.early_ids.remove(temporary_id) {
                        self.early_id_order.retain(|id| id != temporary_id);
                        message.server_id = server_id;
                        return Ok(Some(ChatEvent::LiveRoom(message)));
                    }
                    if self.pending.contains_key(temporary_id) {
                        return Ok(None);
                    }
                    if self.pending.len() >= MAX_PENDING_MESSAGE_IDS {
                        if let Some(oldest) = self.pending_order.pop_front() {
                            self.pending.remove(&oldest);
                        }
                    }
                    message.server_id = provisional_message_id(temporary_id);
                    self.pending
                        .insert(temporary_id.to_owned(), message.clone());
                    self.pending_order.push_back(temporary_id.to_owned());
                    Ok(Some(ChatEvent::LiveRoom(message)))
                }
            }
            "u" => {
                let (temporary_id, server_id) =
                    rest.split_once(':').ok_or(FrameError::Malformed)?;
                let server_id = server_id.split(':').next().unwrap_or("");
                if server_id.is_empty() || temporary_id.is_empty() {
                    return Err(FrameError::Malformed);
                }
                if websocket && !self.pending.contains_key(temporary_id) {
                    if let Some(existing) = self.early_ids.get_mut(temporary_id) {
                        *existing = server_id.to_owned();
                        return Ok(None);
                    }
                    if self.early_ids.len() >= MAX_PENDING_MESSAGE_IDS {
                        if let Some(oldest) = self.early_id_order.pop_front() {
                            self.early_ids.remove(&oldest);
                        }
                    }
                    self.early_ids
                        .insert(temporary_id.to_owned(), server_id.to_owned());
                    self.early_id_order.push_back(temporary_id.to_owned());
                    return Ok(None);
                }
                let message = self.pending.remove(temporary_id);
                if message.is_some() {
                    self.pending_order.retain(|id| id != temporary_id);
                }
                Ok(message.map(|mut message| {
                    message.server_id = server_id.to_owned();
                    ChatEvent::RoomMessageConfirmed(RoomMessageConfirmation {
                        room: message.room.clone(),
                        provisional_id: provisional_message_id(temporary_id),
                        server_id: server_id.to_owned(),
                        message: Box::new(message),
                    })
                }))
            }
            _ => Ok(None),
        }
    }

    /// Discards connection-specific ID correlation before using a replacement socket.
    pub fn clear_on_disconnect(&mut self) {
        self.pending.clear();
        self.pending_order.clear();
        self.early_ids.clear();
        self.early_id_order.clear();
    }
}

fn provisional_message_id(temporary_id: &str) -> String {
    format!("~{temporary_id}")
}

fn message_timestamp(value: &str) -> Option<SystemTime> {
    let seconds = value.parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    UNIX_EPOCH.checked_add(Duration::try_from_secs_f64(seconds).ok()?)
}

/// Parses one incoming live `msg` or stored `msgoff` PM frame.
///
/// Other commands return `Ok(None)`. Presence/contact parsing belongs to the
/// complete [`client::PmInbox`] event stream.
///
/// # Errors
///
/// Recognized messages with missing fields or identity return [`FrameError::Malformed`].
pub fn parse_pm(frame: &str) -> Result<Option<ChatEvent>, FrameError> {
    let (command, rest) = frame.split_once(':').unwrap_or((frame, ""));
    if command != "msg" && command != "msgoff" {
        return Ok(None);
    }
    let fields: Vec<&str> = rest.splitn(6, ':').collect();
    if fields.len() != 6 {
        return Err(FrameError::Malformed);
    }
    let sender = canonical_name(fields[0]).ok_or(FrameError::Malformed)?;
    let message = PmMessage {
        sender,
        body: visible_pm_markup(fields[5]),
        sent_at: message_timestamp(fields[3]),
        source: Some(PmMessageSource {
            sender: fields[0].to_owned(),
            display_name: nonempty(fields[1]),
            markup: fields[5].to_owned(),
            flags: fields[4].parse().ok(),
        }),
    };
    Ok(Some(if command == "msg" {
        ChatEvent::LivePm(message)
    } else {
        ChatEvent::OfflinePm(message)
    }))
}

fn nonempty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_owned())
}

/// Trims and lowercases an identity, returning `None` for blank input.
/// This does not validate handle characters, registration or room membership.
pub fn canonical_name(value: &str) -> Option<String> {
    let name = value.trim();
    (!name.is_empty()).then(|| name.to_lowercase())
}

fn room_sender(name: &str, anon_name: &str, puid: &str, raw_body: &str) -> String {
    if !name.is_empty() {
        return name.to_lowercase();
    }
    if !anon_name.is_empty() {
        return format!("#{}", anon_name.to_lowercase());
    }
    let seed = raw_body
        .as_bytes()
        .windows(8)
        .find_map(|tag| {
            (tag.starts_with(b"<n")
                && tag.ends_with(b"/>")
                && tag[2..6].iter().all(u8::is_ascii_digit))
            .then(|| std::str::from_utf8(&tag[2..6]).expect("validated ASCII digits"))
        })
        .unwrap_or("3452");
    format!("!anon{}", anonymous_id(seed, puid))
}

fn anonymous_id(seed: &str, puid: &str) -> String {
    let mut result = String::new();
    for (a, b) in seed.chars().zip(puid.chars().skip(4).take(4)) {
        let (Some(a), Some(b)) = (a.to_digit(10), b.to_digit(10)) else {
            return "NNNN".to_owned();
        };
        result.push(char::from_digit((a + b) % 10, 10).unwrap());
    }
    result
}

fn strip_html(value: &str) -> String {
    let mut text = String::new();
    let mut rest = value;
    while let Some(start) = rest.find('<') {
        text.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('>') else {
            text.push_str(&rest[start..]);
            return text;
        };
        rest = &rest[start + end + 1..];
    }
    text.push_str(rest);
    text
}

fn decode_entities(value: &str) -> String {
    value
        .replace("&#39;", "'")
        .replace("&#0;", "\0")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn clean_room_body(value: &str) -> String {
    let lines = value
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace("<br/>", "\n");
    decode_entities(&strip_html(&lines))
}

/// Decodes room markup to the same text emitted by room message events.
/// Direction-formatting controls remain part of the message content.
pub fn visible_room_markup(value: &str) -> String {
    clean_room_body(value)
}

/// Decodes a PM's markup while retaining direction-formatting controls.
pub fn visible_pm_markup(value: &str) -> String {
    decode_entities(&strip_html(
        &value
            .replace("</P><P>", "\n")
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .replace("<br/>", "\n"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_evidence_survives_both_room_frame_formats() {
        for websocket in [true, false] {
            let mut messages = RoomMessages::default();
            let frame = "b:1794120720.1:Alice::01234567:opaque:temp:192.0.2.2:0::hello";
            let event = if websocket {
                messages.accept_websocket("sample", frame)
            } else {
                messages.accept("sample", frame)
            };
            let Some(ChatEvent::LiveRoom(msg)) = event.unwrap() else {
                panic!("expected message")
            };
            assert_eq!(
                msg.evidence.identifiers.as_ref().unwrap().puid.as_deref(),
                Some("01234567")
            );
            assert_eq!(
                msg.evidence.identifiers.as_ref().unwrap().unid.as_deref(),
                Some("opaque")
            );
            assert_eq!(
                msg.evidence.session_id.as_deref(),
                Some(if websocket { "01234567" } else { "opaque" })
            );
        }
    }

    #[test]
    fn styled_history_and_live_messages_preserve_original_markup_flags_and_name() {
        let markup = "<n000/><f x09fff=\"0\"><b>@YR @Ryunzeyxz wonder egg bagus</b><i> mixed</i><u> styles</u><s> too</s>";
        let mut messages = RoomMessages::default();
        let history_frame =
            format!("i:1794120720.7630332:RNO::puid:unid:old:127.0.0.1:2060::{markup}");
        let Some(ChatEvent::RoomHistory(history)) = messages
            .accept_websocket("example", &history_frame)
            .unwrap()
        else {
            panic!("expected history")
        };
        assert_eq!(history.sender, "rno");
        assert_eq!(
            history.body,
            "@YR @Ryunzeyxz wonder egg bagus mixed styles too"
        );
        let source = history.source.as_ref().unwrap();
        assert_eq!(source.sender, "RNO");
        assert_eq!(source.flags, Some(2060));
        assert_eq!(source.markup, markup);

        let live_frame =
            format!("b:1794120720.7630332:RNO::puid:unid:temporary:127.0.0.1:2060::{markup}");
        let Some(ChatEvent::LiveRoom(live)) =
            messages.accept_websocket("example", &live_frame).unwrap()
        else {
            panic!("expected live message")
        };
        let Some(ChatEvent::RoomMessageConfirmed(confirmation)) = messages
            .accept_websocket("example", "u:temporary:permanent")
            .unwrap()
        else {
            panic!("expected confirmation")
        };
        assert!(live.source == history.source);
        assert!(confirmation.message.source == live.source);
    }

    #[test]
    fn message_time_survives_history_and_live_id_confirmation() {
        let mut messages = RoomMessages::default();
        let Some(ChatEvent::RoomHistory(history)) = messages
            .accept_websocket(
                "sample",
                "i:1700000000.125:Alice::puid:unid:old:127.0.0.1:0::old text",
            )
            .unwrap()
        else {
            panic!("expected history")
        };
        assert_eq!(
            history.sent_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_125))
        );
        let Some(ChatEvent::LiveRoom(live)) = messages
            .accept_websocket(
                "sample",
                "b:1700000010.25:Alice::puid:unid:temp:127.0.0.1:0::live text",
            )
            .unwrap()
        else {
            panic!("expected live message")
        };
        let Some(ChatEvent::RoomMessageConfirmed(confirmation)) = messages
            .accept_websocket("sample", "u:temp:permanent")
            .unwrap()
        else {
            panic!("expected confirmation")
        };
        assert_eq!(confirmation.message.sent_at, live.sent_at);
        assert_eq!(confirmation.message.body, "live text");
        assert_eq!(confirmation.message.server_id, "permanent");
        for invalid in ["NaN", "inf", "-1", "invalid"] {
            assert!(message_timestamp(invalid).is_none());
        }
    }

    #[test]
    fn text_round_trips_without_default_styling() {
        let text = "A &amp; <tag>\n'\"\0";
        let command = room::room_message("x", "0", text).unwrap();
        let body = command
            .strip_prefix("bm:x:0:")
            .unwrap()
            .strip_suffix("\r\n")
            .unwrap();
        assert_eq!(body, "A &amp;amp; &lt;tag&gt;\r&#39;&quot;&#0;");
        assert_eq!(clean_room_body(body), text);
    }

    #[test]
    fn caller_markup_normalizes_to_the_same_body_as_a_live_echo() {
        assert_eq!(
            visible_room_markup("<f x11ff0000='0'><b>Hello</b><br/>world"),
            "Hello\nworld"
        );
    }

    #[test]
    fn direction_controls_and_original_markup_are_preserved_for_room_and_pm_messages() {
        let mut room = RoomMessages::default();
        let event = room
            .accept_websocket(
                "example",
                "b:1:Kanna::99524737:unid:temporary::12::<ne55451/><f x535472=\"1\"><b>\u{202e}prefix \u{202e}</b>",
            )
            .unwrap()
            .unwrap();
        let ChatEvent::LiveRoom(message) = event else {
            panic!("expected live room message")
        };
        assert_eq!(message.body, "\u{202e}prefix \u{202e}");
        assert!(message.source.as_ref().unwrap().markup.contains("\u{202e}"));

        let Some(ChatEvent::LivePm(message)) =
            parse_pm("msg:Kanna:0:0:0:0:<b>\u{2067}hello\u{2069}</b>").unwrap()
        else {
            panic!("expected live PM")
        };
        assert_eq!(message.body, "\u{2067}hello\u{2069}");
        assert_eq!(
            message.source.unwrap().markup,
            "<b>\u{2067}hello\u{2069}</b>"
        );
    }

    #[test]
    fn private_messages_preserve_original_presentation_time_and_flags() {
        let markup = "<nabcdef/><m v=\"1\"><g x12s123456='1'><b>\u{2067}hello\u{2069}</b>: &amp; goodbye</g></m>";
        let event = parse_pm(&format!(
            "msgoff:Alice:ALICE:opaque:1700000000.125:64:{markup}"
        ))
        .unwrap()
        .unwrap();
        let ChatEvent::OfflinePm(message) = event else {
            panic!("expected offline PM");
        };
        assert_eq!(message.sender, "alice");
        assert_eq!(message.body, "\u{2067}hello\u{2069}: & goodbye");
        assert_eq!(
            message.sent_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_125))
        );
        let source = message.source.unwrap();
        assert_eq!(source.sender, "Alice");
        assert_eq!(source.display_name.as_deref(), Some("ALICE"));
        assert_eq!(source.markup, markup);
        assert_eq!(source.flags, Some(64));
    }

    #[test]
    fn timestamps_are_limited_by_system_time_instead_of_application_storage() {
        let seconds = 253_402_300_800;
        assert_eq!(
            message_timestamp(&seconds.to_string()),
            UNIX_EPOCH.checked_add(Duration::from_secs(seconds))
        );
        assert!(message_timestamp("18446744073709551616").is_none());
    }

    #[test]
    fn anonymous_names_follow_widget_defaults_and_temporary_names_retain_their_spelling() {
        assert_eq!(
            room_sender("", "", "000056789999", "plain text"),
            "!anon8020"
        );
        assert_eq!(
            room_sender("", "", "000056789999", "<n1234/>plain text"),
            "!anon6802"
        );
        let mut messages = RoomMessages::default();
        let event = messages
            .accept_websocket(
                "example",
                "b:1::MiXeD:000056789999:unid:temp:192.0.2.1:0::hello",
            )
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, ChatEvent::LiveRoom(message) if message.sender == "#mixed" && message.source.as_ref().unwrap().sender == "MiXeD")
        );
    }

    #[test]
    fn visible_text_retains_leading_characters_and_unfinished_tags() {
        let mut messages = RoomMessages::default();
        let event = messages
            .accept(
                "sample",
                "b:0:Alice::puid:session:temporary:192.0.2.1:0:Hello > world<unfinished",
            )
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, ChatEvent::LiveRoom(message) if message.body == "Hello > world<unfinished")
        );
    }

    #[test]
    fn websocket_message_is_available_before_its_u_frame() {
        let mut room = RoomMessages::default();
        let event = room
            .accept_websocket(
                "example",
                "b:1796369796.15:Kanna::99524737::CciCRnEOFZUG7Jt5Mi6K6Q==::12::<ne55451/><f x535472=\"1\"><b>ubg none</b>",
            )
            .unwrap()
            .unwrap();
        let ChatEvent::LiveRoom(message) = event else {
            panic!("expected the b frame to produce a live message")
        };
        assert_eq!(message.sender, "kanna");
        assert_eq!(message.body, "ubg none");
        assert_eq!(message.server_id, "~CciCRnEOFZUG7Jt5Mi6K6Q==");
    }

    #[test]
    fn frame_decoder_handles_partial_and_multiple_frames() {
        let mut decoder = FrameDecoder::default();
        assert!(decoder.push(b"b:one").unwrap().is_empty());
        assert_eq!(
            decoder.push(b"\r\n\0u:two\0").unwrap(),
            vec!["b:one".to_owned(), "u:two".to_owned()]
        );
    }

    #[test]
    fn room_history_and_live_message_are_distinct() {
        let mut room = RoomMessages::default();
        let raw = "0:Alice::puid:session:temporary:127.0.0.1:0:x<b>Hi</b>:there";
        let live = room
            .accept("Example", &format!("b:{raw}"))
            .unwrap()
            .unwrap();
        match live {
            ChatEvent::LiveRoom(message) => {
                assert_eq!(message.body, "xHi:there");
                assert_eq!(message.server_id, "~temporary");
            }
            _ => panic!("expected live"),
        }
        let confirmation = room
            .accept("Example", "u:temporary:stable")
            .unwrap()
            .unwrap();
        match confirmation {
            ChatEvent::RoomMessageConfirmed(confirmation) => {
                assert_eq!(confirmation.room, "example");
                assert_eq!(confirmation.provisional_id, "~temporary");
                assert_eq!(confirmation.server_id, "stable");
            }
            _ => panic!("expected confirmation"),
        }
        let history = room
            .accept("Example", "i:0:Alice::puid:session:stable:127.0.0.1:0:Hi")
            .unwrap();
        assert!(matches!(history, Some(ChatEvent::RoomHistory(_))));
    }

    #[test]
    fn missing_acknowledgement_does_not_hide_or_duplicate_a_live_message() {
        let mut room = RoomMessages::default();
        let frame = "b:0:Alice::puid:session:temporary:127.0.0.1:0:xhello";
        assert!(matches!(
            room.accept("example", frame).unwrap(),
            Some(ChatEvent::LiveRoom(_))
        ));
        assert!(room.accept("example", frame).unwrap().is_none());
    }

    #[test]
    fn many_missing_acknowledgements_do_not_break_the_room_stream() {
        let mut room = RoomMessages::default();
        for index in 0..=MAX_PENDING_MESSAGE_IDS {
            let frame = format!("b:0:Alice::puid:session:temporary-{index}:127.0.0.1:0:xhello");
            assert!(matches!(
                room.accept("example", &frame).unwrap(),
                Some(ChatEvent::LiveRoom(_))
            ));
        }
    }

    #[test]
    fn pm_offline_message_is_informational() {
        assert!(matches!(
            parse_pm("msgoff:Alice:0:0:0:0:hello:again").unwrap(),
            Some(ChatEvent::OfflinePm(_))
        ));
    }

    #[test]
    fn markup_and_anonymous_names_are_preserved() {
        let mut room = RoomMessages::default();
        let event = room
            .accept(
                "example",
                "i:0::Anon:puid:session:stable::0:<b>&lt;hi&gt;</b>",
            )
            .unwrap()
            .unwrap();
        let ChatEvent::RoomHistory(message) = event else {
            panic!("expected history")
        };
        assert_eq!(message.sender, "#anon");
        assert_eq!(message.body, "<hi>");
        assert_eq!(strip_html("a<unfinished"), "a<unfinished");
        let pm = parse_pm("msg:Alice:0:0:0:0:&lt;b&gt;").unwrap().unwrap();
        let ChatEvent::LivePm(message) = pm else {
            panic!("expected PM")
        };
        assert_eq!(message.body, "<b>");
    }
}
