//! Room routing and outgoing `bm` construction.
//!
//! Routing follows the Chatango widget's shard weights and official digest overrides.
//! Outgoing messages contain only caller-supplied content and protocol framing.
//!
//! These are pure helpers: they do not connect, generate a fresh message ID or
//! wait for confirmation. Most applications should use [`crate::client::RoomSession`]
//! and [`crate::client::RoomHandle::send`] instead. Use the framing functions
//! when owning a trusted transport; a completed frame is not a delivery receipt.
//!
//! ```
//! use chatango::room::{room_message, SendError};
//!
//! let frame = room_message("a1", "0", "Hello <world>")?;
//! assert_eq!(frame, "bm:a1:0:Hello &lt;world&gt;\r\n");
//! # Ok::<(), SendError>(())
//! ```

mod overrides;
use overrides::SHARD_OVERRIDES;

const WEIGHTS: &[(&str, u16)] = &[
    ("5", 75),
    ("6", 75),
    ("7", 75),
    ("8", 75),
    ("16", 75),
    ("17", 75),
    ("18", 75),
    ("9", 95),
    ("11", 95),
    ("12", 95),
    ("13", 95),
    ("14", 95),
    ("15", 95),
    ("19", 110),
    ("23", 110),
    ("24", 110),
    ("25", 110),
    ("26", 110),
    ("28", 104),
    ("29", 104),
    ("30", 104),
    ("31", 104),
    ("32", 104),
    ("33", 104),
    ("35", 101),
    ("36", 101),
    ("37", 101),
    ("38", 101),
    ("39", 101),
    ("40", 101),
    ("41", 101),
    ("42", 101),
    ("43", 101),
    ("44", 101),
    ("45", 101),
    ("46", 101),
    ("47", 101),
    ("48", 101),
    ("49", 101),
    ("50", 101),
    ("52", 110),
    ("53", 110),
    ("55", 110),
    ("57", 110),
    ("58", 110),
    ("59", 110),
    ("60", 110),
    ("61", 110),
    ("62", 110),
    ("63", 110),
    ("64", 110),
    ("65", 110),
    ("66", 110),
    ("68", 95),
    ("71", 116),
    ("72", 116),
    ("73", 116),
    ("74", 116),
    ("75", 116),
    ("76", 116),
    ("77", 116),
    ("78", 116),
    ("79", 116),
    ("80", 116),
    ("81", 116),
    ("82", 116),
    ("83", 116),
    ("84", 116),
];

/// Local room-routing or outgoing-frame validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    /// The normalized room name was empty.
    EmptyRoom,
    /// The input could not be converted to a supported room handle.
    InvalidRoom,
    /// Channel was not a decimal `u32` string.
    InvalidChannel,
    /// Routing could not compute its digest table key.
    RoutingDigestUnavailable,
    /// Client ID was not one to four lowercase base36 characters.
    InvalidClientId,
    /// Text or markup was empty.
    EmptyMessage,
}

/// Canonical Chatango widget handle for routing, login and group metadata.
/// Accept ASCII handles or an emoji label, optionally escaped as UTF-8.
/// Keep the same ASCII key for Unicode input and its DNS spelling.
///
/// # Errors
/// Returns [`SendError`] for empty, malformed or oversized handles.
pub fn room_handle(input: &str) -> Result<String, SendError> {
    use unicode_properties::UnicodeEmoji;

    // At most 64 scalars, each encoded as up to four %XX bytes.
    if input.len() > 64 * 4 * 3 || input.chars().any(char::is_control) {
        return Err(SendError::InvalidRoom);
    }
    let input = input.trim();
    if input.is_empty() {
        return Err(SendError::EmptyRoom);
    }
    // Escapes must start with the high bit set. Malformed escapes left by
    // percent_decode_str fail the alphabet check below.
    if input.split('%').skip(1).any(|escape| {
        !matches!(
            escape.as_bytes().first(),
            Some(b'8'..=b'9' | b'A'..=b'F' | b'a'..=b'f')
        )
    }) {
        return Err(SendError::InvalidRoom);
    }
    let decoded = percent_encoding::percent_decode_str(input)
        .decode_utf8()
        .map_err(|_| SendError::InvalidRoom)?;
    if decoded.len() > 64 * 4
        || !decoded.chars().all(|c| {
            if c.is_ascii() {
                c.is_ascii_alphanumeric() || matches!(c, '-' | '_')
            } else {
                c.is_emoji_char() && !c.is_emoji_component()
            }
        })
    {
        return Err(SendError::InvalidRoom);
    }
    let handle = if decoded.is_ascii() {
        decoded.to_ascii_lowercase()
    } else {
        idna::domain_to_ascii_strict(&decoded).map_err(|_| SendError::InvalidRoom)?
    };
    if handle.len() > 64 {
        return Err(SendError::InvalidRoom);
    }
    Ok(handle)
}

/// Selects the WebSocket host using the widget's canonical handle.
///
/// # Errors
///
/// Returns [`SendError::EmptyRoom`] or [`SendError::InvalidRoom`] for invalid input.
pub fn room_host(room: &str) -> Result<String, SendError> {
    let normalized = room_handle(room)?;
    let server_number = widget_server(&normalized, SHARD_OVERRIDES)?;
    Ok(format!("s{server_number}.chatango.com"))
}

/// Constructs one widget-compatible post-login room send. The caller supplies
/// a fresh lowercase base36 identifier and an explicit channel.
/// Text is escaped using [`escape_text`]; no font or color is selected.
///
/// # Errors
///
/// Returns [`SendError::InvalidClientId`], [`SendError::InvalidChannel`] or
/// [`SendError::EmptyMessage`] if the supplied fields fail validation.
pub fn room_message(client_id: &str, channel: &str, message: &str) -> Result<String, SendError> {
    room_markup(client_id, channel, &escape_text(message))
}

/// Encodes text as Chatango room markup, without adding colors or font choices.
/// Room line breaks use one carriage return. Protocol NULs are encoded.
pub fn escape_text(message: &str) -> String {
    message
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
        .replace('\0', "&#0;")
        .replace("\r\n", "\r")
        .replace('\n', "\r")
}

/// Constructs a room send from caller-supplied Chatango markup.
///
/// Unlike [`room_message`], this preserves formatting tags. Frame delimiters
/// are still encoded so content cannot inject a second protocol command.
///
/// # Errors
///
/// Uses the same client-ID, channel and nonempty-content validation as [`room_message`].
pub fn room_markup(client_id: &str, channel: &str, message: &str) -> Result<String, SendError> {
    if !is_client_id(client_id) {
        return Err(SendError::InvalidClientId);
    }
    if channel.is_empty()
        || !channel.bytes().all(|byte| byte.is_ascii_digit())
        || channel.parse::<u32>().is_err()
    {
        return Err(SendError::InvalidChannel);
    }
    if message.is_empty() {
        return Err(SendError::EmptyMessage);
    }

    let markup = message
        .replace('\0', "&#0;")
        .replace("\r\n", "\r")
        .replace('\n', "\r")
        .replace("<br/>", "\r");
    Ok(format!("bm:{client_id}:{channel}:{markup}\r\n"))
}

fn is_client_id(value: &str) -> bool {
    (1..=4).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_lowercase())
}

fn widget_server(room: &str, overrides: &[(u128, u16)]) -> Result<u16, SendError> {
    // The widget uses MD5 as a routing table key for an ASCII room handle.
    use md5::{Digest, Md5};
    let digest: [u8; 16] = Md5::digest(room.as_bytes()).into();
    let hash = u128::from_be_bytes(digest);
    Ok(
        match overrides.binary_search_by_key(&hash, |&(key, _)| key) {
            Ok(index) => overrides[index].1,
            Err(_) => weighted_server(room),
        },
    )
}

fn weighted_server(room: &str) -> u16 {
    let mapped: String = room
        .chars()
        .map(|ch| match ch {
            '_' | '-' => 'q',
            _ => ch,
        })
        .collect();
    let prefix_end = mapped.len().min(5);
    let first =
        u64::from_str_radix(mapped.get(..prefix_end).unwrap_or(""), 36).unwrap_or_default() as f64;
    let suffix = mapped.get(6..mapped.len().min(9)).unwrap_or("");
    let divisor = u64::from_str_radix(suffix, 36).unwrap_or(1000).max(1000) as f64;
    let needle = (first % divisor) / divisor;
    let total: u16 = WEIGHTS.iter().map(|(_, weight)| *weight).sum();
    let mut cumulative = 0.0;
    for (server, weight) in WEIGHTS {
        cumulative += f64::from(*weight) / f64::from(total);
        if needle <= cumulative {
            return server.parse().expect("fixed server number");
        }
    }
    WEIGHTS
        .last()
        .expect("nonempty routing table")
        .0
        .parse()
        .expect("fixed server number")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_digest_override_precedes_weighted_routing() {
        // MD5("abc"), with a test shard outside the weighted table.
        let overrides = [(0x900150983cd24fb0d6963f7d28e17f72, 92)];
        assert_eq!(widget_server("abc", &overrides), Ok(92));
        assert_eq!(widget_server("iu", &overrides), Ok(62));
        assert!(SHARD_OVERRIDES.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }

    #[test]
    fn widget_handle_routes_before_lookup() {
        // Anonymous Chatango widget, revision r1127261954.
        for input in ["🦊", "%F0%9F%A6%8A", "%f0%9f%a6%8a", "XN--9S9H"] {
            assert_eq!(room_handle(input).unwrap(), "xn--9s9h");
            assert_eq!(room_host(input).unwrap(), "s17.chatango.com");
        }
        assert_eq!(room_host("-_-").unwrap(), "s60.chatango.com");
        assert_eq!(room_handle("My_Room-1").unwrap(), "my_room-1");
        for input in [
            "%",
            "%ZZ",
            "%F0%9F",
            "%00",
            "%0d",
            "%0A",
            "%3A",
            "%2f",
            "%41",
            "%25F0",
            "a.b",
            "a:b",
            "x#y",
            "x?y",
            "a b",
            "a\0",
            "a\n",
            "café",
            "Kelvin",
            &"a".repeat(65),
        ] {
            assert_eq!(room_handle(input), Err(SendError::InvalidRoom), "{input:?}");
        }
    }

    #[test]
    fn weighted_routing_includes_shard_62() {
        assert_eq!(room_host("iu").unwrap(), "s62.chatango.com");
    }

    #[test]
    fn weighted_routing_uses_the_available_suffix() {
        assert_eq!(room_host("groupazz").unwrap(), "s59.chatango.com");
        assert_eq!(room_host("groupa12").unwrap(), "s71.chatango.com");
    }

    #[test]
    fn routing_normalizes_names_and_rejects_invalid_handles() {
        assert_eq!(room_host("  GROUPA12  "), room_host("groupa12"));
        assert_eq!(room_host("invalid:room"), Err(SendError::InvalidRoom));
        assert_eq!(room_host("room\ncommand"), Err(SendError::InvalidRoom));
        assert_eq!(room_host("   "), Err(SendError::EmptyRoom));
    }

    #[test]
    fn text_sends_escape_content_without_inserting_presentation() {
        assert_eq!(
            room_message("a1z9", "0", "hello\n<world>"),
            Ok("bm:a1z9:0:hello\r&lt;world&gt;\r\n".into()),
        );
    }

    #[test]
    fn trusted_markup_is_preserved_without_allowing_frame_injection() {
        assert_eq!(
            room_markup("a1z9", "0", "<b>hello</b>\r\nnext\0"),
            Ok("bm:a1z9:0:<b>hello</b>\rnext&#0;\r\n".into()),
        );
    }

    #[test]
    fn frame_fields_cannot_inject_commands_and_line_breaks_are_normalized() {
        for channel in ["", "0\0bm:other", "0\r\n", "4294967296", "-1"] {
            assert_eq!(
                room_message("id", channel, "hello"),
                Err(SendError::InvalidChannel)
            );
        }
        assert_eq!(
            room_message("id", "0", "a\r\nb\rc\n\0").unwrap(),
            "bm:id:0:a\rb\rc\r&#0;\r\n"
        );
        assert_eq!(
            room_markup("id", "0", "<n123abc/><f x10abc='1'>custom</f>").unwrap(),
            "bm:id:0:<n123abc/><f x10abc='1'>custom</f>\r\n"
        );
    }

    #[test]
    fn markup_line_breaks_cost_one_byte_without_creating_another_frame() {
        let frame = room_markup("id", "0", "a<br/>b\r\nc\rd\n\ne\0").unwrap();
        assert_eq!(frame, "bm:id:0:a\rb\rc\rd\r\re&#0;\r\n");
        assert_eq!(frame.matches("\r\n").count(), 1);
        assert_eq!(
            room_message("id", "0", "<br/>").unwrap(),
            "bm:id:0:&lt;br/&gt;\r\n"
        );
    }

    #[test]
    fn accepts_widget_client_id_lengths() {
        for id in ["0", "ab", "abc", "a1z9"] {
            assert!(room_message(id, "0", "test").is_ok());
        }
        for id in ["", "abcde", "ABCD", "ab-c"] {
            assert_eq!(
                room_message(id, "0", "test"),
                Err(SendError::InvalidClientId)
            );
        }
    }
}
