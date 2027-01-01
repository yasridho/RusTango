//! Private-message framing without application-specific presentation.
//!
//! These functions construct frames locally. They do not authenticate, open a
//! connection or establish delivery. Most applications should use
//! [`crate::client::PmInbox`] and [`crate::client::PmHandle::send_message`].
//!
//! ```
//! use chatango::pm::pm_message;
//! use chatango::client::ClientError;
//!
//! let frame = pm_message(" Bot ", "Hello <world>")?;
//! assert_eq!(frame, "msg:bot:<m v=\"1\">Hello &lt;world&gt;</m>\r\n");
//! # Ok::<(), ClientError>(())
//! ```

use crate::client::ClientError;

/// Encodes ordinary PM text, using Chatango paragraphs for line breaks.
/// This adds no name color, font, or text color.
pub fn escape_text(text: &str) -> String {
    let escaped = crate::room::escape_text(text);
    if escaped.contains('\r') {
        format!("<P>{}</P>", escaped.replace('\r', "</P><P>"))
    } else {
        escaped
    }
}

/// Constructs a text PM with the protocol's message envelope.
/// The recipient is trimmed/lowercased and text is escaped without a style.
///
/// # Errors
///
/// Returns [`ClientError::InvalidCredentials`] for a blank recipient and
/// [`ClientError::Protocol`] for empty content or a recipient containing frame
/// delimiters. Success only means frame construction completed.
pub fn pm_message(account: &str, message: &str) -> Result<String, ClientError> {
    if message.is_empty() {
        return Err(ClientError::Protocol);
    }
    pm_markup(account, &format!("<m v=\"1\">{}</m>", escape_text(message)))
}

/// Preserves complete caller-supplied PM markup, including its message envelope.
/// Frame delimiters are encoded; the library adds no presentation tags.
/// The caller is responsible for including the intended PM envelope and markup.
///
/// # Errors
///
/// Uses the same recipient and nonempty-content validation as [`pm_message`].
pub fn pm_markup(account: &str, markup: &str) -> Result<String, ClientError> {
    let account = crate::canonical_name(account).ok_or(ClientError::InvalidCredentials)?;
    if account.contains([':', '\r', '\n', '\0']) || markup.is_empty() {
        return Err(ClientError::Protocol);
    }
    let markup = markup
        .replace('\0', "&#0;")
        .replace("\r\n", "\r")
        .replace('\n', "\r")
        .replace("<br/>", "\r");
    Ok(format!("msg:{account}:{markup}\r\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_has_only_the_protocol_envelope_and_round_trips_special_characters() {
        let text = "A & <tag> ' \"\nsecond\0\u{2067}مرحبا\u{2069}";
        let frame = pm_message(" Alice ", text).unwrap();
        assert!(frame.starts_with("msg:alice:<m v=\"1\"><P>A &amp; &lt;tag&gt;"));
        let markup = frame
            .strip_prefix("msg:alice:")
            .unwrap()
            .strip_suffix("\r\n")
            .unwrap();
        assert_eq!(crate::visible_pm_markup(markup), text);
        assert!(!markup.contains("<n"));
        assert!(!markup.contains("<g"));
    }

    #[test]
    fn caller_markup_is_preserved_and_cannot_inject_another_frame() {
        let markup = "<n123456/><m v=\"1\"><g x12sabcdef=\"1\">hello</g></m>";
        assert_eq!(
            pm_markup("alice", markup).unwrap(),
            format!("msg:alice:{markup}\r\n")
        );
        assert_eq!(
            pm_markup("alice", "one\0two\r\nthree").unwrap(),
            "msg:alice:one&#0;two\rthree\r\n"
        );
        assert!(pm_markup("alice\r\nmsg:bob", markup).is_err());
        assert!(pm_message("alice", "").is_err());
    }
}
