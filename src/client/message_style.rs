//! Saved and explicitly applied Chatango presentation settings.
#![deny(missing_docs)]

use super::ClientError;
use serde_json::Value;
use std::collections::BTreeMap;

/// Saved message presentation preferences from `msgstyles.json`.
///
/// [`crate::client::message_style`] merges supplied fields over Chatango's widget
/// defaults, checks known field types, and retains unrecognized fields. Numeric
/// settings such as font size remain strings because that is the source format.
/// Fetching preferences does not change an existing session. Set
/// [`SessionOptions::message_style`](crate::client::SessionOptions::message_style)
/// when opening a room or PM session to apply them to outgoing messages.
///
/// [`Default`] supplies Chatango defaults: font identifier `"0"`, font size `"11"`,
/// empty colors, no bold/italics/underline, styles enabled and background `"0"`.
/// Empty colors mean no saved override, not a specific color selected by this
/// library. Stored background/style preferences do not establish premium status.
///
/// # Examples
///
/// ```
/// use chatango::client::MessageStyle;
///
/// let style = MessageStyle::default();
/// assert_eq!(style.font_size, "11");
/// assert!(style.styles_on);
/// assert!(!style.bold);
/// assert!(style.name_color.is_empty());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageStyle {
    /// Chatango font identifier (`fontFamily`), not a CSS font-family declaration.
    pub font_family: String,
    /// Saved font-size string (`fontSize`), defaulting to `"11"`.
    pub font_size: String,
    /// Saved text-color string (`textColor`); empty means no saved override.
    pub text_color: String,
    /// Saved account-name color (`nameColor`); empty means no saved override.
    pub name_color: String,
    /// Whether the saved text preference enables bold.
    pub bold: bool,
    /// Whether the saved text preference enables italics.
    pub italics: bool,
    /// Whether the saved text preference enables underlining.
    pub underline: bool,
    /// Overall saved style preference (`stylesOn`), defaulting to `true`.
    pub styles_on: bool,
    /// Raw background-choice string (`usebackground`), defaulting to `"0"`.
    /// This does not indicate whether the account is entitled to use a background.
    pub use_background: String,
    /// Unrecognized JSON fields, with their original keys and JSON value types.
    /// Known fields are exposed above and removed from this map.
    pub additional_fields: BTreeMap<String, Value>,
}

impl Default for MessageStyle {
    fn default() -> Self {
        Self {
            font_family: "0".into(),
            font_size: "11".into(),
            text_color: String::new(),
            name_color: String::new(),
            bold: false,
            italics: false,
            underline: false,
            styles_on: true,
            use_background: "0".into(),
            additional_fields: BTreeMap::new(),
        }
    }
}

impl MessageStyle {
    /// Whether the saved background preference requests the account background.
    /// The server still applies its premium and room restrictions.
    pub fn background_enabled(&self) -> bool {
        self.use_background == "1"
    }

    /// Builds a room font tag using the configured font face and size.
    /// An explicit color can be used for intentional highlighting.
    pub fn room_font_tag(&self, color: &str) -> Result<String, ClientError> {
        let (_, font, size, _) = self.validated_fields()?;
        if !valid_color(color) || color.is_empty() {
            return Err(ClientError::Protocol);
        }
        Ok(format!("<f x{size:02}{color}=\"{font}\">"))
    }

    /// Applies account name and default font settings to a room message.
    /// Existing leading font markup is preserved as the initial font selection.
    /// Name color precedes the font tag, as in the widget protocol.
    pub fn room_markup(&self, content: &str, markup: bool) -> Result<String, ClientError> {
        if content.is_empty() {
            return Err(ClientError::Protocol);
        }
        let content = if markup {
            content.to_owned()
        } else {
            crate::room::escape_text(content)
        };
        if !self.styles_on {
            return Ok(content);
        }
        let (name, _, _, text) = self.validated_fields()?;
        let mut output = String::new();
        let body = if let Some((tag, rest)) = content
            .strip_prefix("<n")
            .and_then(|value| value.split_once("/>"))
        {
            output.push_str(&format!("<n{tag}/>"));
            rest
        } else {
            if !name.is_empty() {
                output.push_str(&format!("<n{name}/>"));
            }
            content.as_str()
        };
        if !body.starts_with("<f ") && !text.is_empty() {
            output.push_str(&self.room_font_tag(text)?);
        }
        output.push_str(body);
        Ok(output)
    }

    /// Escapes ordinary PM text and applies the same saved name and font
    /// preferences using Chatango's private-message envelope.
    pub fn pm_markup(&self, content: &str) -> Result<String, ClientError> {
        if content.is_empty() {
            return Err(ClientError::Protocol);
        }
        let content = crate::pm::escape_text(content);
        if !self.styles_on {
            return Ok(format!("<m v=\"1\">{content}</m>"));
        }
        let (name, font, size, text) = self.validated_fields()?;
        let name = if name.is_empty() {
            String::new()
        } else {
            format!("<n{name}/>")
        };
        let text = if text.is_empty() {
            content
        } else {
            format!("<g x{size:02}s{text}=\"{font}\">{content}</g>")
        };
        Ok(format!("{name}<m v=\"1\">{text}</m>"))
    }

    fn validated_fields(&self) -> Result<(&str, &str, u8, &str), ClientError> {
        let size = self
            .font_size
            .parse::<u8>()
            .map_err(|_| ClientError::Protocol)?;
        if !valid_color(&self.name_color)
            || !valid_color(&self.text_color)
            || self.font_family.is_empty()
            || self.font_family.len() > 2
            || !self.font_family.bytes().all(|byte| byte.is_ascii_digit())
            || !self.font_size.bytes().all(|byte| byte.is_ascii_digit())
            || !(8..=99).contains(&size)
        {
            return Err(ClientError::Protocol);
        }
        Ok((&self.name_color, &self.font_family, size, &self.text_color))
    }
}

fn valid_color(value: &str) -> bool {
    value.is_empty()
        || ((value.len() == 3 || value.len() == 6)
            && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

pub(super) fn parse_message_style(bytes: &[u8]) -> Result<MessageStyle, ClientError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| ClientError::Protocol)?;
    let Value::Object(mut fields) = value else {
        return Err(ClientError::Protocol);
    };
    let defaults = MessageStyle::default();
    Ok(MessageStyle {
        font_family: string(&mut fields, "fontFamily", defaults.font_family)?,
        font_size: string(&mut fields, "fontSize", defaults.font_size)?,
        text_color: string(&mut fields, "textColor", defaults.text_color)?,
        name_color: string(&mut fields, "nameColor", defaults.name_color)?,
        bold: boolean(&mut fields, "bold", defaults.bold)?,
        italics: boolean(&mut fields, "italics", defaults.italics)?,
        underline: boolean(&mut fields, "underline", defaults.underline)?,
        styles_on: boolean(&mut fields, "stylesOn", defaults.styles_on)?,
        use_background: string(&mut fields, "usebackground", defaults.use_background)?,
        additional_fields: fields.into_iter().collect(),
    })
}

fn string(
    fields: &mut serde_json::Map<String, Value>,
    key: &str,
    default: String,
) -> Result<String, ClientError> {
    match fields.remove(key) {
        None => Ok(default),
        Some(Value::String(value)) => Ok(value),
        _ => Err(ClientError::Protocol),
    }
}

fn boolean(
    fields: &mut serde_json::Map<String, Value>,
    key: &str,
    default: bool,
) -> Result<bool, ClientError> {
    match fields.remove(key) {
        None => Ok(default),
        Some(Value::Bool(value)) => Ok(value),
        _ => Err(ClientError::Protocol),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_style_preserves_intentional_font_spans_without_duplicate_prefixes() {
        let style = MessageStyle {
            name_color: "8e8c8f".into(),
            text_color: "d4d5d7".into(),
            font_family: "2".into(),
            font_size: "11".into(),
            use_background: "1".into(),
            ..MessageStyle::default()
        };
        assert_eq!(
            style.room_markup("hello <world>", false).unwrap(),
            "<n8e8c8f/><f x11d4d5d7=\"2\">hello &lt;world&gt;"
        );
        assert_eq!(
            style.room_markup("<f xE5E7EB='0'>hello", true).unwrap(),
            "<n8e8c8f/><f xE5E7EB='0'>hello"
        );
        assert_eq!(
            style.room_markup("<n000/>hello", true).unwrap(),
            "<n000/><f x11d4d5d7=\"2\">hello"
        );
        assert_eq!(
            style.pm_markup("hello").unwrap(),
            "<n8e8c8f/><m v=\"1\"><g x11sd4d5d7=\"2\">hello</g></m>"
        );
        assert!(style.background_enabled());
    }

    #[test]
    fn saved_preferences_override_only_the_supplied_defaults_and_keep_new_fields() {
        let style = parse_message_style(br#"{"fontSize":"14","nameColor":"123abc","bold":true,"futureSetting":{"enabled":true}}"#).unwrap();
        assert_eq!(style.font_size, "14");
        assert_eq!(style.name_color, "123abc");
        assert!(style.bold);
        assert_eq!(style.font_family, "0");
        assert!(style.styles_on);
        assert_eq!(style.additional_fields["futureSetting"]["enabled"], true);
        assert_eq!(parse_message_style(b"{}").unwrap(), MessageStyle::default());
    }

    #[test]
    fn invalid_content_and_wrong_field_types_do_not_become_default_settings() {
        for body in [
            "null",
            "[]",
            "<html>error</html>",
            "{",
            r#"{"bold":"false"}"#,
            r#"{"fontSize":14}"#,
            r#"{"stylesOn":null}"#,
        ] {
            assert_eq!(
                parse_message_style(body.as_bytes()),
                Err(ClientError::Protocol)
            );
        }
    }
}
