//! First-party XML paths and payloads used by the Chatango widget.
#![deny(missing_docs)]

use super::resources::message_background_image_url;
use super::{ClientError, RoomMetadata};
use std::collections::BTreeMap;

/// Public, user-supplied profile data. It can contain personal information;
/// callers should avoid logging or persisting it unless that is explicitly needed.
///
/// Returned by [`crate::client::user_profile`]. Optional fields describe what the
/// profile resource supplied; they do not establish account ownership, online
/// presence or completeness of the legacy full profile. Text remains untrusted
/// input when rendered in another format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserProfile {
    /// The normalized account requested by the caller.
    pub account: String,
    /// Exact HTTP-date supplied by the resource's `Last-Modified` header.
    pub last_modified: Option<String>,
    /// The mini-profile body after XML entity and percent decoding.
    /// Any markup in this text is not sanitized for use in application HTML.
    pub about: String,
    /// Profile-supplied birth-date text, without a calendar-format assumption.
    pub birth_date: Option<String>,
    /// Profile-supplied location fields, if the XML contains a location element.
    pub location: Option<ProfileLocation>,
    /// Profile-supplied sex field, retained as text.
    pub sex: Option<String>,
    /// Positive profile `<d>` expiration value in Unix seconds, when present.
    /// Use [`crate::client::premium_status`] for a direct premium category;
    /// this field alone cannot distinguish payer from gift-recipient status.
    pub premium_expires_at: Option<u64>,
}

/// Location text and optional attributes from a public mini-profile.
/// Coordinates and country codes are preserved as supplied, not geocoded or validated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileLocation {
    /// Display location from the profile's `l` element.
    pub name: String,
    /// Raw latitude attribute (`lat`), if supplied.
    pub latitude: Option<String>,
    /// Raw longitude attribute (`lon`), if supplied.
    pub longitude: Option<String>,
    /// Raw country-code attribute (`c`), if supplied.
    pub country_code: Option<String>,
}

/// Public message-background settings returned by [`crate::client::message_background`].
///
/// These describe the stored settings. They do not activate a session background
/// or prove the account's current entitlement. Use [`Self::uses_image`] and
/// [`Self::image_url`] for the enabled image; use
/// [`crate::client::profile_resources`] to construct its location regardless of
/// whether it is enabled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageBackground {
    /// The normalized account requested by the caller.
    pub account: String,
    /// Exact HTTP-date supplied by the resource's `Last-Modified` header.
    pub last_modified: Option<String>,
    /// Raw widget alignment code (`align`), for example `"tl"` or `"br"`.
    pub alignment: String,
    /// Background opacity (`bgalp`); the widget expresses it as a percentage.
    /// The value is retained as received and is not clamped to 100.
    pub background_alpha: u8,
    /// Six hexadecimal background-color digits (`bgc`), without a `#` prefix.
    pub background_color: String,
    /// Positive raw `hasrec` revision/time value; missing or zero becomes `None`.
    /// Its persisted units are not established, so do not convert it to Unix
    /// seconds, milliseconds or a recording-enabled boolean without more evidence.
    pub recording_revision: Option<u64>,
    /// Image opacity (`ialp`), retained without clamping its percentage value.
    pub image_alpha: u8,
    /// Whether the settings' `isvid` flag is `1`.
    pub is_video: bool,
    /// Whether the settings' `tile` flag is `1`.
    pub tiled: bool,
    /// Whether the settings enable an image (`useimg=1`).
    pub uses_image: bool,
    /// Adjacent image URL constructed by the widget when `uses_image` is true.
    pub image_url: Option<String>,
}

impl MessageBackground {
    /// Returns the historical AV recording URL when the profile metadata
    /// advertises video. The flag alone does not establish media availability.
    pub fn video_url(&self) -> Option<String> {
        if self.is_video {
            super::resources::recording_url(&self.account).ok()
        } else {
            None
        }
    }
}

/// Widget language codes supported by [`crate::client::language_pack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WidgetLanguage {
    /// German (`de`).
    German,
    /// Spanish (`es`).
    Spanish,
    /// French (`fr`).
    French,
    /// Polish (`pl`).
    Polish,
    /// Portuguese (`pt`).
    Portuguese,
    /// Italian (`it`).
    Italian,
    /// Turkish (`tr`).
    Turkish,
    /// Russian (`ru`).
    Russian,
}

impl WidgetLanguage {
    /// Returns the code used in Chatango's localized resource filename.
    pub fn code(self) -> &'static str {
        match self {
            Self::German => "de",
            Self::Spanish => "es",
            Self::French => "fr",
            Self::Polish => "pl",
            Self::Portuguese => "pt",
            Self::Italian => "it",
            Self::Turkish => "tr",
            Self::Russian => "ru",
        }
    }
}

/// A localized widget string pack returned by [`crate::client::language_pack`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanguagePack {
    /// Requested and validated pack name.
    pub name: String,
    /// Language selected for this pack.
    pub language: WidgetLanguage,
    /// Exact HTTP-date supplied by the resource's `Last-Modified` header.
    pub last_modified: Option<String>,
    /// String identifiers mapped to their XML-decoded localized text.
    pub strings: BTreeMap<String, String>,
}

pub(super) fn language_pack_path(
    pack: &str,
    language: WidgetLanguage,
) -> Result<String, ClientError> {
    if pack.is_empty()
        || !pack
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(ClientError::Protocol);
    }
    Ok(format!("/lang-xml/{pack}_{}.xml", language.code()))
}

pub(super) fn parse_room_metadata(room: &str, xml: &str) -> Result<RoomMetadata, ClientError> {
    // The content service can return a placeholder image with HTTP 200.
    // Require the widget's gp envelope before applying empty-field defaults.
    let tag = start_tag(xml, "gp").ok_or(ClientError::Protocol)?;
    let profile = if tag.trim_end().ends_with("/>") {
        ""
    } else {
        element(xml, "gp").ok_or(ClientError::Protocol)?.1
    };
    let title = element_text(profile, "title")
        .map(decode_group_field)
        .transpose()?
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| room.to_owned());
    let description = element_text(profile, "desc")
        .map(decode_group_field)
        .transpose()?
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "None".to_owned());
    Ok(RoomMetadata {
        title,
        description,
        last_modified: None,
    })
}

/// Extract just the public premium timestamp, independently of biography fields.
pub(super) fn parse_profile_expiration(xml: &str) -> Result<Option<u64>, ClientError> {
    if start_tag(xml, "mod").is_none() {
        return Err(ClientError::Protocol);
    }
    nonempty_element(xml, "d")
        .map(decode_xml_entities)
        .transpose()?
        .map(|value| value.parse::<u64>().map_err(|_| ClientError::Protocol))
        .transpose()
        .map(|value| value.filter(|&timestamp| timestamp > 0))
}

pub(super) fn parse_user_profile(account: &str, xml: &str) -> Result<UserProfile, ClientError> {
    if start_tag(xml, "mod").is_none() {
        return Err(ClientError::Protocol);
    }
    let about = element_text(xml, "body")
        .map(decode_profile_body)
        .transpose()?
        .unwrap_or_default();
    let birth_date = nonempty_element(xml, "b")
        .map(decode_xml_entities)
        .transpose()?;
    let sex = nonempty_element(xml, "s")
        .map(decode_xml_entities)
        .transpose()?;
    let premium_expires_at = parse_profile_expiration(xml)?;
    let location = element(xml, "l")
        .map(|(tag, value)| -> Result<ProfileLocation, ClientError> {
            Ok(ProfileLocation {
                name: decode_xml_entities(value)?,
                latitude: attribute(tag, "lat").map(decode_xml_entities).transpose()?,
                longitude: attribute(tag, "lon").map(decode_xml_entities).transpose()?,
                country_code: attribute(tag, "c").map(decode_xml_entities).transpose()?,
            })
        })
        .transpose()?;
    Ok(UserProfile {
        account: account.to_owned(),
        last_modified: None,
        about,
        birth_date,
        location,
        sex,
        premium_expires_at,
    })
}

pub(super) fn parse_message_background(
    account: &str,
    xml: &str,
) -> Result<MessageBackground, ClientError> {
    let tag = start_tag(xml, "bgi").ok_or(ClientError::Protocol)?;
    let alignment = required_attribute(tag, "align")?.to_owned();
    let background_alpha = parse_u8_attribute(tag, "bgalp")?;
    let background_color = required_attribute(tag, "bgc")?.to_owned();
    if background_color.len() != 6
        || !background_color
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ClientError::Protocol);
    }
    let image_alpha = parse_u8_attribute(tag, "ialp")?;
    let uses_image = boolean_attribute(tag, "useimg");
    Ok(MessageBackground {
        account: account.to_owned(),
        last_modified: None,
        alignment,
        background_alpha,
        background_color,
        recording_revision: attribute(tag, "hasrec")
            .map(|value| value.parse::<u64>().map_err(|_| ClientError::Protocol))
            .transpose()?
            .filter(|&value| value > 0),
        image_alpha,
        is_video: boolean_attribute(tag, "isvid"),
        tiled: boolean_attribute(tag, "tile"),
        uses_image,
        image_url: uses_image.then(|| message_background_image_url(account)),
    })
}

pub(super) fn parse_language_pack(
    pack: &str,
    language: WidgetLanguage,
    xml: &str,
) -> Result<LanguagePack, ClientError> {
    let root = start_tag(xml, "lpack").ok_or(ClientError::Protocol)?;
    if attribute(root, "name") != Some(pack) {
        return Err(ClientError::Protocol);
    }
    let mut strings = BTreeMap::new();
    let mut remainder = xml;
    while let Some(offset) = remainder.find("<str ") {
        remainder = &remainder[offset..];
        let tag = start_tag(remainder, "str").ok_or(ClientError::Protocol)?;
        let id = required_attribute(tag, "id")?;
        let tag_length = tag.len();
        let end = remainder[tag_length..]
            .find("</str>")
            .ok_or(ClientError::Protocol)?;
        let value = &remainder[tag_length..tag_length + end];
        strings.insert(id.to_owned(), decode_xml_entities(value)?);
        remainder = &remainder[tag_length + end + "</str>".len()..];
    }
    Ok(LanguagePack {
        name: pack.to_owned(),
        language,
        last_modified: None,
        strings,
    })
}

fn decode_group_field(value: &str) -> Result<String, ClientError> {
    let value = decode_xml_entities(value)?;
    super::percent_decode(&value.replace('+', " "))
}

fn decode_profile_body(value: &str) -> Result<String, ClientError> {
    super::percent_decode(&decode_xml_entities(value)?)
}

fn decode_xml_entities(value: &str) -> Result<String, ClientError> {
    let mut output = String::with_capacity(value.len());
    let mut remainder = value;
    while let Some(offset) = remainder.find('&') {
        output.push_str(&remainder[..offset]);
        let entity_start = offset + 1;
        let entity_end = entity_start
            + remainder[entity_start..]
                .find(';')
                .ok_or(ClientError::Protocol)?;
        let entity = &remainder[entity_start..entity_end];
        let character = match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            value if value.starts_with("#x") => char::from_u32(
                u32::from_str_radix(&value[2..], 16).map_err(|_| ClientError::Protocol)?,
            )
            .ok_or(ClientError::Protocol)?,
            value if value.starts_with('#') => value[1..]
                .parse::<u32>()
                .ok()
                .and_then(char::from_u32)
                .ok_or(ClientError::Protocol)?,
            _ => return Err(ClientError::Protocol),
        };
        output.push(character);
        remainder = &remainder[entity_end + 1..];
    }
    output.push_str(remainder);
    Ok(output)
}

fn nonempty_element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    element_text(xml, name)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn element_text<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    element(xml, name).map(|(_, value)| value)
}

fn element<'a>(xml: &'a str, name: &str) -> Option<(&'a str, &'a str)> {
    let tag = start_tag(xml, name)?;
    let tag_offset = tag.as_ptr() as usize - xml.as_ptr() as usize;
    let content_start = tag_offset + tag.len();
    let end_marker = format!("</{name}>");
    let content_end = content_start + xml[content_start..].find(&end_marker)?;
    Some((tag, &xml[content_start..content_end]))
}

fn start_tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("<{name}");
    let mut search_from = 0;
    while let Some(offset) = xml[search_from..].find(&marker) {
        let start = search_from + offset;
        let boundary = xml.as_bytes().get(start + marker.len()).copied()?;
        if boundary == b'>' || boundary == b'/' || boundary.is_ascii_whitespace() {
            let end = start + xml[start..].find('>')? + 1;
            return Some(&xml[start..end]);
        }
        search_from = start + marker.len();
    }
    None
}

fn required_attribute<'a>(tag: &'a str, name: &str) -> Result<&'a str, ClientError> {
    attribute(tag, name).ok_or(ClientError::Protocol)
}

fn parse_u8_attribute(tag: &str, name: &str) -> Result<u8, ClientError> {
    required_attribute(tag, name)?
        .parse()
        .map_err(|_| ClientError::Protocol)
}

fn boolean_attribute(tag: &str, name: &str) -> bool {
    attribute(tag, name) == Some("1")
}

fn attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("{name}=\"");
    let start = tag.find(&marker)? + marker.len();
    let end = start + tag[start..].find('"')?;
    Some(&tag[start..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_profile_decodes_the_widget_xml_fields() {
        let xml = "<gp><title>Highland%20Paradise</title><desc>Room+without%20rules%2C%20welcome%21</desc></gp>";
        assert_eq!(
            parse_room_metadata("example", xml),
            Ok(RoomMetadata {
                title: "Highland Paradise".into(),
                description: "Room without rules, welcome!".into(),
                last_modified: None,
            })
        );
        assert_eq!(
            parse_room_metadata("plain-room", "<gp></gp>"),
            Ok(RoomMetadata {
                title: "plain-room".into(),
                description: "None".into(),
                last_modified: None,
            })
        );
    }

    #[test]
    fn group_profile_rejects_non_profile_responses_but_keeps_valid_empty_profiles() {
        let jpeg = String::from_utf8_lossy(b"\xff\xd8\xff\xe0JFIF");
        for body in [
            "",
            "<html><title>404 Not Found</title><body>nginx</body></html>",
            "<gprofile><title>Wrong root</title></gprofile>",
            "<mod><title>User profile</title></mod>",
            "<gp><title>Truncated profile</title>",
            jpeg.as_ref(),
        ] {
            assert_eq!(
                parse_room_metadata("room", body),
                Err(ClientError::Protocol)
            );
        }
        assert_eq!(
            parse_room_metadata("room", "<?xml version=\"1.0\"?><gp />"),
            Ok(RoomMetadata {
                title: "room".into(),
                description: "None".into(),
                last_modified: None,
            })
        );
        assert_eq!(
            parse_room_metadata(
                "room",
                "<root><title>Unrelated title</title><gp><title>Room</title><desc>Its+description</desc></gp></root>"
            ),
            Ok(RoomMetadata {
                title: "Room".into(),
                description: "Its description".into(),
                last_modified: None,
            })
        );
    }

    #[test]
    fn user_profile_matches_the_mod1_payload_consumed_by_the_widget() {
        let xml = concat!(
            "<mod n=\"1\"><body>Hello+there%21%20%26amp%3B</body><s>F</s><b>2000-01-02</b>",
            "<l lat=\"-6.2\" lon=\"106.8\" c=\"ID\">Jakarta &amp; Bogor</l><d>1519867007</d></mod>"
        );
        assert_eq!(
            parse_user_profile("alice", xml),
            Ok(UserProfile {
                account: "alice".into(),
                last_modified: None,
                about: "Hello+there! &amp;".into(),
                birth_date: Some("2000-01-02".into()),
                location: Some(ProfileLocation {
                    name: "Jakarta & Bogor".into(),
                    latitude: Some("-6.2".into()),
                    longitude: Some("106.8".into()),
                    country_code: Some("ID".into()),
                }),
                sex: Some("F".into()),
                premium_expires_at: Some(1_519_867_007),
            })
        );
    }

    #[test]
    fn user_profile_treats_a_zero_premium_timestamp_as_no_expiration() {
        let profile = parse_user_profile("alice", "<mod><d>0</d></mod>").unwrap();

        assert_eq!(profile.premium_expires_at, None);
    }

    #[test]
    fn message_background_matches_the_bgi_attributes_consumed_by_the_widget() {
        let xml = "<bgi align=\"tr\" bgalp=\"58\" bgc=\"000000\" hasrec=\"0\" ialp=\"100\" isvid=\"0\" tile=\"1\" useimg=\"1\"/>";
        assert_eq!(
            parse_message_background("bot", xml),
            Ok(MessageBackground {
                account: "bot".into(),
                last_modified: None,
                alignment: "tr".into(),
                background_alpha: 58,
                background_color: "000000".into(),
                recording_revision: None,
                image_alpha: 100,
                is_video: false,
                tiled: true,
                uses_image: true,
                image_url: Some("https://ust.chatango.com/profileimg/b/o/bot/msgbg.jpg".into(),),
            })
        );
    }

    #[test]
    fn message_background_omits_the_image_when_the_widget_disables_it() {
        let xml =
            "<bgi align=\"bl\" bgalp=\"100\" bgc=\"ffffff\" ialp=\"0\" tile=\"0\" useimg=\"0\"/>";
        let background = parse_message_background("bot", xml).unwrap();

        assert!(!background.uses_image);
        assert_eq!(background.image_url, None);
    }

    #[test]
    fn background_revision_preserves_the_value_instead_of_testing_a_boolean() {
        for value in [1, 1_797_121_168_540, u64::MAX] {
            let xml = format!(
                "<bgi align=\"tl\" bgalp=\"100\" bgc=\"ffffff\" ialp=\"100\" hasrec=\"{value}\"/>"
            );
            let background = parse_message_background("bot", &xml).unwrap();
            assert_eq!(background.recording_revision, Some(value));
        }
        let invalid = "<bgi align=\"tl\" bgalp=\"100\" bgc=\"ffffff\" ialp=\"100\" hasrec=\"-1\"/>";
        assert_eq!(
            parse_message_background("bot", invalid),
            Err(ClientError::Protocol)
        );
    }

    #[test]
    fn language_pack_reads_the_widget_string_map() {
        let xml = concat!(
            "<lpack name=\"basic_group\">",
            "<str id=\"yes\">S&#237;</str><str id=\"company\">Chatango &amp; friends</str>",
            "</lpack>"
        );
        let pack = parse_language_pack("basic_group", WidgetLanguage::Spanish, xml).unwrap();
        assert_eq!(pack.strings["yes"], "Sí");
        assert_eq!(pack.strings["company"], "Chatango & friends");
        assert_eq!(
            language_pack_path("basic_group", WidgetLanguage::Spanish).unwrap(),
            "/lang-xml/basic_group_es.xml"
        );
        assert!(language_pack_path("../login", WidgetLanguage::Spanish).is_err());
    }
}
