//! Canonical resource paths from Chatango's client, independent of any session.
#![deny(missing_docs)]

use super::ClientError;
use reqwest::Url;

const USER_CONTENT: &str = "https://ust.chatango.com";
const FULL_PROFILE_IMAGES: &str = "https://fp.chatango.com";

/// Canonical locations of an account's public profile and presentation resources.
///
/// Obtain this value with [`profile_resources`]. Construction is local: no
/// resource is fetched, and the URLs do not establish account registration,
/// resource availability, premium entitlement, or whether a background is enabled.
/// All URLs use HTTPS. Profile full images use `fp.chatango.com`; the other
/// resources use `ust.chatango.com`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileResources {
    /// The trimmed, lowercase account handle used to construct the paths.
    pub account: String,
    /// The `mod1.xml` mini-profile, read by [`crate::client::user_profile`].
    pub mini_profile_url: String,
    /// The widget's full profile picture location (`full.jpg` on the `fp` host).
    pub full_image_url: String,
    /// The profile thumbnail location (`thumb.jpg`).
    pub thumbnail_url: String,
    /// Saved `msgstyles.json` settings, read by [`crate::client::message_style`].
    pub message_style_url: String,
    /// The `msgbg.xml` settings, read by [`crate::client::message_background`].
    pub message_background_url: String,
    /// Adjacent `msgbg.jpg` location, whether or not the settings enable it.
    pub message_background_image_url: String,
    /// The account's `custom_profile.css`; the library does not render this CSS.
    pub stylesheet_url: String,
}

/// Builds the widget's account-resource URLs without making network requests.
///
/// The handle is trimmed and lowercased. Profiles use their first two initials,
/// repeating the first for a one-character handle. A hyphen or underscore in
/// either of the first two positions selects Chatango's `/sp/sp...` path.
///
/// # Errors
///
/// Returns [`ClientError::Protocol`] when the normalized handle is empty or contains
/// characters other than ASCII letters, digits, hyphens and underscores. Passing validation does not
/// establish that the account exists.
///
/// # Examples
///
/// ```
/// use chatango::client::{profile_resources, ClientError};
///
/// let profile = profile_resources(" BOT ")?;
/// assert_eq!(profile.account, "bot");
/// assert_eq!(profile.full_image_url,
///     "https://fp.chatango.com/profileimg/b/o/bot/full.jpg");
/// let special = profile_resources("_atlas")?;
/// assert!(special.mini_profile_url.contains("/profileimg/sp/sp_atlas/"));
/// # Ok::<(), ClientError>(())
/// ```
pub fn profile_resources(account: &str) -> Result<ProfileResources, ClientError> {
    let account = normalized_handle(account)?;
    let image_path = format!("/profileimg{}", sharded_handle_path(&account));
    Ok(ProfileResources {
        mini_profile_url: format!("{USER_CONTENT}{}", user_profile_path(&account)),
        full_image_url: format!("{FULL_PROFILE_IMAGES}{image_path}/full.jpg"),
        thumbnail_url: format!("{USER_CONTENT}{image_path}/thumb.jpg"),
        message_style_url: format!("{USER_CONTENT}{}", message_style_path(&account)),
        message_background_url: format!("{USER_CONTENT}{}", message_background_path(&account)),
        message_background_image_url: message_background_image_url(&account),
        stylesheet_url: format!("{USER_CONTENT}{image_path}/custom_profile.css"),
        account,
    })
}

/// The thumbnail and full-size locations for one uploaded message image.
///
/// Construct with [`uploaded_image_urls`] or recognize an existing URL with
/// [`Self::from_url`]. These are the `/um/.../img/` resources embedded in messages,
/// separate from profile pictures and their special-character sharding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedImageUrls {
    /// The HTTPS `t_<id>.jpg` thumbnail location.
    pub thumbnail_url: String,
    /// The HTTPS `l_<id>.jpg` full-size location for the same uploader and ID.
    pub full_size_url: String,
}

/// Builds a paired message-upload URL. Upload paths use alphanumeric account
/// names and their first two initials, independently of profile special sharding.
/// The decimal image ID is retained exactly, including leading zeroes.
/// Construction does not upload or download an image.
///
/// # Errors
///
/// Returns [`ClientError::Protocol`] if the normalized account is empty or not
/// entirely ASCII alphanumeric, or if `image_id` is empty or contains anything
/// except ASCII decimal digits. Hyphens and underscores accepted by
/// [`profile_resources`] are not accepted by this upload-path helper.
///
/// # Examples
///
/// ```
/// use chatango::client::{uploaded_image_urls, ClientError};
///
/// let image = uploaded_image_urls("bot", "00023")?;
/// assert_eq!(image.thumbnail_url,
///     "https://ust.chatango.com/um/b/o/bot/img/t_00023.jpg");
/// assert_eq!(image.full_size_url,
///     "https://ust.chatango.com/um/b/o/bot/img/l_00023.jpg");
/// # Ok::<(), ClientError>(())
/// ```
pub fn uploaded_image_urls(
    account: &str,
    image_id: &str,
) -> Result<UploadedImageUrls, ClientError> {
    let account = normalized_handle(account)?;
    if !account.bytes().all(|b| b.is_ascii_alphanumeric())
        || image_id.is_empty()
        || !image_id.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ClientError::Protocol);
    }
    let first = char::from(account.as_bytes()[0]);
    let second = char::from(*account.as_bytes().get(1).unwrap_or(&account.as_bytes()[0]));
    let base = format!("{USER_CONTENT}/um/{first}/{second}/{account}/img");
    Ok(UploadedImageUrls {
        thumbnail_url: format!("{base}/t_{image_id}.jpg"),
        full_size_url: format!("{base}/l_{image_id}.jpg"),
    })
}

impl UploadedImageUrls {
    /// Recognizes a canonical Chatango thumbnail or full-size upload URL and
    /// returns its HTTPS pair. Other hosts, credentials, nondefault ports,
    /// query strings, fragments and mismatched initials are rejected.
    ///
    /// Returns `None` for an invalid or unsupported URL. Valid HTTP inputs are
    /// converted to HTTPS locations; this does not verify that either image exists.
    /// The image ID must consist of decimal digits and is retained exactly.
    ///
    /// # Examples
    ///
    /// ```
    /// use chatango::client::UploadedImageUrls;
    ///
    /// let image = UploadedImageUrls::from_url(
    ///     "http://ust.chatango.com/um/b/o/bot/img/t_23.jpg",
    /// ).expect("canonical Chatango upload URL");
    /// assert_eq!(image.full_size_url,
    ///     "https://ust.chatango.com/um/b/o/bot/img/l_23.jpg");
    /// assert!(UploadedImageUrls::from_url("https://example.com/t_23.jpg").is_none());
    /// ```
    pub fn from_url(value: &str) -> Option<Self> {
        let url = Url::parse(value).ok()?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str() != Some("ust.chatango.com")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return None;
        }
        let parts: Vec<_> = url.path().strip_prefix('/')?.split('/').collect();
        let ["um", _, _, account, "img", filename] = parts.as_slice() else {
            return None;
        };
        let stem = filename.strip_suffix(".jpg")?;
        let id = stem
            .strip_prefix("t_")
            .or_else(|| stem.strip_prefix("l_"))?;
        let pair = uploaded_image_urls(account, id).ok()?;
        let path = url.path();
        (pair.thumbnail_url.strip_prefix(USER_CONTENT) == Some(path)
            || pair.full_size_url.strip_prefix(USER_CONTENT) == Some(path))
        .then_some(pair)
    }
}

/// Returns the historical Flash client recording location for an account.
///
/// This URL follows the first-party Flash client's HTTP AV path. It is
/// returned as a link, not fetched by the library. The historical host
/// may lack a valid HTTPS certificate; a link does not prove availability.
pub fn recording_url(account: &str) -> Result<String, ClientError> {
    let account = normalized_handle(account)?;
    Ok(format!(
        "http://m1.chatango.com/av{}/v.flv",
        sharded_handle_path(&account)
    ))
}

pub(super) fn message_background_image_url(account: &str) -> String {
    format!(
        "{USER_CONTENT}/profileimg{}/msgbg.jpg",
        sharded_handle_path(account)
    )
}

pub(in crate::client) fn normalized_handle(value: &str) -> Result<String, ClientError> {
    let normalized = value.trim().to_lowercase();
    if normalized.is_empty()
        || !normalized
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(ClientError::Protocol);
    }
    Ok(normalized)
}

pub(super) fn group_profile_path(room: &str) -> String {
    format!("/groupinfo{}/gprofile.xml", sharded_handle_path(room))
}

pub(super) fn user_profile_path(account: &str) -> String {
    format!("/profileimg{}/mod1.xml", sharded_handle_path(account))
}

pub(super) fn message_style_path(account: &str) -> String {
    format!("/profileimg{}/msgstyles.json", sharded_handle_path(account))
}

pub(super) fn message_background_path(account: &str) -> String {
    format!("/profileimg{}/msgbg.xml", sharded_handle_path(account))
}

fn sharded_handle_path(handle: &str) -> String {
    let first = handle.as_bytes()[0];
    let second = handle.as_bytes().get(1).copied().unwrap_or(first);
    if matches!(first, b'-' | b'_') || matches!(second, b'-' | b'_') {
        format!("/sp/sp{handle}")
    } else {
        format!("/{}/{}/{handle}", char::from(first), char::from(second))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_paths_follow_the_flash_client_sharding() {
        assert_eq!(
            recording_url(" Alec ").unwrap(),
            "http://m1.chatango.com/av/a/l/alec/v.flv"
        );
        assert_eq!(
            recording_url("_atlas").unwrap(),
            "http://m1.chatango.com/av/sp/sp_atlas/v.flv"
        );
        assert!(recording_url("a/b").is_err());
    }

    #[test]
    fn widget_paths_share_the_first_party_handle_sharding() {
        for (handle, shard) in [
            ("🦊", "/x/n/xn--9s9h"),
            ("%F0%9F%A6%8A", "/x/n/xn--9s9h"),
            ("-_-", "/sp/sp-_-"),
            ("room_name", "/r/o/room_name"),
        ] {
            let room = crate::room::room_handle(handle).unwrap();
            assert_eq!(
                group_profile_path(&room),
                format!("/groupinfo{shard}/gprofile.xml")
            );
        }
        assert!(normalized_handle("🦊").is_err());
        assert_eq!(
            group_profile_path("example"),
            "/groupinfo/e/x/example/gprofile.xml"
        );
        assert_eq!(
            user_profile_path("a-room"),
            "/profileimg/sp/spa-room/mod1.xml"
        );
        assert_eq!(message_background_path("x"), "/profileimg/x/x/x/msgbg.xml");
    }

    #[test]
    fn profile_helpers_normalize_once_and_follow_special_sharding_and_image_hosts() {
        for (handle, path) in [
            (" BOT ", "/b/o/bot"),
            ("x", "/x/x/x"),
            ("_atlas", "/sp/sp_atlas"),
            ("__", "/sp/sp__"),
            ("a-room", "/sp/spa-room"),
            ("ab_room", "/a/b/ab_room"),
        ] {
            let resources = profile_resources(handle).unwrap();
            assert_eq!(
                resources.full_image_url,
                format!("https://fp.chatango.com/profileimg{path}/full.jpg")
            );
            assert_eq!(
                resources.thumbnail_url,
                format!("https://ust.chatango.com/profileimg{path}/thumb.jpg")
            );
            assert_eq!(
                resources.message_style_url,
                format!("https://ust.chatango.com/profileimg{path}/msgstyles.json")
            );
        }
        for invalid in ["", " ", "../bot", "bot?x=1", "bot/#x", "bot%2fother", "é"] {
            assert!(profile_resources(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn uploaded_images_keep_ids_and_use_their_own_initials_rule() {
        let pair = uploaded_image_urls(" BOT ", "00023").unwrap();
        assert_eq!(
            pair.thumbnail_url,
            "https://ust.chatango.com/um/b/o/bot/img/t_00023.jpg"
        );
        assert_eq!(
            pair.full_size_url,
            "https://ust.chatango.com/um/b/o/bot/img/l_00023.jpg"
        );
        assert_eq!(
            UploadedImageUrls::from_url(&pair.thumbnail_url),
            Some(pair.clone())
        );
        assert_eq!(
            UploadedImageUrls::from_url(&pair.full_size_url.replace("https:", "http:")),
            Some(pair)
        );
        assert_eq!(
            uploaded_image_urls("x", "1").unwrap().thumbnail_url,
            "https://ust.chatango.com/um/x/x/x/img/t_1.jpg"
        );
        for (account, id) in [
            ("_atlas", "1"),
            ("a-room", "1"),
            ("bot", ""),
            ("bot", "1/other"),
            ("bot", "-1"),
        ] {
            assert!(uploaded_image_urls(account, id).is_err());
        }
    }

    #[test]
    fn upload_pairing_does_not_rewrite_unrelated_or_spoofed_urls() {
        for value in [
            "https://ust.chatango.com.evil.example/um/b/o/bot/img/t_1.jpg",
            "https://ust.chatango.com@evil.example/um/b/o/bot/img/t_1.jpg",
            "https://user@ust.chatango.com/um/b/o/bot/img/t_1.jpg",
            "https://ust.chatango.com:8081/um/b/o/bot/img/t_1.jpg",
            "https://ust.chatango.com/um/x/y/bot/img/t_1.jpg",
            "https://ust.chatango.com/um/b/o/bot/img/t_1.jpg?other=l_2.jpg",
            "https://ust.chatango.com/um/b/o/bot/img/t_1.jpg#l_2.jpg",
            "https://ust.chatango.com/profileimg/b/o/bot/thumb.jpg",
            "https://ust.chatango.com/um/b/o/bot/img/t_%31.jpg",
        ] {
            assert_eq!(UploadedImageUrls::from_url(value), None, "{value}");
        }
    }
}
