//! Premium classifications shared by public HTTP reads and socket events.
#![deny(missing_docs)]

use super::ClientError;

/// The premium category reported by Chatango, independent of an expiry date.
///
/// Use [`Self::is_active`] when a known active/inactive answer is sufficient, or
/// match the variants when payer and gift-recipient categories matter. Unknown
/// values are preserved rather than interpreted as inactive.
///
/// # Examples
///
/// ```
/// use chatango::client::PremiumStatus;
///
/// assert_eq!(PremiumStatus::from_code(210), PremiumStatus::GiftRecipient);
/// assert_eq!(PremiumStatus::GiftRecipient.is_active(), Some(true));
/// assert_eq!(PremiumStatus::ExpiredGiftRecipient.is_active(), Some(false));
/// assert_eq!(PremiumStatus::Unavailable.is_active(), None);
/// assert_eq!(PremiumStatus::from_code(777).code(), 777);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PremiumStatus {
    /// Code `0`: the server supplied no usable premium information.
    Unavailable,
    /// Code `100`: the server classifies the account as never premium.
    NeverPremium,
    /// Code `101`: the account's payer premium has expired.
    ExpiredPayer,
    /// Code `111`: the account's gifted premium has expired.
    ExpiredGiftRecipient,
    /// Code `200`: active premium in the payer category.
    Payer,
    /// Code `210`: active premium in the gift-recipient category.
    GiftRecipient,
    /// An unrecognized numeric code, preserved without assigning an entitlement.
    /// This also retains client-only values such as the widget's pending `-1`.
    Unknown(i32),
}

impl PremiumStatus {
    /// Interprets a numeric Chatango category, retaining unrecognized codes.
    pub fn from_code(code: i32) -> Self {
        match code {
            0 => Self::Unavailable,
            100 => Self::NeverPremium,
            101 => Self::ExpiredPayer,
            111 => Self::ExpiredGiftRecipient,
            200 => Self::Payer,
            210 => Self::GiftRecipient,
            other => Self::Unknown(other),
        }
    }

    /// Returns the original numeric category, including unknown codes.
    pub fn code(self) -> i32 {
        match self {
            Self::Unavailable => 0,
            Self::NeverPremium => 100,
            Self::ExpiredPayer => 101,
            Self::ExpiredGiftRecipient => 111,
            Self::Payer => 200,
            Self::GiftRecipient => 210,
            Self::Unknown(code) => code,
        }
    }

    /// Returns the server's known active/inactive classification.
    ///
    /// Payer and gift recipient return `Some(true)`. Never-premium and expired
    /// categories return `Some(false)`. Unavailable and unknown categories return
    /// `None`, so callers can distinguish uncertainty from a negative result.
    /// This does not compare an expiry against the local clock or refresh a
    /// previously fetched status; call [`crate::client::premium_status`] to refresh.
    pub fn is_active(self) -> Option<bool> {
        match self {
            Self::Payer | Self::GiftRecipient => Some(true),
            Self::NeverPremium | Self::ExpiredPayer | Self::ExpiredGiftRecipient => Some(false),
            Self::Unavailable | Self::Unknown(_) => None,
        }
    }
}

/// Premium information from either public HTTP or the current socket account.
///
/// [`crate::client::premium_status`] returns this value directly. The same type
/// appears in [`crate::client::RoomEvent::Premium`] and
/// [`crate::client::PmEvent::Premium`]. An absent expiry must not be used to
/// override the category or infer a permanent entitlement.
///
/// # Examples
///
/// ```
/// use chatango::client::{PremiumInfo, PremiumStatus};
///
/// let premium = PremiumInfo {
///     status: PremiumStatus::GiftRecipient,
///     expires_at: None,
/// };
/// assert_eq!(premium.status.is_active(), Some(true));
/// assert_eq!(premium.expires_at, None); // Expiry was not supplied.
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PremiumInfo {
    /// Server-reported category; unavailable and unknown remain distinct states.
    pub status: PremiumStatus,
    /// Expiration as whole seconds since the Unix epoch, when supplied.
    ///
    /// Received missing, empty and zero timestamps become `None`. Fractional
    /// seconds are truncated. This is an absolute timestamp, not time remaining;
    /// `None` does not mean lifetime premium.
    pub expires_at: Option<u64>,
}

impl PremiumInfo {
    pub(super) fn parse(fields: &str) -> Result<Self, ClientError> {
        let mut parts = fields.split(':');
        let code = parts.next().ok_or(ClientError::Protocol)?;
        if code.is_empty()
            || !code
                .strip_prefix('-')
                .unwrap_or(code)
                .bytes()
                .all(|b| b.is_ascii_digit())
        {
            return Err(ClientError::Protocol);
        }
        let status = PremiumStatus::from_code(code.parse().map_err(|_| ClientError::Protocol)?);
        let expires_at = parts.next().map(parse_expiration).transpose()?.flatten();
        if parts.next().is_some() {
            return Err(ClientError::Protocol);
        }
        Ok(Self { status, expires_at })
    }
}

pub(super) fn parse_http_premium(body: &str) -> Result<PremiumInfo, ClientError> {
    PremiumInfo::parse(
        body.trim()
            .strip_prefix("p=")
            .ok_or(ClientError::Protocol)?,
    )
}

/// Prefer a direct expiration, then the profile's public timestamp.
pub(super) fn resolve_expiration(
    direct: Result<PremiumInfo, ClientError>,
    profile: Result<Option<u64>, ClientError>,
) -> Result<Option<u64>, ClientError> {
    match (direct, profile) {
        (
            Ok(PremiumInfo {
                expires_at: Some(timestamp),
                ..
            }),
            _,
        ) => Ok(Some(timestamp)),
        (_, Ok(Some(timestamp))) => Ok(Some(timestamp)),
        (Ok(_), Ok(None)) => Ok(None),
        (Err(error), _) | (_, Err(error)) => Err(error),
    }
}

fn parse_expiration(value: &str) -> Result<Option<u64>, ClientError> {
    if value.is_empty() {
        return Ok(None);
    }
    let (seconds, fraction) = value
        .split_once('.')
        .map_or((value, None), |(s, f)| (s, Some(f)));
    if seconds.is_empty()
        || !seconds.bytes().all(|b| b.is_ascii_digit())
        || fraction.is_some_and(|f| f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(ClientError::Protocol);
    }
    let seconds = seconds.parse::<u64>().map_err(|_| ClientError::Protocol)?;
    Ok((seconds > 0).then_some(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_only_gift_reply_uses_the_public_profile_expiration() {
        let direct = parse_http_premium("p=210");
        let profile =
            super::super::chatango_xml::parse_profile_expiration("<mod><d>1801233684</d></mod>");
        assert_eq!(resolve_expiration(direct, profile), Ok(Some(1801233684)));
        assert_eq!(
            resolve_expiration(parse_http_premium("p=200:1800000000"), Ok(Some(1801233684))),
            Ok(Some(1800000000))
        );
        assert_eq!(
            resolve_expiration(parse_http_premium("p=210"), Ok(None)),
            Ok(None)
        );
        assert_eq!(
            resolve_expiration(Err(ClientError::Timeout), Ok(Some(1801233684))),
            Ok(Some(1801233684))
        );
        assert_eq!(
            resolve_expiration(parse_http_premium("p=210"), Err(ClientError::Timeout)),
            Err(ClientError::Timeout)
        );
    }

    #[test]
    fn categories_preserve_unavailable_expired_and_unknown_states() {
        for code in [0, 100, 101, 111, 200, 210, -1, 777] {
            let info = parse_http_premium(&format!("p={code}")).unwrap();
            assert_eq!(info.status.code(), code);
            assert_eq!(info.expires_at, None);
            assert_eq!(
                info.status.is_active(),
                match code {
                    200 | 210 => Some(true),
                    100 | 101 | 111 => Some(false),
                    _ => None,
                }
            );
        }
    }

    #[test]
    fn expiration_is_optional_and_parsed_without_floating_point_rounding() {
        for missing in ["210", "210:", "210:0"] {
            assert_eq!(PremiumInfo::parse(missing).unwrap().expires_at, None);
        }
        assert_eq!(
            PremiumInfo::parse("200:2000000000.75").unwrap().expires_at,
            Some(2_000_000_000)
        );
        assert_eq!(
            PremiumInfo::parse("200:18446744073709551615")
                .unwrap()
                .expires_at,
            Some(u64::MAX)
        );
    }

    #[test]
    fn malformed_replies_are_errors_rather_than_nonpremium_results() {
        for body in [
            "",
            "210",
            "<html>p=210</html>",
            "p=",
            "p=+210",
            "p=210:NaN",
            "p=210:-1",
            "p=210:18446744073709551616",
            "p=210:1e9",
            "p=210:1:extra",
            "p=210&other=1",
        ] {
            assert_eq!(
                parse_http_premium(body),
                Err(ClientError::Protocol),
                "{body}"
            );
        }
    }
}
