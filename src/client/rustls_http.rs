//! Rustls-backed HTTPS for Chatango's PM login and widget metadata endpoints.
//! WebSocket I/O deliberately lives in `tungstenite_websocket`.

use super::chatango_xml::{
    language_pack_path, parse_language_pack, parse_message_background, parse_profile_expiration,
    parse_room_metadata, parse_user_profile,
};
use super::message_style::parse_message_style;
use super::premium::parse_http_premium;
use super::resources::{
    group_profile_path, message_background_path, message_style_path, normalized_handle,
    user_profile_path,
};
use super::{
    ClientError, LanguagePack, MessageBackground, MessageStyle, PremiumInfo, RoomMetadata,
    UserProfile, WidgetLanguage,
};
use reqwest::header::{
    HeaderMap, ACCEPT, CONTENT_TYPE, LAST_MODIFIED, ORIGIN, REFERER, SET_COOKIE, USER_AGENT,
};
use reqwest::Client;
use reqwest::Url;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::Semaphore;

const PM_LOGIN_URL: &str = "https://chatango.com/login";
const CHATANGO_ORIGIN: &str = "https://chatango.com";
const CHATANGO_LOGIN_REFERER: &str = "https://chatango.com/login";
const BROWSER_USER_AGENT: &str =
    "Mozilla/5.0 (X11; Linux x86_64; rv:161.0) Gecko/20100101 Firefox/161.0";
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PUBLIC_RESPONSE_BYTES: usize = 1024 * 1024;
const PUBLIC_HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
static PUBLIC_REQUESTS: Semaphore = Semaphore::const_new(16);

const PM_HTTP_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
const PM_HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) struct RustlsHttp;

struct PublicResponse {
    body: Vec<u8>,
    last_modified: Option<String>,
}

struct XmlResponse {
    body: String,
    last_modified: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PmHttpAttempt {
    Initial,
    Retry,
}

impl RustlsHttp {
    pub(super) async fn pm_token(username: &str, password: &str) -> Result<String, ClientError> {
        pm_token_with(username, |_| pm_login_cookies(username, password)).await
    }

    pub(super) async fn room_metadata(room: &str) -> Result<RoomMetadata, ClientError> {
        let normalized = crate::room::room_handle(room)?;
        let response = Self::public_xml(&group_profile_path(&normalized)).await?;
        let mut metadata = parse_room_metadata(&normalized, &response.body)?;
        metadata.last_modified = response.last_modified;
        Ok(metadata)
    }

    pub(super) async fn user_profile(account: &str) -> Result<UserProfile, ClientError> {
        let normalized = normalized_handle(account)?;
        let response = Self::public_xml(&user_profile_path(&normalized)).await?;
        let mut profile = parse_user_profile(&normalized, &response.body)?;
        profile.last_modified = response.last_modified;
        Ok(profile)
    }

    pub(super) async fn profile_expiration(account: &str) -> Result<Option<u64>, ClientError> {
        let normalized = normalized_handle(account)?;
        let response = Self::public_xml(&user_profile_path(&normalized)).await?;
        parse_profile_expiration(&response.body)
    }

    pub(super) async fn message_background(
        account: &str,
    ) -> Result<MessageBackground, ClientError> {
        let normalized = normalized_handle(account)?;
        let response = Self::public_xml(&message_background_path(&normalized)).await?;
        let mut background = parse_message_background(&normalized, &response.body)?;
        background.last_modified = response.last_modified;
        Ok(background)
    }

    pub(super) async fn language_pack(
        pack: &str,
        language: WidgetLanguage,
    ) -> Result<LanguagePack, ClientError> {
        let path = language_pack_path(pack, language)?;
        let response = Self::xml_from("st.chatango.com", &path).await?;
        let mut language_pack = parse_language_pack(pack, language, &response.body)?;
        language_pack.last_modified = response.last_modified;
        Ok(language_pack)
    }

    pub(super) async fn premium_status(account: &str) -> Result<PremiumInfo, ClientError> {
        let account = normalized_handle(account)?;
        let mut url = public_url("chatango.com", "/isprem")?;
        // Public GET and the widget's multipart POST return the same status format.
        url.query_pairs_mut().append_pair("sid", &account);
        let response = public_get(url, "text/plain,*/*;q=0.8").await?;
        parse_http_premium(&response_text(response.body)?)
    }

    pub(super) async fn message_style(account: &str) -> Result<Option<MessageStyle>, ClientError> {
        let account = normalized_handle(account)?;
        let url = public_url("ust.chatango.com", &message_style_path(&account))?;
        decode_message_style(public_get(url, "application/json,*/*;q=0.8").await)
    }

    async fn public_xml(path: &str) -> Result<XmlResponse, ClientError> {
        Self::xml_from("ust.chatango.com", path).await
    }

    async fn xml_from(host: &str, path: &str) -> Result<XmlResponse, ClientError> {
        let response = public_get(
            public_url(host, path)?,
            "application/xml,text/xml;q=0.9,*/*;q=0.8",
        )
        .await?;
        Ok(XmlResponse {
            body: response_text(response.body)?,
            last_modified: response.last_modified,
        })
    }
}

fn public_url(host: &str, path: &str) -> Result<Url, ClientError> {
    let mut url = Url::parse("https://chatango.com/").map_err(|_| ClientError::Protocol)?;
    url.set_host(Some(host))
        .map_err(|_| ClientError::Protocol)?;
    url.set_path(path);
    Ok(url)
}

fn public_client() -> Result<&'static Client, ClientError> {
    static CLIENT: OnceLock<Result<Client, ClientError>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            Client::builder()
                .timeout(HTTP_TIMEOUT)
                .connect_timeout(PUBLIC_HTTP_CONNECT_TIMEOUT)
                .https_only(true)
                .redirect(reqwest::redirect::Policy::limited(3))
                .use_rustls_tls()
                .build()
                .map_err(public_http_error)
        })
        .as_ref()
        .map_err(Clone::clone)
}

async fn public_get(url: Url, accept: &'static str) -> Result<PublicResponse, ClientError> {
    let client = public_client()?;
    let request = client
        .get(url)
        .header(ACCEPT, accept)
        .header(USER_AGENT, BROWSER_USER_AGENT)
        .build()
        .map_err(public_http_error)?;
    public_response(client, request, &PUBLIC_REQUESTS).await
}

async fn public_response(
    client: &Client,
    request: reqwest::Request,
    permits: &Semaphore,
) -> Result<PublicResponse, ClientError> {
    // The deadline includes waiting for capacity and consuming the whole body.
    // Cancelling the future drops the request and releases its permit.
    tokio::time::timeout(HTTP_TIMEOUT, async {
        let _permit = permits.acquire().await.map_err(|_| ClientError::Closed)?;
        let response = client
            .execute(request)
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(public_http_error)?;
        read_public_response(response).await
    })
    .await
    .map_err(|_| ClientError::Timeout)?
}

async fn read_public_response(
    mut response: reqwest::Response,
) -> Result<PublicResponse, ClientError> {
    if response
        .content_length()
        .is_some_and(|size| size > MAX_PUBLIC_RESPONSE_BYTES as u64)
    {
        return Err(ClientError::ResponseTooLarge {
            limit: MAX_PUBLIC_RESPONSE_BYTES,
        });
    }
    let last_modified = last_modified(response.headers());
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(public_http_error)? {
        if chunk.len() > MAX_PUBLIC_RESPONSE_BYTES - body.len() {
            return Err(ClientError::ResponseTooLarge {
                limit: MAX_PUBLIC_RESPONSE_BYTES,
            });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(PublicResponse {
        body,
        last_modified,
    })
}

fn response_text(body: Vec<u8>) -> Result<String, ClientError> {
    String::from_utf8(body).map_err(|_| ClientError::Protocol)
}

fn message_style_response(body: &[u8]) -> Result<Option<MessageStyle>, ClientError> {
    // Missing content can be served as a JPEG with HTTP 200. An HTML error or
    // malformed JSON remains an error, rather than silently selecting defaults.
    if body.starts_with(&[0xff, 0xd8, 0xff]) {
        return Ok(None);
    }
    parse_message_style(body).map(Some)
}

fn decode_message_style(
    response: Result<PublicResponse, ClientError>,
) -> Result<Option<MessageStyle>, ClientError> {
    match response {
        Ok(response) => message_style_response(&response.body),
        Err(ClientError::Transport { code: 404, .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[path = "public_http_tests.rs"]
mod public_http_tests;

async fn pm_token_with<F: std::future::Future<Output = Result<Vec<String>, ClientError>>>(
    username: &str,
    mut attempt: impl FnMut(PmHttpAttempt) -> F,
) -> Result<String, ClientError> {
    let attempts = [PmHttpAttempt::Initial, PmHttpAttempt::Retry];
    for (index, current) in attempts.into_iter().enumerate() {
        match attempt(current).await {
            Ok(cookies) => {
                return pm_token_from_set_cookies(cookies.iter().map(String::as_str), username)
            }
            Err(error) if index + 1 < attempts.len() && retryable_pm_http_error(&error) => {}
            Err(error) => return Err(error),
        }
    }
    unreachable!("the PM HTTP backend list is non-empty")
}

async fn pm_login_cookies(username: &str, password: &str) -> Result<Vec<String>, ClientError> {
    let client = Client::builder()
        .timeout(PM_HTTP_ATTEMPT_TIMEOUT)
        .connect_timeout(PM_HTTP_CONNECT_TIMEOUT)
        .https_only(true)
        .http1_only()
        .use_rustls_tls()
        .build()
        .map_err(http_error)?;
    let response = client
        .post(PM_LOGIN_URL)
        .header(
            ACCEPT,
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        )
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(ORIGIN, CHATANGO_ORIGIN)
        .header(REFERER, CHATANGO_LOGIN_REFERER)
        .header(USER_AGENT, BROWSER_USER_AGENT)
        .body(pm_login_form(username, password))
        .send()
        .await
        .map_err(http_error)?;
    Ok(response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok().map(str::to_owned))
        .collect())
}

fn retryable_pm_http_error(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Transport {
            stage: "PM HTTP timeout" | "PM HTTP connect/TLS",
            ..
        }
    )
}

fn last_modified(headers: &HeaderMap) -> Option<String> {
    headers
        .get(LAST_MODIFIED)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn public_http_error(error: reqwest::Error) -> ClientError {
    let stage = if error.is_timeout() {
        "public HTTP timeout"
    } else if error.is_connect() {
        "public HTTP connect/TLS"
    } else if error.is_status() {
        "public HTTP response"
    } else if error.is_builder() {
        "public HTTP setup"
    } else {
        "public HTTP request"
    };
    let code = error
        .status()
        .map_or(0, |status| i32::from(status.as_u16()));
    ClientError::Transport {
        stage,
        code,
        message: error.to_string(),
    }
}

fn http_error(error: reqwest::Error) -> ClientError {
    let stage = if error.is_timeout() {
        "PM HTTP timeout"
    } else if error.is_connect() {
        "PM HTTP connect/TLS"
    } else if error.is_status() {
        "PM HTTP response"
    } else if error.is_builder() {
        "PM HTTP setup"
    } else {
        "PM HTTP request"
    };
    let code = error
        .status()
        .map_or(0, |status| i32::from(status.as_u16()));
    ClientError::Transport {
        stage,
        code,
        message: error.to_string(),
    }
}

fn pm_token_from_set_cookies<'a>(
    cookies: impl IntoIterator<Item = &'a str>,
    username: &str,
) -> Result<String, ClientError> {
    let mut token = None;
    let mut account = None;
    for cookie in cookies {
        let Some((name, value)) = cookie
            .split(';')
            .next()
            .and_then(|pair| pair.split_once('='))
        else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("auth.chatango.com") && !value.is_empty() {
            token = Some(value.to_owned());
        } else if name.trim().eq_ignore_ascii_case("id.chatango.com") && !value.is_empty() {
            account = Some(value);
        }
    }
    if account.is_some_and(|account| !account.eq_ignore_ascii_case(username)) {
        return Err(ClientError::LoginDenied);
    }
    token.ok_or(ClientError::LoginDenied)
}

fn pm_login_form(user: &str, password: &str) -> String {
    use std::fmt::Write;
    fn append_field(form: &mut String, value: &str) {
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                form.push(char::from(byte));
            } else {
                write!(form, "%{byte:02X}").expect("writing into String");
            }
        }
    }
    let mut form = String::from("user_id=");
    append_field(&mut form, user);
    form.push_str("&password=");
    append_field(&mut form, &super::chatango_password(password));
    form.push_str("&storecookie=on&checkerrors=yes");
    form
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timeout_error() -> ClientError {
        ClientError::Transport {
            stage: "PM HTTP timeout",
            code: 0,
            message: "test timeout".to_owned(),
        }
    }

    #[test]
    fn pm_login_escapes_form_delimiters_and_uses_the_matching_auth_cookie() {
        assert_eq!(
            pm_login_form("member", "a&b= +"),
            "user_id=member&password=a%26b%3D%20%2B&storecookie=on&checkerrors=yes"
        );
        assert_eq!(
            pm_login_form("member", "12345678901234567890ignored"),
            "user_id=member&password=12345678901234567890&storecookie=on&checkerrors=yes"
        );
        assert_eq!(
            pm_token_from_set_cookies(
                [
                    "auth.chatango.com=test-token; Domain=.chatango.com; Secure; HttpOnly",
                    "id.chatango.com=member; Domain=.chatango.com; Secure",
                    "session_id=test-id; Domain=.chatango.com; Secure",
                ],
                "member",
            ),
            Ok("test-token".into())
        );
        assert_eq!(
            pm_token_from_set_cookies(
                [
                    "auth.chatango.com=test-token; Domain=.chatango.com; Secure; HttpOnly",
                    "id.chatango.com=someone-else; Domain=.chatango.com; Secure",
                ],
                "member",
            ),
            Err(ClientError::LoginDenied)
        );
    }

    #[tokio::test]
    async fn pm_login_retries_a_transport_timeout_with_a_fresh_request() {
        let mut attempted = Vec::new();
        let token = pm_token_with("member", |attempt| {
            attempted.push(attempt);
            std::future::ready(match attempt {
                PmHttpAttempt::Initial => Err(timeout_error()),
                PmHttpAttempt::Retry => Ok(vec![
                    "auth.chatango.com=test-token; Domain=.chatango.com; Secure; HttpOnly".into(),
                    "id.chatango.com=member; Domain=.chatango.com; Secure".into(),
                ]),
            })
        })
        .await;

        assert_eq!(token, Ok("test-token".into()));
        assert_eq!(attempted, [PmHttpAttempt::Initial, PmHttpAttempt::Retry]);
    }

    #[tokio::test]
    async fn pm_login_does_not_retry_a_rejected_login() {
        let mut attempts = 0;
        let token = pm_token_with("member", |_| {
            attempts += 1;
            std::future::ready(Ok(Vec::new()))
        })
        .await;

        assert_eq!(token, Err(ClientError::LoginDenied));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn public_xml_keeps_the_exact_last_modified_http_date() {
        let mut headers = HeaderMap::new();
        headers.insert(
            LAST_MODIFIED,
            "Wed, 18 Nov 2026 23:17:38 GMT".parse().unwrap(),
        );
        assert_eq!(
            last_modified(&headers).as_deref(),
            Some("Wed, 18 Nov 2026 23:17:38 GMT")
        );
        assert_eq!(last_modified(&HeaderMap::new()), None);
    }
}
