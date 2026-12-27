//! Wire commands and state transitions shared by the asynchronous room and PM sessions.

#[path = "chatango_xml.rs"]
mod chatango_xml;
#[path = "message_style.rs"]
mod message_style;
#[path = "moderator.rs"]
mod moderator;
#[path = "premium.rs"]
mod premium;
#[path = "resources.rs"]
mod resources;
#[path = "room_content.rs"]
mod room_content;
#[path = "rustls_http.rs"]
mod rustls_http;
#[path = "tungstenite_websocket.rs"]
mod tungstenite_websocket;

pub use chatango_xml::{
    LanguagePack, MessageBackground, ProfileLocation, UserProfile, WidgetLanguage,
};
pub use message_style::MessageStyle;
pub use moderator::{ModeratorOperation, ModeratorPermission, ModeratorPermissions, RoomModerator};
pub use premium::{PremiumInfo, PremiumStatus};
pub(super) use resources::normalized_handle;
pub use resources::{
    profile_resources, recording_url, uploaded_image_urls, ProfileResources, UploadedImageUrls,
};
pub use room_content::{AnnouncementSettings, RoomAnnouncement};

use crate::room::{room_handle, room_host, room_markup, room_message, SendError};
use crate::{ChatEvent, RoomMessage, RoomMessages};
use async_trait::async_trait;
use moderator::ModeratorState;
use room_content::{parse_content_event, HISTORY_BATCH_SIZE};
use rustls_http::RustlsHttp;
use std::collections::{BTreeMap, VecDeque};
use std::ffi::c_int;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tungstenite_websocket::TungsteniteWebSocket;

#[cfg(test)]
const MAX_INITIAL_ROOM_EVENTS: usize = 150;

/// Failure of argument validation, a Chatango protocol exchange or transport I/O.
///
/// See the [client error guide](crate::client#handling-errors). A failed write or
/// missing acknowledgement must not be treated as proof that nothing reached
/// the server. Prefer the [`std::fmt::Display`] representation for routine logs;
/// transport details in `Debug` can contain identifiers or connection context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// A room name or outgoing message failed local validation.
    Room(SendError),
    /// Secure random initialization failed.
    Tls,
    /// Transport failure, optionally including an HTTP status.
    Transport {
        /// Stage that failed, such as HTTP response or WebSocket setup.
        stage: &'static str,
        /// HTTP status when available, otherwise a transport-specific code or zero.
        code: c_int,
        /// Underlying diagnostic text; avoid exposing this to unrelated users.
        message: String,
    },
    /// Invalid protocol arguments, framing or response representation.
    Protocol,
    /// Chatango rejected authentication or returned mismatched account evidence.
    LoginDenied,
    /// The authenticated account lacks the permission required for an action.
    DeliveryDenied,
    /// Chatango explicitly refused an outgoing room or private message.
    DeliveryRejected(DeliveryRejection),
    /// The server requested a delay before another operation.
    RateLimited(Duration),
    /// An expected message acknowledgement was absent in a protocol exchange.
    MissingDeliveryAcknowledgement,
    /// Chatango closed this session because the account connected elsewhere.
    SessionReplaced,
    /// A moderator mask violates a dependency enforced by Chatango.
    InvalidModeratorPermissions {
        /// Required permission bits missing from the supplied mask.
        missing: ModeratorPermissions,
    },
    /// Credentials or an identity field contain unsupported protocol delimiters.
    InvalidCredentials,
    /// A local I/O operation failed.
    Io,
    /// An operation deadline elapsed, including time waiting for capacity.
    Timeout,
    /// A written room message has no matching server confirmation.
    DeliveryUnknown,
    /// The connection ended, independently of any outgoing message.
    Disconnected,
    /// This session stopped because its consumer could not keep up.
    EventBufferOverflow,
    /// The session has already been closed.
    Closed,
    /// The bounded command queue cannot accept more pending work.
    QueueFull,
    /// Buffer sizes, timing values or reconnect delays are invalid.
    InvalidSessionOptions,
    /// A public HTTP resource exceeded the library's response-byte limit.
    ResponseTooLarge {
        /// Maximum permitted public-response bytes.
        limit: usize,
    },
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport { stage, code, .. } => {
                write!(formatter, "Chatango {stage} failed (code {code})")
            }
            other => write!(formatter, "Chatango operation failed: {other:?}"),
        }
    }
}
impl std::error::Error for ClientError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryRejection {
    FloodWarning,
    FloodBanned,
    AutoModerationWarning,
    AutoModerationBanned,
    MessageTooLong,
    SendingLimitExceeded,
    CommandLimited,
    ProxyBanned,
    VerificationRequired,
    TooFast,
    OfflineMessageLimit,
}

impl From<SendError> for ClientError {
    fn from(error: SendError) -> Self {
        Self::Room(error)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomRole {
    Owner,
    Moderator,
    Member,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomAccessMode {
    Anyone,
    NoAnonymous,
    Broadcast,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomSettings {
    pub access_mode: RoomAccessMode,
    pub broadcast_mode: bool,
    pub closed_if_no_moderators: bool,
    pub is_closed: bool,
    pub slow_mode_enabled: bool,
    pub proxies_and_vpns_banned: bool,
    pub links_allowed: bool,
    pub images_allowed: bool,
    pub videos_allowed: bool,
}

impl RoomSettings {
    fn from_flags(flags: u32) -> Self {
        const NO_ANONYMOUS: u32 = 4;
        const NO_IMAGES: u32 = 32;
        const NO_LINKS: u32 = 64;
        const NO_VIDEOS: u32 = 128;
        const SLOW_MODE: u32 = 2_048;
        const BROADCAST_MODE: u32 = 65_536;
        const CLOSED_IF_NO_MODERATORS: u32 = 131_072;
        const IS_CLOSED: u32 = 262_144;
        const NO_PROXIES: u32 = 4_194_304;

        Self {
            access_mode: if flags & BROADCAST_MODE != 0 {
                RoomAccessMode::Broadcast
            } else if flags & NO_ANONYMOUS != 0 {
                RoomAccessMode::NoAnonymous
            } else {
                RoomAccessMode::Anyone
            },
            broadcast_mode: flags & BROADCAST_MODE != 0,
            closed_if_no_moderators: flags & CLOSED_IF_NO_MODERATORS != 0,
            is_closed: flags & IS_CLOSED != 0,
            slow_mode_enabled: flags & SLOW_MODE != 0,
            proxies_and_vpns_banned: flags & NO_PROXIES != 0,
            links_allowed: flags & NO_LINKS == 0,
            images_allowed: flags & NO_IMAGES == 0,
            videos_allowed: flags & NO_VIDEOS == 0,
        }
    }
}

impl Default for RoomSettings {
    fn default() -> Self {
        Self::from_flags(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceState {
    Online,
    /// Chatango's separate mobile/app-online state.
    App,
    Offline,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Presence {
    pub account: String,
    pub state: PresenceState,
    pub idle_minutes: Option<u32>,
    /// Reported last-active age in whole minutes for an offline account.
    /// `presence` supplies minutes directly; `connect` supplies a Unix-seconds
    /// value, converted relative to the local clock. Zero or unavailable
    /// timestamps are represented as `None`.
    pub last_active_minutes: Option<u32>,
}

/// State names used by Chatango's PM friend-list protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PmContactState {
    Online,
    App,
    Offline,
}

/// One friend-list record returned by `wl` or `wladd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PmContact {
    pub account: String,
    pub state: PmContactState,
    /// Chatango supplies idle minutes only for the `on` state.
    pub idle_minutes: Option<u32>,
    /// Unix seconds supplied for `off` and `app`. Incremental status events
    /// may also supply the online account's absolute last-activity time.
    /// Chatango's literal `None` marker means the timestamp is unavailable.
    pub last_active_at: Option<u64>,
}

impl PmContact {
    /// Applies the official friends-list `QB` state-change/force guard. The
    /// caller supplies `force` when the preceding recent-list update changed.
    /// Raw protocol readers never apply this policy implicitly to wire replies.
    pub fn apply_status(&mut self, update: &Self, force: bool) -> bool {
        if !self.account.eq_ignore_ascii_case(&update.account)
            || (self.state == update.state && !force)
        {
            return false;
        }
        self.state = update.state;
        if update.last_active_at.is_some_and(|timestamp| timestamp > 0) {
            self.last_active_at = update.last_active_at;
        }
        true
    }
}

/// Authoritative result of Chatango's PM `connect` account lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccountLookup {
    Registered(Presence),
    NotFound { account: String },
    Invalid { account: String },
}

impl AccountLookup {
    pub fn account(&self) -> &str {
        match self {
            Self::Registered(presence) => &presence.account,
            Self::NotFound { account } | Self::Invalid { account } => account,
        }
    }
}

/// Recognized preferences in one PM socket `settings` response.
/// Missing or unfamiliar values are `None`. Reading never changes preferences.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
pub struct PmSettings {
    /// Whether Chatango disables idle-time reporting for this account.
    pub disable_idle_time: Option<bool>,
    /// Whether anonymous users may send PMs to this account.
    pub allow_anon: Option<bool>,
    /// Whether this account receives email for offline PMs.
    pub email_offline_msg: Option<bool>,
}

impl PmSettings {
    fn parse(frame: &str) -> Option<Self> {
        let mut fields = frame.split(':').skip(1);
        let mut settings = Self::default();
        while let (Some(key), Some(value)) = (fields.next(), fields.next()) {
            let value = match value {
                "on" => true,
                "off" => false,
                _ => continue,
            };
            match key {
                "disable_idle_time" => settings.disable_idle_time = Some(value),
                "allow_anon" => settings.allow_anon = Some(value),
                "email_offline_msg" => settings.email_offline_msg = Some(value),
                _ => {}
            }
        }
        (settings != Self::default()).then_some(settings)
    }
}

/// Ordered PM content, query replies and server notices.
/// Replies can also satisfy a waiting [`crate::client::PmHandle`] query.
/// No variant is a positive outgoing-PM delivery acknowledgement.
#[derive(Clone, PartialEq, Eq)]
pub enum PmEvent {
    /// A replacement PM connection authenticated successfully.
    Reconnected,
    /// A server notice, without a positive delivery acknowledgement.
    SendWarning(DeliveryRejection),
    /// A live or offline incoming PM, distinguished inside [`ChatEvent`].
    Message(ChatEvent),
    /// A presence reply with separately documented activity units.
    Presence(Presence),
    /// A PM account-addressability lookup reply.
    AccountLookup(AccountLookup),
    /// Premium category and optional expiry for the connected account.
    Premium(PremiumInfo),
    /// Known account preferences from the socket settings reply.
    Settings(PmSettings),
    /// Current friend-list snapshot.
    ContactList(Vec<PmContact>),
    /// Server reply to adding an account to the friend list.
    ContactAdded(PmContact),
    /// Incremental friend-list state/activity information.
    ContactStatus(PmContact),
    /// `idleupdate` uses 0 for idle and 1 for active, without historical time.
    IdleUpdate { account: String, active: bool },
    /// Server reply to removing an account from the friend list.
    ContactRemoved { account: String },
    /// A recent conversation's tracking update, independent of contact membership.
    Tracked(AccountLookup),
    /// The authenticated account's current PM block list.
    BlockList(Vec<String>),
    /// Acknowledgement that the authenticated account unblocked this user.
    Unblocked { account: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModerationTarget {
    pub account: String,
    ip: String,
    moderation_id: String,
}

impl ModerationTarget {
    pub fn from_message(message: &RoomMessage) -> Option<Self> {
        Some(Self {
            account: message.sender.clone(),
            ip: message.evidence.ip.clone()?,
            moderation_id: message.evidence.moderation_id.clone()?,
        })
    }

    fn command_account(&self) -> &str {
        if self.account.starts_with(['!', '#']) {
            ""
        } else {
            &self.account
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BanRecord {
    pub account: String,
    ip: String,
    moderation_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParticipantChangeKind {
    Join,
    Leave,
    Reconnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomParticipant {
    pub account: Option<String>,
    pub temporary_name: Option<String>,
    /// Account PUID retained only in live memory for protocol correlation.
    pub puid: Option<String>,
    pub session_id: String,
    /// Server timestamp from `gparticipants`/`participant`, in Unix milliseconds.
    /// This is the participant connection's join time. Leave and reconnect frames
    /// can retain that original value; it is not the time of each state change.
    pub server_timestamp_millis: Option<u64>,
}

impl RoomParticipant {
    /// Derives the anonymous display name from the participant's connection
    /// timestamp and PUID, using the widget's session timestamp seed algorithm.
    /// A participant without sufficient numeric session evidence has no derived name.
    pub fn anonymous_display_name(&self) -> Option<String> {
        if self.account.is_some() || self.temporary_name.is_some() {
            return None;
        }
        let puid = self.puid.as_deref()?;
        if puid.len() != 8 || !puid.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let seconds = self.server_timestamp_millis? / 1000;
        let seed = format!("{:04}", seconds % 10_000);
        Some(format!("!anon{}", crate::anonymous_id(&seed, puid)))
    }

    pub fn identity(&self) -> Option<String> {
        self.account.clone().or_else(|| {
            self.temporary_name
                .as_deref()
                .map(|name| format!("#{}", name.to_lowercase()))
        })
    }
}

/// A moderator log record. The action code and extra data are retained as
/// supplied by Chatango so unfamiliar historical actions remain readable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeratorActionRecord {
    /// Server action ID, usable as a pagination offset.
    pub id: u64,
    /// Server action code, such as amod, rmod, or emod.
    pub action: String,
    /// Account that performed the action.
    pub moderator: String,
    /// Moderator IP address when the server exposes it. Treat as private data.
    pub ip: Option<std::net::IpAddr>,
    /// Affected account, if the action has a specific target.
    pub target: Option<String>,
    /// Action time in Unix seconds.
    pub timestamp: u64,
    /// Original action-specific payload, including JSON or encoded text.
    pub extra: String,
}

/// Ordered room content, state updates and server notices.
///
/// [`Self::MessageConfirmed`] updates an already delivered message's ID; do not
/// process its body as another live message. History and announcements remain
/// distinct from live participant messages. Keep the event reader active.
#[derive(Clone, PartialEq, Eq)]
pub enum RoomEvent {
    /// The room authenticated again after a transient connection failure.
    Reconnected,
    /// Chatango sent `show_fw`, warning this account about flooding.
    FloodWarning,
    /// An explicit server sending notice, retained independently of a pending request.
    SendWarning(DeliveryRejection),
    /// Chatango sent `show_tb:<seconds>`, starting a timed sending restriction.
    FloodRestricted { remaining: Duration },
    /// Chatango sent `tb:<seconds>`, reporting the remaining restriction.
    FloodRestrictionRemaining { remaining: Duration },
    /// A live message, possibly still identified by a provisional ID.
    Message(RoomMessage),
    /// A permanent-ID update for an already delivered live message.
    MessageConfirmed(crate::RoomMessageConfirmation),
    /// An older message from initial or explicitly requested history.
    History(RoomMessage),
    /// Completion of a requested history batch.
    HistoryBatchComplete { request_id: u32 },
    /// The server has no more history; no request ID is supplied.
    HistoryExhausted,
    /// A throttled history query with an absolute server retry time.
    HistoryRequestLimited {
        request_id: u32,
        /// Absolute server time in milliseconds, not a relative delay.
        retry_at_millis: u64,
    },
    /// Room-owned announcement content, not a participant message.
    Announcement(RoomAnnouncement),
    /// Stored announcement settings, or `None` when unconfigured.
    AnnouncementSettings(Option<AnnouncementSettings>),
    /// A participant-list snapshot.
    Participants(Vec<RoomParticipant>),
    /// An incremental participant join, leave or reconnect.
    ParticipantChanged {
        kind: ParticipantChangeKind,
        participant: RoomParticipant,
    },
    /// Server-reported room user count.
    UserCount(usize),
    /// Moderator-list, designation and permission-mask state.
    Moderators {
        moderators: Vec<String>,
        designated: Vec<String>,
        details: Vec<RoomModerator>,
    },
    /// A rejected add/update/remove moderator operation.
    ModeratorChangeRejected {
        operation: ModeratorOperation,
        code: Option<u32>,
        /// Target account when the server includes it after the error code.
        account: Option<String>,
    },
    /// Last observed room access and content settings.
    Settings(RoomSettings),
    /// The ban-list snapshot supplied by the server.
    BanList(Vec<BanRecord>),
    /// One page of moderator action history.
    ModeratorActions(Vec<ModeratorActionRecord>),
    /// Configured banned-word list.
    BannedWords(Vec<String>),
    /// A ban reported by the server.
    Banned(BanRecord),
    /// An unban reported by the server.
    Unbanned(BanRecord),
    /// A deleted permanent message ID.
    MessageDeleted(String),
    /// Multiple deleted permanent message IDs.
    MessagesDeleted(Vec<String>),
    /// The server reported a room-wide message clear.
    AllMessagesCleared,
    /// Server pacing information used by the outgoing room driver.
    RateLimit {
        interval: Duration,
        remaining: Duration,
    },
    /// Premium category and optional expiry for the authenticated account.
    Premium(PremiumInfo),
}

impl BanRecord {
    pub fn new(account: &str, ip: &str, moderation_id: &str) -> Result<Self, ClientError> {
        if [account, ip, moderation_id]
            .into_iter()
            .any(invalid_command_field)
        {
            return Err(ClientError::Protocol);
        }
        Ok(Self {
            account: account.to_owned(),
            ip: ip.to_owned(),
            moderation_id: moderation_id.to_owned(),
        })
    }
}

fn role_for(
    owner: &str,
    moderators: &BTreeMap<String, ModeratorPermissions>,
    account: &str,
) -> RoomRole {
    if owner.eq_ignore_ascii_case(account) {
        RoomRole::Owner
    } else if moderators.contains_key(&account.to_lowercase()) {
        RoomRole::Moderator
    } else {
        RoomRole::Member
    }
}

/// A live room socket on which Chatango has accepted the named account.
pub struct RoomSession {
    session_id: String,
    pub(super) socket: Box<dyn RoomConnection>,
    pub(super) username: String,
    pub(super) room: String,
    owner: String,
    moderators: BTreeMap<String, ModeratorPermissions>,
    flags: u32,
    role: RoomRole,
    user_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomObservation {
    pub room: String,
    pub title: String,
    pub description: String,
    /// Exact HTTP-date supplied by `gprofile.xml`'s `Last-Modified` header.
    pub last_modified: Option<String>,
    pub owner: String,
    pub moderators: Vec<String>,
    pub role: RoomRole,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomMetadata {
    pub title: String,
    pub description: String,
    /// Exact HTTP-date supplied by the resource's `Last-Modified` header.
    pub last_modified: Option<String>,
}

/// Reads an account's public mini-profile from `mod1.xml`.
///
/// The account is trimmed and lowercased. Fields absent from the XML remain
/// empty or optional as documented on [`UserProfile`]. This does not read the
/// legacy full-profile editor or prove that an account is addressable over PM.
/// It needs no credentials or room/PM session and uses the shared
/// [public HTTP limits](crate::client#independent-public-http-reads).
///
/// # Errors
///
/// Invalid handles or a response without the expected `mod` envelope return
/// [`ClientError::Protocol`], including an HTTP 200 placeholder image.
/// Network/TLS/HTTP failures return [`ClientError::Transport`]; deadlines can
/// return [`ClientError::Timeout`], and oversized bodies return
/// [`ClientError::ResponseTooLarge`].
pub async fn user_profile(account: &str) -> Result<UserProfile, ClientError> {
    RustlsHttp::user_profile(account).await
}

/// Reads the public premium category for a caller-supplied account.
///
/// This queries `/isprem` without credentials or a room/PM connection. The account
/// is trimmed and lowercased. [`PremiumInfo`] retains the numeric classification
/// through [`PremiumStatus::code`] and an optional Unix-second expiry. An
/// unavailable category is a successful response with unknown status, not an
/// account-existence result. No cache or automatic message styling is applied.
/// The [public HTTP limits](crate::client#independent-public-http-reads) apply.
///
/// # Errors
///
/// Invalid handles and malformed payloads return [`ClientError::Protocol`].
/// Connection/TLS/HTTP failures return [`ClientError::Transport`]; deadline and
/// body-limit failures return [`ClientError::Timeout`] or
/// [`ClientError::ResponseTooLarge`]. Failures never become inactive status.
///
/// # Examples
///
/// ```no_run
/// use chatango::client::{premium_status, ClientError};
///
/// async fn check(account: &str) -> Result<(), ClientError> {
///     let premium = premium_status(account).await?;
///     match premium.status.is_active() {
///         Some(true) => { /* Server reports active premium. */ }
///         Some(false) => { /* Server reports a known inactive category. */ }
///         None => { /* Information is unavailable or the code is unknown. */ }
///     }
///     let _optional_expiry = premium.expires_at;
///     Ok(())
/// }
/// ```
pub async fn premium_status(account: &str) -> Result<PremiumInfo, ClientError> {
    RustlsHttp::premium_status(account).await
}

/// Reads an account's reported premium expiration as Unix seconds.
///
/// Public `/isprem` responses often supply only a category (for example
/// `p=210`), while the account's `mod1.xml` profile supplies the expiration
/// in its `<d>` element. Both are fetched concurrently, with a direct
/// expiration taking precedence when available. No credentials are needed.
///
/// Returns `Ok(None)` when both sources succeed without a positive timestamp.
/// A request failure is returned if neither source supplies a usable date.
/// The date does not change the classification from [`premium_status`].
pub async fn premium_expiration(account: &str) -> Result<Option<u64>, ClientError> {
    let (direct, profile) = tokio::join!(
        RustlsHttp::premium_status(account),
        RustlsHttp::profile_expiration(account),
    );
    premium::resolve_expiration(direct, profile)
}

/// Reads saved presentation preferences from an account's `msgstyles.json`.
///
/// The account is trimmed and lowercased. Supplied JSON fields override
/// [`MessageStyle::default`] and additional fields are retained. The three
/// outcomes are deliberately distinct:
///
/// - `Ok(Some(style))`: a valid settings object, with defaults for omitted keys.
/// - `Ok(None)`: HTTP 404 or the content service's JPEG placeholder, even if that
///   image arrived with HTTP 200 at the `.json` URL.
/// - `Err(error)`: malformed data, wrong known-field types or a request failure.
///
/// This public read needs no credentials and never changes outgoing formatting.
/// The [public HTTP limits](crate::client#independent-public-http-reads) apply.
///
/// # Errors
///
/// Invalid handles, invalid JSON, a non-object JSON value and wrong known-field
/// types return [`ClientError::Protocol`]. HTTP errors other than 404 and network
/// failures return [`ClientError::Transport`]. Deadlines can return
/// [`ClientError::Timeout`]; the body cap returns [`ClientError::ResponseTooLarge`].
///
/// # Examples
///
/// ```no_run
/// use chatango::client::{message_style, ClientError};
///
/// async fn preferences(account: &str) -> Result<(), ClientError> {
///     // Explicitly choose Chatango defaults only for the unavailable-file case.
///     let style = message_style(account).await?.unwrap_or_default();
///     let _font_identifier = style.font_family;
///     let _saved_bold_preference = style.bold;
///     Ok(())
/// }
/// ```
pub async fn message_style(account: &str) -> Result<Option<MessageStyle>, ClientError> {
    RustlsHttp::message_style(account).await
}

/// Reads the public `msgbg.xml` message-background settings for an account.
///
/// The account is trimmed and lowercased. [`MessageBackground::uses_image`]
/// determines whether its returned image URL is enabled.
/// [`MessageBackground::recording_revision`] preserves `hasrec` without guessing
/// timestamp units or converting it to a boolean. This read neither enables a
/// background nor establishes premium entitlement. It needs no credentials and
/// uses the [public HTTP limits](crate::client#independent-public-http-reads).
///
/// # Errors
///
/// Invalid handles, invalid attributes or a missing `bgi` envelope return
/// [`ClientError::Protocol`]. Network/TLS/HTTP failures return
/// [`ClientError::Transport`]; deadline and size failures can return
/// [`ClientError::Timeout`] and [`ClientError::ResponseTooLarge`].
pub async fn message_background(account: &str) -> Result<MessageBackground, ClientError> {
    RustlsHttp::message_background(account).await
}

/// Reads a localized string bundle from the widget's `lang-xml` directory.
///
/// `pack` is a nonempty ASCII alphanumeric/underscore pack name; `language`
/// selects one of the supported widget language codes. This is a public read
/// subject to the [shared HTTP limits](crate::client#independent-public-http-reads).
///
/// # Errors
///
/// Returns [`ClientError::Protocol`] for an invalid pack name, malformed XML or
/// a mismatched pack envelope. Request failures, deadlines and the byte limit
/// use [`ClientError::Transport`], [`ClientError::Timeout`] and
/// [`ClientError::ResponseTooLarge`] respectively.
pub async fn language_pack(
    pack: &str,
    language: WidgetLanguage,
) -> Result<LanguagePack, ClientError> {
    RustlsHttp::language_pack(pack, language).await
}

impl RoomSession {
    pub(super) fn remember_session(&self, session: Option<&super::session::LoginSession>) {
        if let Some(session) = session {
            session.remember(&self.username, &self.session_id);
        }
    }

    /// Authenticates briefly to read the room access state, then closes the
    /// socket without joining its history stream.
    pub async fn inspect(
        room: &str,
        username: &str,
        password: &str,
    ) -> Result<RoomObservation, ClientError> {
        let mut observation = inspect_over(
            TungsteniteWebSocket::connect(&room_host(room)?).await?,
            room,
            username,
            password,
        )
        .await?;
        let metadata = Self::metadata(room).await?;
        observation.title = metadata.title;
        observation.description = metadata.description;
        observation.last_modified = metadata.last_modified;
        Ok(observation)
    }

    /// Reads the public title and description shown on the room page.
    pub async fn metadata(room: &str) -> Result<RoomMetadata, ClientError> {
        RustlsHttp::room_metadata(room).await
    }

    pub async fn login(room: &str, username: &str, password: &str) -> Result<Self, ClientError> {
        if invalid_credential_field(username) || invalid_credential_field(password) {
            return Err(ClientError::InvalidCredentials);
        }
        Self::login_over(
            TungsteniteWebSocket::connect(&room_host(room)?).await?,
            room,
            username,
            password,
        )
        .await
    }

    /// Authenticate on a caller-supplied, trusted transport. It receives the credentials.
    pub async fn login_over(
        mut socket: impl RoomConnection + 'static,
        room: &str,
        username: &str,
        password: &str,
    ) -> Result<Self, ClientError> {
        if invalid_credential_field(username) || invalid_credential_field(password) {
            return Err(ClientError::InvalidCredentials);
        }
        let room = room_handle(room)?;
        let login = authenticate(&mut socket, &room, username, password).await?;
        Ok(Self {
            socket: Box::new(socket),
            username: username.to_owned(),
            room,
            session_id: login.session_id,
            owner: login.owner,
            moderators: login.moderators,
            flags: login.flags,
            role: login.role,
            user_count: 0,
        })
    }

    pub async fn close(mut self) {
        self.socket.close().await;
    }

    #[cfg(test)]
    pub async fn join(self) -> Result<JoinedRoom, ClientError> {
        self.join_with_event_capacity(MAX_INITIAL_ROOM_EVENTS).await
    }

    pub(super) async fn join_with_event_capacity(
        mut self,
        event_capacity: usize,
    ) -> Result<JoinedRoom, ClientError> {
        let mut messages = RoomMessages::default();
        let mut pending_events = VecDeque::new();
        loop {
            let frame = self.socket.read_text().await?;
            match command_name(&frame) {
                "inited" => {
                    return Ok(JoinedRoom {
                        session: self,
                        messages,
                        pending_events,
                    })
                }
                "denied" | "DENIED" | "DENIED_RELAY" | "badlogin" | "badalias" => {
                    return Err(ClientError::LoginDenied)
                }
                "i" | "b" | "u" => {
                    let event = messages
                        .accept_websocket(&self.room, &frame)
                        .map_err(|_| ClientError::Protocol)?;
                    let event = match event {
                        Some(ChatEvent::RoomHistory(message)) => Some(RoomEvent::History(message)),
                        Some(ChatEvent::LiveRoom(message)) => Some(RoomEvent::Message(message)),
                        Some(ChatEvent::RoomMessageConfirmed(confirmation)) => {
                            Some(RoomEvent::MessageConfirmed(confirmation))
                        }
                        Some(ChatEvent::LivePm(_) | ChatEvent::OfflinePm(_)) | None => None,
                    };
                    if let Some(event) = event {
                        if pending_events.len() == event_capacity {
                            return Err(ClientError::EventBufferOverflow);
                        }
                        pending_events.push_back(event);
                    }
                }
                _ => {
                    self.update_room_state(&frame);
                    let trimmed = frame.trim_end_matches(['\r', '\n', '\0']);
                    let (command, fields) = trimmed.split_once(':').unwrap_or((trimmed, ""));
                    if let Some(event) = parse_content_event(command, fields)? {
                        if pending_events.len() == event_capacity {
                            return Err(ClientError::EventBufferOverflow);
                        }
                        pending_events.push_back(event);
                    }
                }
            }
        }
    }

    fn update_room_state(&mut self, frame: &str) {
        let frame = frame.trim_end_matches(['\r', '\n', '\0']);
        if let Some(Ok(count)) = frame
            .strip_prefix("n:")
            .map(|n| usize::from_str_radix(n, 16))
        {
            self.user_count = count;
        } else if let Some(mods) = frame.strip_prefix("mods:") {
            self.moderators = ModeratorState::parse(mods).records;
            self.role = role_for(&self.owner, &self.moderators, &self.username);
        } else if let Some(flags) = frame.strip_prefix("groupflagsupdate:") {
            if let Ok(flags) = flags.parse() {
                self.flags = flags;
            }
        }
    }
}

pub struct JoinedRoom {
    pub(super) session: RoomSession,
    messages: RoomMessages,
    pub(super) pending_events: VecDeque<RoomEvent>,
}

/// The private-message socket has its own login and events.
pub struct PmInbox {
    pub(super) sent_session_id: bool,
    login_session: Option<super::session::LoginSession>,
    pub(super) socket: Box<dyn RoomConnection>,
    frame_events: VecDeque<PmEvent>,
    contacts_requested: bool,
    settings_requested: bool,
    pub(super) failure_family: Option<&'static str>,
}

impl PmInbox {
    pub(super) async fn login(
        username: &str,
        password: &str,
        session: Option<super::session::LoginSession>,
    ) -> Result<Self, ClientError> {
        if invalid_credential_field(username) || invalid_credential_field(password) {
            return Err(ClientError::InvalidCredentials);
        }
        let token = RustlsHttp::pm_token(username, password).await?;
        Self::open_with_session(
            TungsteniteWebSocket::connect_legacy_pm("c1.chatango.com").await?,
            &token,
            session,
        )
        .await
    }

    pub(super) async fn open_with_session(
        socket: impl RoomConnection + 'static,
        token: &str,
        session: Option<super::session::LoginSession>,
    ) -> Result<Self, ClientError> {
        let id = session.as_ref().map(|s| s.current()).unwrap_or_default();
        Self::authenticate_over(socket, token, &id, session).await
    }

    #[cfg(test)]
    pub(super) async fn open_over(
        socket: impl RoomConnection + 'static,
        token: &str,
        session_id: &str,
    ) -> Result<Self, ClientError> {
        Self::authenticate_over(socket, token, session_id, None).await
    }

    async fn authenticate_over(
        mut socket: impl RoomConnection + 'static,
        token: &str,
        session_id: &str,
        login_session: Option<super::session::LoginSession>,
    ) -> Result<Self, ClientError> {
        if invalid_credential_field(token)
            || (!session_id.is_empty() && invalid_credential_field(session_id))
        {
            return Err(ClientError::InvalidCredentials);
        }
        let login = if session_id.is_empty() {
            format!("tlogin:{token}:2\0")
        } else {
            format!("tlogin:{token}:2:{session_id}\0")
        };
        socket.send_text(&login).await?;
        expect_command(&mut socket, "OK", login_session.as_ref()).await?;
        Ok(Self {
            socket: Box::new(socket),
            sent_session_id: !session_id.is_empty(),
            login_session,
            frame_events: VecDeque::new(),
            contacts_requested: false,
            settings_requested: false,
            failure_family: None,
        })
    }

    #[cfg(test)]
    pub async fn read_message(&mut self) -> Result<crate::PmMessage, ClientError> {
        loop {
            if let PmEvent::Message(ChatEvent::LivePm(pm)) = self.read_event().await? {
                return Ok(pm);
            }
        }
    }

    pub async fn request_presence(&mut self, account: &str) -> Result<(), ClientError> {
        if invalid_credential_field(account) {
            return Err(ClientError::InvalidCredentials);
        }
        self.socket
            .send_text(&format!("getpresence:{}\r\n", account.to_lowercase()))
            .await
    }

    pub(super) async fn request_account_lookup(
        &mut self,
        account: &str,
    ) -> Result<(), ClientError> {
        if invalid_credential_field(account) {
            return Err(ClientError::InvalidCredentials);
        }
        self.socket
            .send_text(&format!("connect:{}\r\n", account.to_lowercase()))
            .await
    }

    pub(super) async fn request_settings(&mut self) -> Result<(), ClientError> {
        if !self.settings_requested {
            self.socket.send_text("settings\r\n").await?;
            self.settings_requested = true;
        }
        Ok(())
    }

    pub(super) async fn request_contacts(&mut self) -> Result<(), ClientError> {
        // Startup and list_contacts share one subscription. A repeated wl can go unanswered.
        if !self.contacts_requested {
            self.socket.send_text("wl\r\n").await?;
            self.contacts_requested = true;
        }
        Ok(())
    }

    pub(super) async fn request_add_contact(&mut self, account: &str) -> Result<(), ClientError> {
        if invalid_credential_field(account) {
            return Err(ClientError::InvalidCredentials);
        }
        let account = account.to_lowercase();
        self.socket
            .send_text(&format!("wladd:{account}\r\n"))
            .await?;
        self.track_chat(&account).await
    }

    pub(super) async fn request_remove_contact(
        &mut self,
        account: &str,
    ) -> Result<(), ClientError> {
        if invalid_credential_field(account) {
            return Err(ClientError::InvalidCredentials);
        }
        self.socket
            .send_text(&format!("wldelete:{}\r\n", account.to_lowercase()))
            .await
    }

    pub(super) async fn set_idle(&mut self, idle: bool) -> Result<(), ClientError> {
        self.socket
            .send_text(if idle { "idle:0\r\n" } else { "idle:1\r\n" })
            .await
    }

    pub(super) async fn disconnect_chat(&mut self, account: &str) -> Result<(), ClientError> {
        let account = resources::normalized_handle(account)?;
        self.socket
            .send_text(&format!("disconnect:{account}\r\n"))
            .await
    }

    pub(super) async fn track_chat(&mut self, account: &str) -> Result<(), ClientError> {
        if invalid_credential_field(account) {
            return Err(ClientError::InvalidCredentials);
        }
        self.socket.send_text(&format!("track:{account}\r\n")).await
    }

    pub(super) async fn request_block_list(&mut self) -> Result<(), ClientError> {
        self.socket.send_text("getblock\r\n").await
    }

    pub(super) async fn block_account(&mut self, account: &str) -> Result<(), ClientError> {
        let account = resources::normalized_handle(account)?;
        self.socket
            .send_text(&format!("block:{account}:{account}:S\r\n"))
            .await
    }

    pub(super) async fn unblock_account(&mut self, account: &str) -> Result<(), ClientError> {
        let account = resources::normalized_handle(account)?;
        self.socket
            .send_text(&format!("unblock:{account}\r\n"))
            .await
    }

    pub async fn request_premium(&mut self) -> Result<(), ClientError> {
        self.socket.send_text("getpremium\r\n").await
    }

    pub async fn set_background_mode(&mut self, enabled: bool) -> Result<(), ClientError> {
        self.socket
            .send_text(if enabled {
                "msgbg:1\r\n"
            } else {
                "msgbg:0\r\n"
            })
            .await
    }

    pub async fn set_recording_mode(&mut self, enabled: bool) -> Result<(), ClientError> {
        self.socket
            .send_text(if enabled {
                "msgmedia:1\r\n"
            } else {
                "msgmedia:0\r\n"
            })
            .await
    }

    #[cfg(test)]
    pub async fn read_event(&mut self) -> Result<PmEvent, ClientError> {
        loop {
            if let Some(event) = self.read_event_frame(None).await? {
                return Ok(event);
            }
        }
    }

    pub(super) async fn read_event_frame(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<PmEvent>, ClientError> {
        if let Some(event) = self.frame_events.pop_front() {
            return Ok(Some(event));
        }
        let frame = match timeout {
            Some(timeout) => self.socket.read_text_timeout(timeout).await?,
            None => self.socket.read_text().await?,
        };
        let frame = frame.trim_end_matches(['\r', '\n', '\0']);
        let result = self.parse_event_frame(frame);
        if matches!(result, Err(ClientError::Protocol)) {
            // Never retain a peer-provided command name, handle or payload.
            self.failure_family = Some(match command_name(frame) {
                "msg" | "msgoff" => "message",
                "connect" => "account_lookup",
                "presence" | "track" => "presence",
                "settings" => "settings",
                "premium" => "premium",
                "block_list" | "blocklist" | "unblocked" => "block_list",
                _ => "contacts",
            });
        }
        result
    }

    fn parse_event_frame(&mut self, frame: &str) -> Result<Option<PmEvent>, ClientError> {
        match command_name(frame) {
            "settings" => return Ok(PmSettings::parse(frame).map(PmEvent::Settings)),
            "seller_name" => {
                remember_pm_session(self.login_session.as_ref(), frame);
                return Ok(None);
            }
            "denied" | "DENIED" | "DENIED_RELAY" | "badlogin" | "badalias" => {
                return Err(ClientError::LoginDenied)
            }
            "show_fw" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::FloodWarning,
                ))
            }
            "toofast" => return Err(ClientError::DeliveryRejected(DeliveryRejection::TooFast)),
            "show_offline_limit" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::OfflineMessageLimit,
                ))
            }
            "kickingoff" => return Err(ClientError::SessionReplaced),
            "block_list" | "blocklist" => {
                let (_, data) = frame.split_once(':').unwrap_or((frame, ""));
                let accounts = data
                    .split(':')
                    .filter(|value| !value.is_empty())
                    .map(resources::normalized_handle)
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(Some(PmEvent::BlockList(accounts)));
            }
            "unblocked" => {
                let (_, account) = frame.split_once(':').ok_or(ClientError::Protocol)?;
                return Ok(Some(PmEvent::Unblocked {
                    account: resources::normalized_handle(account)?,
                }));
            }
            "premium" => return parse_premium(frame).map(|info| Some(PmEvent::Premium(info))),
            _ => {}
        }
        if let Some(event) = crate::parse_pm(frame).map_err(|_| ClientError::Protocol)? {
            return Ok(Some(PmEvent::Message(event)));
        }
        if let Some(lookup) = parse_account_lookup(frame)? {
            return Ok(Some(if command_name(frame) == "track" {
                PmEvent::Tracked(lookup)
            } else {
                PmEvent::AccountLookup(lookup)
            }));
        }
        if command_name(frame) == "presence" {
            self.frame_events.extend(
                parse_presence_batch(frame)?
                    .into_iter()
                    .map(PmEvent::Presence),
            );
            return Ok(self.frame_events.pop_front());
        }
        parse_contact_event(frame)
    }

    pub async fn send_message(&mut self, account: &str, message: &str) -> Result<(), ClientError> {
        self.socket
            .send_text(&crate::pm::pm_message(account, message)?)
            .await
    }

    pub async fn send_markup(&mut self, account: &str, markup: &str) -> Result<(), ClientError> {
        self.socket
            .send_text(&crate::pm::pm_markup(account, markup)?)
            .await
    }

    /// Keep the authenticated PM socket alive using the first-party protocol's
    /// empty CRLF text command (not a WebSocket Ping control frame).
    pub async fn send_keepalive(&mut self) -> Result<(), ClientError> {
        self.socket.send_text("\r\n").await
    }

    pub async fn close(mut self) {
        self.socket.close().await;
    }
}

fn parse_presence_batch(frame: &str) -> Result<Vec<Presence>, ClientError> {
    let fields: Vec<_> = frame.split(':').collect();
    let ["presence", records @ ..] = fields.as_slice() else {
        return Ok(Vec::new());
    };
    if records.is_empty() || records.len() % 3 != 0 {
        return Err(ClientError::Protocol);
    }
    records
        .as_chunks::<3>()
        .0
        .iter()
        .map(|record| parse_presence_record(record))
        .collect()
}

#[cfg(test)]
fn parse_presence(frame: &str) -> Result<Option<Presence>, ClientError> {
    Ok(parse_presence_batch(frame)?.into_iter().next())
}

fn parse_presence_record(fields: &[&str]) -> Result<Presence, ClientError> {
    let [account, idle, state] = fields else {
        return Err(ClientError::Protocol);
    };
    let account = crate::canonical_name(account).ok_or(ClientError::Protocol)?;
    let idle_minutes = idle.parse::<u32>().map_err(|_| ClientError::Protocol)?;
    let (state, idle_minutes, last_active_minutes) = match *state {
        "online" => (PresenceState::Online, Some(idle_minutes), None),
        "app" => (PresenceState::App, None, None),
        "offline" => (
            PresenceState::Offline,
            None,
            (idle_minutes > 0).then_some(idle_minutes),
        ),
        _ => return Err(ClientError::Protocol),
    };
    Ok(Presence {
        account,
        state,
        idle_minutes,
        last_active_minutes,
    })
}

fn parse_contact_event(frame: &str) -> Result<Option<PmEvent>, ClientError> {
    let fields: Vec<_> = frame.split(':').collect();
    match fields.as_slice() {
        ["wl"] | ["wl", ""] => Ok(Some(PmEvent::ContactList(Vec::new()))),
        ["wl", contacts @ ..] if contacts.len() % 4 == 0 => {
            let (contacts, remainder) = contacts.as_chunks::<4>();
            debug_assert!(remainder.is_empty());
            contacts
                .iter()
                .map(|contact| parse_contact_list_entry(contact))
                .collect::<Result<Vec<_>, _>>()
                .map(PmEvent::ContactList)
                .map(Some)
        }
        ["wladd", account, state, value, ..] => {
            parse_contact(account, state, value).map(|contact| Some(PmEvent::ContactAdded(contact)))
        }
        ["status", account, value, state, ..] => parse_contact_status(account, state, value)
            .map(|contact| Some(PmEvent::ContactStatus(contact))),
        ["wlonline", account, value, ..] => parse_contact_status(account, "online", value)
            .map(|contact| Some(PmEvent::ContactStatus(contact))),
        ["wloffline", account, value, ..] => parse_contact_status(account, "offline", value)
            .map(|contact| Some(PmEvent::ContactStatus(contact))),
        ["wlapp", account, value, ..] => parse_contact_status(account, "app", value)
            .map(|contact| Some(PmEvent::ContactStatus(contact))),
        ["idleupdate", account, value, ..] => {
            let account = crate::canonical_name(account).ok_or(ClientError::Protocol)?;
            let active = match *value {
                "0" => false,
                "1" => true,
                _ => return Err(ClientError::Protocol),
            };
            Ok(Some(PmEvent::IdleUpdate { account, active }))
        }
        ["wldelete", account, ..] => crate::canonical_name(account)
            .ok_or(ClientError::Protocol)
            .map(|account| Some(PmEvent::ContactRemoved { account })),
        ["wl", ..]
        | ["wladd", ..]
        | ["status", ..]
        | ["wlonline", ..]
        | ["wloffline", ..]
        | ["wlapp", ..]
        | ["idleupdate", ..]
        | ["wldelete", ..] => Err(ClientError::Protocol),
        _ => Ok(None),
    }
}

fn parse_contact_status(account: &str, state: &str, value: &str) -> Result<PmContact, ClientError> {
    let account = crate::canonical_name(account).ok_or(ClientError::Protocol)?;
    let last_active_at = parse_contact_last_active_at(value)?;
    let state = match state {
        "online" | "on" => PmContactState::Online,
        "app" => PmContactState::App,
        "offline" | "off" => PmContactState::Offline,
        _ => return Err(ClientError::Protocol),
    };
    Ok(PmContact {
        account,
        state,
        idle_minutes: None,
        last_active_at,
    })
}

fn parse_contact_list_entry(fields: &[&str]) -> Result<PmContact, ClientError> {
    let [account, last_active, state, idle] = fields else {
        return Err(ClientError::Protocol);
    };
    match *state {
        "on" => parse_contact(account, state, idle),
        "app" | "off" | "offline" => parse_contact(account, state, last_active),
        _ => Err(ClientError::Protocol),
    }
}

fn parse_contact(account: &str, state: &str, value: &str) -> Result<PmContact, ClientError> {
    let account = crate::canonical_name(account).ok_or(ClientError::Protocol)?;
    let (state, idle_minutes, last_active_at) = match state {
        "on" => (
            PmContactState::Online,
            Some(value.parse::<u32>().map_err(|_| ClientError::Protocol)?),
            None,
        ),
        "app" => (
            PmContactState::App,
            None,
            parse_contact_last_active_at(value)?,
        ),
        "off" | "offline" => (
            PmContactState::Offline,
            None,
            parse_contact_last_active_at(value)?,
        ),
        _ => return Err(ClientError::Protocol),
    };
    Ok(PmContact {
        account,
        state,
        idle_minutes,
        last_active_at,
    })
}

fn parse_contact_last_active_at(value: &str) -> Result<Option<u64>, ClientError> {
    if value == "None" {
        Ok(None)
    } else {
        // Live status updates include fractional Unix seconds.
        let seconds = match value.split_once('.') {
            Some((seconds, fraction))
                if !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit()) =>
            {
                seconds
            }
            _ => value,
        };
        seconds.parse().map(Some).map_err(|_| ClientError::Protocol)
    }
}

fn parse_account_lookup(frame: &str) -> Result<Option<AccountLookup>, ClientError> {
    let fields: Vec<_> = frame.split(':').collect();
    let ["connect" | "track", account, value, state] = fields.as_slice() else {
        return if matches!(command_name(frame), "connect" | "track") {
            Err(ClientError::Protocol)
        } else {
            Ok(None)
        };
    };
    let account = crate::canonical_name(account).ok_or(ClientError::Protocol)?;
    let lookup = match *state {
        "online" => AccountLookup::Registered(Presence {
            account,
            state: PresenceState::Online,
            idle_minutes: Some(value.parse::<u32>().map_err(|_| ClientError::Protocol)?),
            last_active_minutes: None,
        }),
        "app" => AccountLookup::Registered(Presence {
            account,
            state: PresenceState::App,
            idle_minutes: None,
            last_active_minutes: None,
        }),
        "offline" => AccountLookup::Registered(Presence {
            account,
            state: PresenceState::Offline,
            idle_minutes: None,
            last_active_minutes: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|now| offline_connect_age(value, now.as_secs())),
        }),
        "nouser" => AccountLookup::NotFound { account },
        "invalid" => AccountLookup::Invalid { account },
        _ => return Err(ClientError::Protocol),
    };
    Ok(Some(lookup))
}

/// Converts the offline connect field without turning missing or future
/// timestamps into a fictitious last-online time.
fn offline_connect_age(value: &str, now_seconds: u64) -> Option<u32> {
    let timestamp = value.parse::<u64>().ok().filter(|&value| value != 0)?;
    u32::try_from(now_seconds.checked_sub(timestamp)? / 60).ok()
}

impl JoinedRoom {
    pub fn role(&self) -> RoomRole {
        self.session.role
    }
    pub fn user_count(&self) -> usize {
        self.session.user_count
    }
    pub fn name(&self) -> &str {
        &self.session.room
    }
    pub fn owner(&self) -> &str {
        &self.session.owner
    }
    pub fn moderators(&self) -> impl Iterator<Item = &str> {
        self.session.moderators.keys().map(String::as_str)
    }
    pub fn designated_moderators(&self) -> impl Iterator<Item = &str> {
        self.session
            .moderators
            .iter()
            .filter(|(_, permissions)| permissions.contains(ModeratorPermission::CanBroadcast))
            .map(|(account, _)| account.as_str())
    }
    /// Returns each moderator together with the complete permission mask most
    /// recently supplied by Chatango.
    pub fn moderator_records(&self) -> impl Iterator<Item = RoomModerator> + '_ {
        self.session
            .moderators
            .iter()
            .map(|(account, permissions)| RoomModerator {
                account: account.clone(),
                permissions: *permissions,
            })
    }
    pub fn moderator(&self, account: &str) -> Option<RoomModerator> {
        let account = account.trim().to_lowercase();
        self.session
            .moderators
            .get(&account)
            .copied()
            .map(|permissions| RoomModerator {
                account,
                permissions,
            })
    }
    pub fn settings(&self) -> RoomSettings {
        RoomSettings::from_flags(self.session.flags)
    }

    /// Write one room message. Its confirmed echo arrives through the room reader.
    pub async fn send(&mut self, message: &str) -> Result<(), ClientError> {
        self.session
            .socket
            .send_text(&room_message(&client_send_id()?, "0", message)?)
            .await
    }

    /// Write caller-supplied Chatango markup while retaining protocol-frame
    /// safety. Ordinary user text must use [`Self::send`].
    pub async fn send_markup(&mut self, message: &str) -> Result<(), ClientError> {
        self.session
            .socket
            .send_text(&room_markup(&client_send_id()?, "0", message)?)
            .await
    }

    /// Keep the authenticated room socket alive using the first-party
    /// protocol's empty CRLF text command.
    pub async fn send_keepalive(&mut self) -> Result<(), ClientError> {
        self.session.socket.send_text("\r\n").await
    }

    pub async fn delete_message(&mut self, server_id: &str) -> Result<(), ClientError> {
        self.require_moderator()?;
        self.send_command("delmsg", &[server_id]).await
    }

    pub async fn clear_user(&mut self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.require_moderator()?;
        self.send_command(
            "delallmsg",
            &[&target.moderation_id, &target.ip, target.command_account()],
        )
        .await
    }

    pub async fn ban_user(&mut self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.require_moderator()?;
        self.send_command(
            "block",
            &[&target.moderation_id, &target.ip, target.command_account()],
        )
        .await
    }

    pub async fn unban_user(&mut self, record: &BanRecord) -> Result<(), ClientError> {
        self.require_moderator()?;
        self.send_command(
            "removeblock",
            &[&record.moderation_id, &record.ip, &record.account],
        )
        .await
    }

    pub async fn clear_all(&mut self) -> Result<(), ClientError> {
        if self.role() != RoomRole::Owner {
            return Err(ClientError::DeliveryDenied);
        }
        self.send_command("clearall", &[]).await
    }

    /// Creates a moderator with Chatango's current default moderator mask.
    #[cfg(test)]
    pub async fn add_moderator(&mut self, account: &str) -> Result<(), ClientError> {
        self.create_moderator(account, ModeratorPermissions::MODERATOR_DEFAULT)
            .await
    }

    /// Creates a moderator with an explicit permission mask.
    pub async fn create_moderator(
        &mut self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.require_edit_moderators()?;
        validate_moderator_permissions(permissions)?;
        if !permissions.can_write_back() {
            return Err(ClientError::Protocol);
        }
        let account = resources::normalized_handle(account)?;
        self.send_command("addmod", &[&account, &permissions.bits().to_string()])
            .await
    }

    /// Replaces a moderator's complete permission mask.
    ///
    /// Use [`Self::moderator`] to read the current mask first when changing a
    /// single permission; doing so retains Chatango-maintained badge bits.
    pub async fn update_moderator(
        &mut self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.require_edit_moderators()?;
        let account = resources::normalized_handle(account)?;
        let previous = self
            .moderator(&account)
            .map(|record| record.permissions)
            .unwrap_or_default();
        let missing = permissions.newly_missing_edit_moderator_dependencies(previous);
        if missing.bits() != 0 {
            return Err(ClientError::InvalidModeratorPermissions { missing });
        }
        if !permissions.can_write_back() {
            return Err(ClientError::Protocol);
        }
        self.send_command("updmod", &[&account, &permissions.bits().to_string()])
            .await
    }

    /// Changes one permission while retaining every other bit in the latest
    /// moderator record.
    pub async fn set_moderator_permission(
        &mut self,
        account: &str,
        permission: ModeratorPermission,
        enabled: bool,
    ) -> Result<(), ClientError> {
        let mut moderator = self.moderator(account).ok_or(ClientError::Protocol)?;
        moderator.permissions.set(permission, enabled);
        self.update_moderator(&moderator.account, moderator.permissions)
            .await
    }

    pub async fn remove_moderator(&mut self, account: &str) -> Result<(), ClientError> {
        self.require_edit_moderators()?;
        let account = resources::normalized_handle(account)?;
        self.send_command("removemod", &[&account]).await
    }

    /// Request moderator actions before (prev) or after (next) an action ID.
    pub async fn request_moderator_actions(
        &mut self,
        previous: bool,
        offset: u64,
        count: u32,
    ) -> Result<(), ClientError> {
        if self.role() != RoomRole::Owner
            && !self
                .moderator(&self.session.username)
                .is_some_and(|record| {
                    record
                        .permissions
                        .contains(ModeratorPermission::SeeModeratorActions)
                })
        {
            return Err(ClientError::DeliveryDenied);
        }
        if !(1..=50).contains(&count) {
            return Err(ClientError::Protocol);
        }
        self.send_command(
            "getmodactions",
            &[
                if previous { "prev" } else { "next" },
                &offset.to_string(),
                &count.to_string(),
            ],
        )
        .await
    }

    pub async fn request_ban_list(&mut self) -> Result<(), ClientError> {
        self.require_moderator()?;
        self.send_command("blocklist", &["block", "", "next", "500"])
            .await
    }

    pub async fn request_banned_words(&mut self) -> Result<(), ClientError> {
        self.send_command("getbannedwords", &[]).await
    }

    pub async fn request_rate_limit(&mut self) -> Result<(), ClientError> {
        self.send_command("getratelimit", &[]).await
    }

    /// Requests a fresh status using Chatango's force-check argument.
    pub async fn request_premium(&mut self) -> Result<(), ClientError> {
        self.send_command("getpremium", &["1"]).await
    }

    pub async fn set_background_mode(&mut self, enabled: bool) -> Result<(), ClientError> {
        self.send_command("msgbg", &[if enabled { "1" } else { "0" }])
            .await
    }

    pub async fn set_recording_mode(&mut self, enabled: bool) -> Result<(), ClientError> {
        self.send_command("msgmedia", &[if enabled { "1" } else { "0" }])
            .await
    }

    pub async fn request_participants(&mut self) -> Result<(), ClientError> {
        self.send_command("gparticipants", &[]).await
    }

    /// Request the widget's twenty-message history batch. The caller supplies
    /// an opaque request number, echoed by completion and throttling events.
    /// History messages arrive as [`RoomEvent::History`]; no automatic retry runs.
    pub async fn request_history(&mut self, request_id: u32) -> Result<(), ClientError> {
        self.send_command(
            "get_more",
            &[&HISTORY_BATCH_SIZE.to_string(), &request_id.to_string()],
        )
        .await
    }

    /// Request the stored announcement settings (`getannc` is the reply name).
    pub async fn request_announcement(&mut self) -> Result<(), ClientError> {
        self.send_command("getannouncement", &[]).await
    }

    fn require_moderator(&self) -> Result<(), ClientError> {
        if self.role() == RoomRole::Member {
            Err(ClientError::DeliveryDenied)
        } else {
            Ok(())
        }
    }

    fn require_edit_moderators(&self) -> Result<(), ClientError> {
        let permitted = self.role() == RoomRole::Owner
            || self
                .session
                .moderators
                .get(&self.session.username.to_lowercase())
                .is_some_and(|permissions| {
                    permissions.contains(ModeratorPermission::EditModerators)
                });
        if permitted {
            Ok(())
        } else {
            Err(ClientError::DeliveryDenied)
        }
    }

    async fn send_command(&mut self, command: &str, fields: &[&str]) -> Result<(), ClientError> {
        if invalid_command_field(command) || fields.iter().copied().any(invalid_command_field) {
            return Err(ClientError::Protocol);
        }
        let mut frame = command.to_owned();
        for field in fields {
            frame.push(':');
            frame.push_str(field);
        }
        frame.push_str("\r\n");
        self.session.socket.send_text(&frame).await
    }

    #[cfg(test)]
    pub async fn read_message(&mut self) -> Result<RoomMessage, ClientError> {
        loop {
            if let RoomEvent::Message(message) = self.read_event().await? {
                return Ok(message);
            }
        }
    }

    #[cfg(test)]
    pub async fn read_event(&mut self) -> Result<RoomEvent, ClientError> {
        loop {
            if let Some(event) = self.read_event_frame().await? {
                return Ok(event);
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn read_event_frame(&mut self) -> Result<Option<RoomEvent>, ClientError> {
        self.read_event_frame_from(None).await
    }

    pub(super) async fn read_event_frame_from(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<RoomEvent>, ClientError> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(Some(event));
        }
        let frame = match timeout {
            Some(timeout) => self.session.socket.read_text_timeout(timeout).await?,
            None => self.session.socket.read_text().await?,
        };
        let trimmed = frame.trim_end_matches(['\r', '\n', '\0']);
        let command = command_name(trimmed);
        let fields = trimmed.split_once(':').map_or("", |(_, fields)| fields);
        match command {
            "denied" | "DENIED" | "DENIED_RELAY" | "badlogin" | "badalias" => {
                return Err(ClientError::LoginDenied)
            }
            "kickingoff" => return Err(ClientError::SessionReplaced),
            "i" | "b" | "u" => {
                let event = self
                    .messages
                    .accept_websocket(&self.session.room, trimmed)
                    .map_err(|_| ClientError::Protocol)?;
                match event {
                    Some(ChatEvent::LiveRoom(message)) => {
                        return Ok(Some(RoomEvent::Message(message)))
                    }
                    Some(ChatEvent::RoomMessageConfirmed(confirmation)) => {
                        return Ok(Some(RoomEvent::MessageConfirmed(confirmation)))
                    }
                    Some(ChatEvent::RoomHistory(message)) => {
                        return Ok(Some(RoomEvent::History(message)))
                    }
                    _ => {}
                }
            }
            "gparticipants" => {
                // The anonymous count prefixes the entire snapshot.
                let records = fields.split_once(':').map_or("", |(_, records)| records);
                return parse_participants(records)
                    .map(|value| Some(RoomEvent::Participants(value)));
            }
            "g_participants" => {
                return parse_participants(fields).map(|value| Some(RoomEvent::Participants(value)))
            }
            "participant" => {
                return parse_participant_change(fields).map(|value| {
                    value.map(|(kind, participant)| RoomEvent::ParticipantChanged {
                        kind,
                        participant,
                    })
                })
            }
            "n" => {
                let count = usize::from_str_radix(fields, 16).map_err(|_| ClientError::Protocol)?;
                self.session.user_count = count;
                return Ok(Some(RoomEvent::UserCount(count)));
            }
            "mods" => {
                self.session.update_room_state(trimmed);
                let details = self.moderator_records().collect();
                return Ok(Some(RoomEvent::Moderators {
                    moderators: self.moderators().map(str::to_owned).collect(),
                    designated: self.designated_moderators().map(str::to_owned).collect(),
                    details,
                }));
            }
            "addmoderr" => {
                return Ok(Some(RoomEvent::ModeratorChangeRejected {
                    operation: ModeratorOperation::Create,
                    code: parse_optional_error_code(fields)?,
                    account: fields.split(':').nth(1).and_then(participant_value),
                }))
            }
            "updatemoderr" => {
                return Ok(Some(RoomEvent::ModeratorChangeRejected {
                    operation: ModeratorOperation::Update,
                    code: parse_optional_error_code(fields)?,
                    account: fields.split(':').nth(1).and_then(participant_value),
                }))
            }
            "removemoderr" => {
                return Ok(Some(RoomEvent::ModeratorChangeRejected {
                    operation: ModeratorOperation::Delete,
                    code: parse_optional_error_code(fields)?,
                    account: fields.split(':').nth(1).and_then(participant_value),
                }))
            }
            "groupflagsupdate" => {
                self.session.update_room_state(trimmed);
                return Ok(Some(RoomEvent::Settings(self.settings())));
            }
            "modactions" => {
                return parse_moderator_actions(fields)
                    .map(|value| Some(RoomEvent::ModeratorActions(value)))
            }
            "blocklist" => {
                return parse_ban_records(fields).map(|value| Some(RoomEvent::BanList(value)))
            }
            "bw" => return Ok(Some(RoomEvent::BannedWords(parse_banned_words(fields)?))),
            "blocked" => {
                return parse_ban_record(fields).map(|value| Some(RoomEvent::Banned(value)))
            }
            "unblocked" => {
                return parse_ban_record(fields).map(|value| Some(RoomEvent::Unbanned(value)))
            }
            "delete" => {
                if fields.is_empty() || invalid_command_field(fields) {
                    return Err(ClientError::Protocol);
                }
                return Ok(Some(RoomEvent::MessageDeleted(fields.to_owned())));
            }
            "deleteall" => {
                let ids = fields
                    .split(':')
                    .filter(|id| !id.is_empty())
                    .map(|id| {
                        if invalid_command_field(id) {
                            Err(ClientError::Protocol)
                        } else {
                            Ok(id.to_owned())
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(Some(RoomEvent::MessagesDeleted(ids)));
            }
            "clearall" => return Ok(Some(RoomEvent::AllMessagesCleared)),
            "getratelimit" => {
                let (interval, remaining) = parse_rate_limit(fields)?;
                return Ok(Some(RoomEvent::RateLimit {
                    interval,
                    remaining,
                }));
            }
            "ratelimitset" => {
                let interval = fields.parse::<u64>().map_err(|_| ClientError::Protocol)?;
                return Ok(Some(RoomEvent::RateLimit {
                    interval: checked_countdown(interval)?,
                    remaining: Duration::ZERO,
                }));
            }
            "ratelimited" => {
                let seconds = fields.parse::<u64>().map_err(|_| ClientError::Protocol)?;
                return Err(ClientError::RateLimited(checked_countdown(seconds)?));
            }
            "premium" => return parse_premium(trimmed).map(|info| Some(RoomEvent::Premium(info))),
            "show_fw" => return Ok(Some(RoomEvent::FloodWarning)),
            "show_tb" => {
                return Ok(Some(RoomEvent::FloodRestricted {
                    remaining: parse_countdown(fields)?,
                }))
            }
            "tb" => {
                return Ok(Some(RoomEvent::FloodRestrictionRemaining {
                    remaining: parse_countdown(fields)?,
                }))
            }
            "show_nlp" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::AutoModerationWarning,
                ))
            }
            "show_nlp_tb" | "nlptb" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::AutoModerationBanned,
                ))
            }
            "msglexceeded" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::MessageTooLong,
                ))
            }
            "limitexceeded" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::SendingLimitExceeded,
                ))
            }
            "commandlimited" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::CommandLimited,
                ))
            }
            "proxybanned" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::ProxyBanned,
                ))
            }
            "verificationrequired" | "emailverificationrequired" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::VerificationRequired,
                ))
            }
            _ => {
                self.session.update_room_state(trimmed);
                return parse_content_event(command, fields);
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub fn is_from_this_session(&self, message: &RoomMessage) -> bool {
        message.room == self.session.room
            && message.sender.eq_ignore_ascii_case(&self.session.username)
        // The current widget's `ok` field 2 is the reusable room-session cookie,
        // while `b` field 3 is the account PUID. They are different identifiers.
        // Matching an account does not uniquely identify one connection.
    }

    pub async fn close(self) {
        self.session.close().await;
    }
}

fn parse_countdown(value: &str) -> Result<Duration, ClientError> {
    checked_countdown(value.parse().map_err(|_| ClientError::Protocol)?)
}

fn checked_countdown(seconds: u64) -> Result<Duration, ClientError> {
    let duration = Duration::from_secs(seconds);
    std::time::Instant::now()
        .checked_add(duration)
        .ok_or(ClientError::Protocol)?;
    Ok(duration)
}

fn parse_rate_limit(fields: &str) -> Result<(Duration, Duration), ClientError> {
    let (interval, remaining) = fields.split_once(':').ok_or(ClientError::Protocol)?;
    let interval = interval.parse::<u64>().map_err(|_| ClientError::Protocol)?;
    let remaining = remaining
        .parse::<u64>()
        .map_err(|_| ClientError::Protocol)?;
    Ok((checked_countdown(interval)?, checked_countdown(remaining)?))
}

fn parse_optional_error_code(fields: &str) -> Result<Option<u32>, ClientError> {
    let value = fields.split(':').next().unwrap_or("");
    if value.is_empty() {
        Ok(None)
    } else {
        value
            .parse::<u32>()
            .map(Some)
            .map_err(|_| ClientError::Protocol)
    }
}

fn parse_premium(frame: &str) -> Result<PremiumInfo, ClientError> {
    PremiumInfo::parse(
        frame
            .strip_prefix("premium:")
            .ok_or(ClientError::Protocol)?,
    )
}

fn parse_participants(fields: &str) -> Result<Vec<RoomParticipant>, ClientError> {
    fields
        .split(';')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let values: Vec<_> = entry.split(':').collect();
            if values.len() < 5 {
                return Err(ClientError::Protocol);
            }
            if values[0].is_empty() || invalid_command_field(values[0]) {
                return Err(ClientError::Protocol);
            }
            Ok(RoomParticipant {
                account: participant_value(values[3]),
                temporary_name: participant_value(values[4]),
                puid: participant_value(values[2]),
                session_id: values[0].to_owned(),
                server_timestamp_millis: parse_server_timestamp(values[1]),
            })
        })
        .collect()
}

fn parse_participant_change(
    fields: &str,
) -> Result<Option<(ParticipantChangeKind, RoomParticipant)>, ClientError> {
    let values: Vec<_> = fields.split(':').collect();
    if values.len() < 7 {
        return Err(ClientError::Protocol);
    }
    let kind = match values[0] {
        "0" => ParticipantChangeKind::Leave,
        "1" => ParticipantChangeKind::Join,
        "2" => ParticipantChangeKind::Reconnect,
        _ => return Err(ClientError::Protocol),
    };
    let account = participant_value(values[3]);
    let temporary_name = participant_value(values[4]);
    if values[1].is_empty() || invalid_command_field(values[1]) {
        return Err(ClientError::Protocol);
    }
    Ok(Some((
        kind,
        RoomParticipant {
            account,
            temporary_name,
            puid: participant_value(values[2]),
            session_id: values[1].to_owned(),
            server_timestamp_millis: parse_server_timestamp(values[6]),
        },
    )))
}

fn participant_value(value: &str) -> Option<String> {
    (!value.is_empty() && !value.eq_ignore_ascii_case("none"))
        .then(|| crate::canonical_name(value))
        .flatten()
}

fn parse_moderator_actions(fields: &str) -> Result<Vec<ModeratorActionRecord>, ClientError> {
    fields
        .split(';')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let values: Vec<_> = entry.splitn(7, ',').collect();
            let [id, action, moderator, ip, target, timestamp, extra] = values.as_slice() else {
                return Err(ClientError::Protocol);
            };
            Ok(ModeratorActionRecord {
                id: id.parse().map_err(|_| ClientError::Protocol)?,
                action: (*action).to_owned(),
                moderator: (*moderator).to_lowercase(),
                ip: ip.parse().ok(),
                target: participant_value(target),
                timestamp: timestamp.parse().map_err(|_| ClientError::Protocol)?,
                extra: (*extra).to_owned(),
            })
        })
        .collect()
}

fn parse_server_timestamp(value: &str) -> Option<u64> {
    let seconds = value.parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    Some((seconds * 1000.0).round() as u64)
}

fn parse_ban_records(fields: &str) -> Result<Vec<BanRecord>, ClientError> {
    fields
        .split(';')
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| {
            let values: Vec<_> = entry.split(':').collect();
            if values.len() == 5 && !values[2].is_empty() {
                Some((values[2], values[1], values[0]))
            } else {
                None
            }
        })
        .map(|(account, ip, moderation_id)| BanRecord::new(account, ip, moderation_id))
        .collect()
}

fn parse_ban_record(fields: &str) -> Result<BanRecord, ClientError> {
    let values: Vec<_> = fields.split(':').collect();
    if values.len() < 5 || values[2].is_empty() {
        return Err(ClientError::Protocol);
    }
    BanRecord::new(values[2], values[1], values[0])
}

fn parse_banned_words(fields: &str) -> Result<Vec<String>, ClientError> {
    let mut result = Vec::new();
    for field in fields.split(':') {
        let decoded = percent_decode(field)?;
        result.extend(
            decoded
                .split(',')
                .map(str::trim)
                .filter(|word| !word.is_empty())
                .map(str::to_owned),
        );
    }
    result.sort();
    result.dedup();
    Ok(result)
}

fn percent_decode(value: &str) -> Result<String, ClientError> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut position = 0;
    while position < bytes.len() {
        if bytes[position] != b'%' {
            decoded.push(bytes[position]);
            position += 1;
            continue;
        }
        let high = *bytes.get(position + 1).ok_or(ClientError::Protocol)?;
        let low = *bytes.get(position + 2).ok_or(ClientError::Protocol)?;
        let high = char::from(high).to_digit(16).ok_or(ClientError::Protocol)?;
        let low = char::from(low).to_digit(16).ok_or(ClientError::Protocol)?;
        decoded.push(((high << 4) | low) as u8);
        position += 3;
    }
    String::from_utf8(decoded).map_err(|_| ClientError::Protocol)
}

struct RoomLogin {
    session_id: String,
    owner: String,
    moderators: BTreeMap<String, ModeratorPermissions>,
    flags: u32,
    role: RoomRole,
}

async fn authenticate(
    socket: &mut impl RoomConnection,
    room: &str,
    username: &str,
    password: &str,
) -> Result<RoomLogin, ClientError> {
    const WIDGET_PROTOCOL_VERSION: u32 = 15;
    socket.send_text("v\0").await?;
    let version = expect_command(socket, "v", None).await?;
    let minimum: u32 = version
        .trim_end_matches(['\r', '\n', '\0'])
        .split(':')
        .nth(1)
        .and_then(|field| field.parse().ok())
        .ok_or(ClientError::Protocol)?;
    if minimum > WIDGET_PROTOCOL_VERSION {
        return Err(ClientError::Protocol);
    }

    socket
        .send_text(&room_bauth(room, username, password))
        .await?;
    let ok = expect_command(socket, "ok", None).await?;
    let fields: Vec<_> = ok.trim_end_matches(['\r', '\n', '\0']).split(':').collect();
    let [_, owner, session_id, login_type, account, _time, _ip, mods, flags, ..] =
        fields.as_slice()
    else {
        return Err(ClientError::Protocol);
    };
    if *login_type != "M" || !account.eq_ignore_ascii_case(username) {
        return Err(ClientError::LoginDenied);
    }
    if session_id.is_empty() {
        return Err(ClientError::Protocol);
    }
    let owner = owner.to_lowercase();
    let moderator_state = ModeratorState::parse(mods);
    let flags = flags.parse::<u32>().map_err(|_| ClientError::Protocol)?;
    Ok(RoomLogin {
        session_id: (*session_id).into(),
        role: role_for(&owner, &moderator_state.records, username),
        owner,
        moderators: moderator_state.records,
        flags,
    })
}

async fn inspect_over(
    socket: impl RoomConnection + 'static,
    room: &str,
    username: &str,
    password: &str,
) -> Result<RoomObservation, ClientError> {
    let session = RoomSession::login_over(socket, room, username, password).await?;
    let observation = RoomObservation {
        room: session.room.clone(),
        title: session.room.clone(),
        description: "None".to_owned(),
        last_modified: None,
        owner: session.owner.clone(),
        moderators: session.moderators.keys().cloned().collect(),
        role: session.role,
    };
    session.close().await;
    Ok(observation)
}

fn invalid_credential_field(value: &str) -> bool {
    value.is_empty() || value.contains([':', '\r', '\n', '\0'])
}

fn invalid_command_field(value: &str) -> bool {
    value.contains([':', '\r', '\n', '\0'])
}

fn chatango_password(password: &str) -> String {
    password.chars().take(20).collect()
}

fn room_bauth(room: &str, username: &str, password: &str) -> String {
    // A fresh widget connection has no server-issued session ID yet.
    let password = chatango_password(password);
    format!(
        "bauth:{}::{username}:{password}\0",
        room.trim().to_lowercase()
    )
}

fn remember_pm_session(session: Option<&super::session::LoginSession>, frame: &str) {
    let mut fields = frame
        .trim_end_matches(['\r', '\n', '\0'])
        .split(':')
        .skip(1);
    if let (Some(session), Some(account), Some(id)) = (session, fields.next(), fields.next()) {
        session.remember(account, id);
    }
}

async fn expect_command(
    socket: &mut dyn RoomConnection,
    expected: &str,
    session: Option<&super::session::LoginSession>,
) -> Result<String, ClientError> {
    for _ in 0..64 {
        let frame = socket.read_text().await?;
        let command = command_name(&frame);
        match command {
            name if name == expected => return Ok(frame),
            "seller_name" => remember_pm_session(session, &frame),
            "denied" | "DENIED" | "DENIED_RELAY" | "badlogin" | "badalias" => {
                return Err(ClientError::LoginDenied)
            }
            "kickingoff" => return Err(ClientError::SessionReplaced),
            "ratelimited" => return Err(parse_rate_limited_error(&frame)),
            "show_fw" => {
                return Err(ClientError::DeliveryRejected(
                    DeliveryRejection::FloodWarning,
                ))
            }
            "show_tb" | "tb" => return Err(parse_rate_limited_error(&frame)),
            "" => continue,
            _ => continue,
        }
    }
    Err(ClientError::MissingDeliveryAcknowledgement)
}

fn command_name(frame: &str) -> &str {
    frame
        .trim_end_matches(['\r', '\n', '\0'])
        .split(':')
        .next()
        .unwrap_or("")
}

fn parse_rate_limited_error(frame: &str) -> ClientError {
    let Some((_, fields)) = frame.trim_end_matches(['\r', '\n', '\0']).split_once(':') else {
        return ClientError::Protocol;
    };
    match parse_countdown(fields.split(':').next().unwrap_or("")) {
        Ok(remaining) => ClientError::RateLimited(remaining),
        Err(error) => error,
    }
}

fn client_send_id() -> Result<String, ClientError> {
    let mut bytes = [0_u8; 4];
    random_bytes(&mut bytes)?;
    Ok(widget_send_id(u32::from_ne_bytes(bytes)))
}

fn validate_moderator_permissions(permissions: ModeratorPermissions) -> Result<(), ClientError> {
    let missing = permissions.missing_edit_moderator_dependencies();
    if missing.bits() == 0 {
        Ok(())
    } else {
        Err(ClientError::InvalidModeratorPermissions { missing })
    }
}

fn widget_send_id(random: u32) -> String {
    // The widget rounds 1,500,000 * Math.random() and writes unpadded base36.
    let mut value = (1_500_000.0 * f64::from(random) / 4_294_967_296.0).round() as u32;
    let mut digits = Vec::with_capacity(4);
    loop {
        digits.push(char::from_digit(value % 36, 36).unwrap());
        value /= 36;
        if value == 0 {
            return digits.into_iter().rev().collect();
        }
    }
}

/// Async text transport for caller-supplied room or PM connections.
///
/// Implement with `async_trait` for a trusted alternate transport, then use
/// [`crate::client::RoomSession::login_over`] or [`crate::client::PmInbox::login_over`].
/// The transport receives authentication data; do not log authenticated frames.
/// Preserve protocol text/delimiters, honor deadlines and retain partial input
/// in adapter state when a read future is cancelled. The built-in transport
/// handles WebSocket ping/pong separately from Chatango text keepalives.
/// Custom transports have no replacement factory and disable automatic reconnect.
#[async_trait]
pub trait RoomConnection: Send {
    /// Writes the complete payload or returns an error. Failure/cancellation
    /// does not guarantee that the peer received no bytes.
    async fn send_text(&mut self, text: &str) -> Result<(), ClientError>;
    /// Receives the next protocol text response, preserving its content.
    async fn read_text(&mut self) -> Result<String, ClientError>;
    /// Receives a response within `timeout`, returning [`ClientError::Timeout`]
    /// at the deadline rather than falling back to an unbounded read.
    async fn read_text_timeout(&mut self, timeout: Duration) -> Result<String, ClientError>;
    /// Performs best-effort shutdown and releases transport resources.
    async fn close(&mut self);
}

#[async_trait]
impl RoomConnection for TungsteniteWebSocket {
    async fn send_text(&mut self, text: &str) -> Result<(), ClientError> {
        TungsteniteWebSocket::send_text(self, text).await
    }

    async fn read_text(&mut self) -> Result<String, ClientError> {
        TungsteniteWebSocket::read_text(self).await
    }

    async fn read_text_timeout(&mut self, timeout: Duration) -> Result<String, ClientError> {
        TungsteniteWebSocket::read_text_with_timeout(self, timeout).await
    }

    async fn close(&mut self) {
        TungsteniteWebSocket::close(self).await;
    }
}

fn random_bytes(bytes: &mut [u8]) -> Result<(), ClientError> {
    getrandom::fill(bytes).map_err(|_| ClientError::Tls)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    #[async_trait]
    impl RoomConnection for Arc<Mutex<MockRoomConnection>> {
        async fn send_text(&mut self, text: &str) -> Result<(), ClientError> {
            self.lock().unwrap().sent.push(text.to_owned());
            Ok(())
        }
        async fn read_text(&mut self) -> Result<String, ClientError> {
            self.lock()
                .unwrap()
                .responses
                .pop_front()
                .ok_or(ClientError::Protocol)
        }
        async fn read_text_timeout(&mut self, _: Duration) -> Result<String, ClientError> {
            self.lock()
                .unwrap()
                .responses
                .pop_front()
                .ok_or(ClientError::Timeout)
        }
        async fn close(&mut self) {
            self.lock().unwrap().closed = true;
        }
    }

    struct MockRoomConnection {
        responses: VecDeque<String>,
        sent: Vec<String>,
        closed: bool,
    }

    #[async_trait]
    impl RoomConnection for MockRoomConnection {
        async fn send_text(&mut self, text: &str) -> Result<(), ClientError> {
            self.sent.push(text.to_owned());
            Ok(())
        }

        async fn read_text(&mut self) -> Result<String, ClientError> {
            self.responses.pop_front().ok_or(ClientError::Protocol)
        }

        async fn read_text_timeout(&mut self, _timeout: Duration) -> Result<String, ClientError> {
            self.responses.pop_front().ok_or(ClientError::Timeout)
        }

        async fn close(&mut self) {
            self.closed = true;
        }
    }

    #[tokio::test]
    async fn history_requests_keep_live_messages_separate_and_surface_completion_and_throttling() {
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "inited",
                "i:1000:Alice::puid:unid:old-id:127.0.0.1:0::old:message",
                "b:1001:Alice::puid:unid:temporary:127.0.0.1:0::<b>live</b>",
                "u:temporary:live-id",
                "gotmore:41",
                "climited:1795862000123:get_more:20:42",
                "nomore",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        room.request_history(41).await.unwrap();
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::History(message)
            if message.server_id == "old-id" && message.body == "old:message")
        );
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::Message(message)
            if message.server_id == "~temporary" && message.body == "live")
        );
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::MessageConfirmed(confirmation)
            if confirmation.provisional_id == "~temporary" && confirmation.server_id == "live-id")
        );
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::HistoryBatchComplete { request_id: 41 }
        ));
        room.request_history(42).await.unwrap();
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::HistoryRequestLimited {
                request_id: 42,
                retry_at_millis: 1_795_862_000_123
            }
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::HistoryExhausted
        ));
        assert_eq!(
            &peer.lock().unwrap().sent[2..],
            ["get_more:20:41\r\n", "get_more:20:42\r\n"]
        );
    }

    #[tokio::test]
    async fn announcement_events_preserve_markup_and_initial_join_order() {
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "annc:3:Room:<nabc/>Visit https://example.invalid/a:b &amp;amp;",
                "inited",
                "getannc:1:Room:2:300:<b>News:</b> https://example.invalid/a:b",
                "getannc:none",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        room.request_announcement().await.unwrap();
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::Announcement(announcement)
            if announcement.flags == 3 && announcement.group_name == "Room"
                && announcement.markup == "<nabc/>Visit https://example.invalid/a:b &amp;amp;")
        );
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::AnnouncementSettings(Some(settings))
            if settings.announcement.flags == 1 && settings.announcement.group_name == "Room"
                && settings.announcement.markup == "<b>News:</b> https://example.invalid/a:b"
                && settings.message_count_delay == 2 && settings.interval == Duration::from_secs(300))
        );
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::AnnouncementSettings(None)
        ));
        assert_eq!(&peer.lock().unwrap().sent[2..], ["getannouncement\r\n"]);
    }

    #[tokio::test]
    async fn room_settings_and_designated_moderators_follow_live_protocol_updates() {
        let initial_flags = 65_536 | 131_072 | 262_144 | 2_048 | 4_194_304 | 32 | 64 | 128;
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: vec![
                "v:15:15".into(),
                format!(
                    "ok:owner:123:M:visible:1000:127.0.0.1:visible,196608;plain,16;staff,524288:{initial_flags}"
                ),
                "inited".into(),
                "mods:chosen,65536:general,16".into(),
                "groupflagsupdate:4".into(),
                "ratelimitset:7".into(),
            ]
            .into_iter()
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(peer, "room", "visible", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();

        assert_eq!(room.role(), RoomRole::Moderator);
        assert_eq!(
            room.designated_moderators().collect::<Vec<_>>(),
            ["visible"]
        );
        assert_eq!(
            room.settings(),
            RoomSettings {
                access_mode: RoomAccessMode::Broadcast,
                broadcast_mode: true,
                closed_if_no_moderators: true,
                is_closed: true,
                slow_mode_enabled: true,
                proxies_and_vpns_banned: true,
                links_allowed: false,
                images_allowed: false,
                videos_allowed: false,
            }
        );
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::Moderators { moderators, designated, details }
                if moderators == ["chosen", "general"] && designated == ["chosen"]
                    && details[0].account == "chosen"
                    && details[0].can_broadcast()
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::Settings(RoomSettings {
                access_mode: RoomAccessMode::NoAnonymous,
                broadcast_mode: false,
                closed_if_no_moderators: false,
                is_closed: false,
                slow_mode_enabled: false,
                proxies_and_vpns_banned: false,
                links_allowed: true,
                images_allowed: true,
                videos_allowed: true,
            })
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::RateLimit { interval, remaining }
                if interval == Duration::from_secs(7) && remaining.is_zero()
        ));
    }

    #[tokio::test]
    async fn read_message_does_not_turn_history_or_announcements_into_live_bot_input() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "inited",
                "i:1000:Alice::puid:unid:old-id:127.0.0.1:0::=command",
                "annc:1:room:=command",
                "getannc:none",
                "gotmore:0",
                "nomore",
                "b:1001:Alice::puid:unid:temp:127.0.0.1:0::live",
                "u:temp:live-id",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(room.read_message().await.unwrap().body, "live");
    }

    #[tokio::test]
    async fn malformed_content_frames_return_protocol_errors_without_partial_events() {
        for frame in [
            "annc:1:room",
            "annc:no:room:text",
            "annc:4294967296:room:text",
            "getannc:1:room:2:300",
            "getannc:1:room:-1:300:text",
            "getannc:1:room:2:no:text",
            "getannc:1:room:2:18446744073709551616:text",
            "gotmore:no",
            "gotmore:4294967296",
            "climited:1795862000123:get_more:20",
            "climited:no:get_more:20:1",
        ] {
            let peer = MockRoomConnection {
                responses: [
                    "v:15:15",
                    "ok:user:123:M:user:1000:127.0.0.1::0",
                    "inited",
                    frame,
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                sent: Vec::new(),
                closed: false,
            };
            let mut room = RoomSession::login_over(peer, "room", "user", "pass")
                .await
                .unwrap()
                .join()
                .await
                .unwrap();
            assert!(matches!(
                room.read_event().await,
                Err(ClientError::Protocol)
            ));
        }
    }

    #[tokio::test]
    async fn history_limit_filters_unrelated_commands_and_keeps_widget_field_positions() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "inited",
                "climited:uninterpreted:other_command",
                "gotmore:7:extra",
                "getannc:none:extra",
                "annc:0:room:first\r\nignored",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::HistoryBatchComplete { request_id: 7 }
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::AnnouncementSettings(None)
        ));
        assert!(
            matches!(room.read_event().await.unwrap(), RoomEvent::Announcement(announcement)
            if announcement.markup == "first")
        );
    }

    #[tokio::test]
    async fn command_names_and_credentials_never_admit_frame_injection() {
        assert_eq!(command_name("b:a:b\r\n\0"), "b");
        assert!(invalid_credential_field("a:b"));
        assert!(invalid_credential_field("line\nbreak"));
        assert!(!invalid_credential_field("normal_user"));
    }

    #[tokio::test]
    async fn room_bauth_keeps_the_legacy_field_shape() {
        assert_eq!(
            room_bauth("RoomName", "test_user", "test_password"),
            "bauth:roomname::test_user:test_password\0"
        );
        assert_eq!(
            room_bauth("room", "member", "12345678901234567890ignored"),
            "bauth:room::member:12345678901234567890\0"
        );
    }

    #[tokio::test]
    async fn widget_send_ids_are_unpadded_base36() {
        assert_eq!(widget_send_id(0), "0");
        assert_eq!(widget_send_id(u32::MAX), "w5eo");
    }

    #[tokio::test]
    async fn room_state_frames_parse_without_bot_policy() {
        assert_eq!(
            parse_participants("s1:1:puid:Alice:None;s2:2:puid:none:None").unwrap(),
            vec![
                RoomParticipant {
                    account: Some("alice".into()),
                    temporary_name: None,
                    puid: Some("puid".into()),
                    session_id: "s1".into(),
                    server_timestamp_millis: Some(1000),
                },
                RoomParticipant {
                    account: None,
                    temporary_name: None,
                    puid: Some("puid".into()),
                    session_id: "s2".into(),
                    server_timestamp_millis: Some(2000),
                },
            ]
        );
        assert_eq!(
            parse_participant_change("0:s2:puid:none:None:0:3")
                .unwrap()
                .unwrap(),
            (
                ParticipantChangeKind::Leave,
                RoomParticipant {
                    account: None,
                    temporary_name: None,
                    puid: Some("puid".into()),
                    session_id: "s2".into(),
                    server_timestamp_millis: Some(3000),
                }
            )
        );
        assert_eq!(
            parse_banned_words("one%20word,two:three%2Cfour").unwrap(),
            ["four", "one word", "three", "two"]
        );
        let participants = parse_participants(
            "39103592:1796976963.15:34934263:YR:None:;42527992:1796976536.92:80520396:bot:None:",
        )
        .unwrap();
        assert_eq!(participants[0].session_id, "39103592");
        assert_eq!(participants[0].puid.as_deref(), Some("34934263"));
        assert_eq!(participants[0].account.as_deref(), Some("yr"));
        assert_eq!(participants[1].session_id, "42527992");
        assert_eq!(participants[1].account.as_deref(), Some("bot"));
        assert_eq!(
            participants[0].server_timestamp_millis,
            Some(1_796_976_963_150)
        );
        let (_, changed) =
            parse_participant_change("2:39103592:34934263:reynaidia:None::1796976963.15")
                .unwrap()
                .unwrap();
        assert_eq!(changed.account.as_deref(), Some("reynaidia"));
        assert_eq!(changed.server_timestamp_millis, Some(1_796_976_963_150));
        assert_eq!(
            parse_rate_limit("5:2"),
            Ok((Duration::from_secs(5), Duration::from_secs(2)))
        );
        assert_eq!(parse_rate_limit("5"), Err(ClientError::Protocol));
        assert_eq!(
            parse_premium("premium:200:2000000000.75"),
            Ok(PremiumInfo {
                status: PremiumStatus::Payer,
                expires_at: Some(2_000_000_000)
            })
        );
        assert_eq!(
            parse_premium("premium:200:nope"),
            Err(ClientError::Protocol)
        );
    }

    #[tokio::test]
    async fn legacy_premium_modes_use_typed_room_and_pm_commands() {
        let room_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "inited",
                "premium:200:2000000000.75",
                "premium:210",
                "premium:777:0",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(room_peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        room.request_premium().await.unwrap();
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::Premium(PremiumInfo {
                status: PremiumStatus::Payer,
                expires_at: Some(2_000_000_000)
            })
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::Premium(PremiumInfo {
                status: PremiumStatus::GiftRecipient,
                expires_at: None
            })
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::Premium(PremiumInfo {
                status: PremiumStatus::Unknown(777),
                expires_at: None
            })
        ));
        room.set_background_mode(true).await.unwrap();
        room.set_recording_mode(true).await.unwrap();
        assert_eq!(
            &room_peer.lock().unwrap().sent[2..],
            ["getpremium:1\r\n", "msgbg:1\r\n", "msgmedia:1\r\n"]
        );

        let pm_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["OK", "premium:200:2000000000"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut pm = PmInbox::open_over(pm_peer.clone(), "test-token", "123")
            .await
            .unwrap();
        pm.request_premium().await.unwrap();
        assert!(matches!(
            pm.read_event().await.unwrap(),
            PmEvent::Premium(PremiumInfo {
                status: PremiumStatus::Payer,
                expires_at: Some(2_000_000_000)
            })
        ));
        pm.set_background_mode(true).await.unwrap();
        pm.set_recording_mode(true).await.unwrap();
        assert_eq!(
            pm_peer.lock().unwrap().sent,
            [
                "tlogin:test-token:2:123\0",
                "getpremium\r\n",
                "msgbg:1\r\n",
                "msgmedia:1\r\n"
            ]
        );
    }

    #[tokio::test]
    async fn ban_snapshots_keep_transport_fields_private_but_actionable() {
        let records = parse_ban_records(
            "unid-a:127.0.0.1:Alice:1000:moderator;ignored;unid-b:127.0.0.2:Bob:1001:owner",
        )
        .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].account, "Alice");
        assert_eq!(records[0].ip, "127.0.0.1");
        assert_eq!(records[0].moderation_id, "unid-a");
    }

    #[tokio::test]
    async fn newer_minimum_stops_before_credentials_are_sent() {
        let mut socket = MockRoomConnection {
            responses: ["v:16:17", "ok:owner:123:M:User:1000:127.0.0.1::0"]
                .map(str::to_owned)
                .into(),
            sent: Vec::new(),
            closed: false,
        };
        assert!(matches!(
            authenticate(&mut socket, "room", "user", "pass").await,
            Err(ClientError::Protocol)
        ));
        assert_eq!(socket.sent, ["v\0"]);
    }

    #[tokio::test]
    async fn login_checks_the_account_in_the_widget_ok_frame() {
        let peer = MockRoomConnection {
            responses: ["v:15:15", "ok:owner:123:M:other:1000:127.0.0.1::0"]
                .map(str::to_owned)
                .into(),
            sent: Vec::new(),
            closed: false,
        };
        assert!(matches!(
            RoomSession::login_over(peer, "room", "user", "pass").await,
            Err(ClientError::LoginDenied)
        ));
    }

    #[tokio::test]
    async fn every_chatango_login_denial_is_typed_as_authentication_failure() {
        for denial in ["denied", "DENIED", "DENIED_RELAY", "badlogin", "badalias"] {
            let peer = MockRoomConnection {
                responses: ["v:15:15", denial].into_iter().map(str::to_owned).collect(),
                sent: Vec::new(),
                closed: false,
            };
            assert!(matches!(
                RoomSession::login_over(peer, "room", "user", "pass").await,
                Err(ClientError::LoginDenied)
            ));
        }
    }

    #[tokio::test]
    async fn member_login_completes_before_room_initialization() {
        let mut socket = MockRoomConnection {
            responses: ["v:15:16", "ok:owner:123:M:User:1000:127.0.0.1::0"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let login = authenticate(&mut socket, "room", "user", "pass")
            .await
            .unwrap();
        assert_eq!(login.owner, "owner");
        assert_eq!(login.role, RoomRole::Member);
    }

    #[tokio::test]
    async fn joined_session_accepts_text_and_rejects_an_empty_message() {
        let peer = MockRoomConnection {
            responses: ["v:15:15", "ok:owner:123:M:User:1000:127.0.0.1::0", "inited"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(
            room.send("").await,
            Err(ClientError::Room(SendError::EmptyMessage))
        );
        assert_eq!(room.send("hello").await, Ok(()));
    }

    #[tokio::test]
    async fn reads_confirmed_websocket_message_with_colons_and_early_id() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:owner:123:M:User:1000:127.0.0.1::0",
                "inited",
                "u:tmp:stable",
                "b:1:user::123:unid:tmp::0::<n000/>hello:there",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        let message = room.read_message().await.unwrap();
        assert_eq!(message.body, "hello:there");
        assert_eq!(message.server_id, "stable");
        assert!(room.is_from_this_session(&message));
    }

    #[tokio::test]
    async fn joined_room_tracks_owner_and_hex_user_count() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:User:1000:127.0.0.1::0",
                "n:a",
                "inited",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(
            (room.name(), room.role(), room.user_count()),
            ("room", RoomRole::Owner, 10)
        );
    }

    #[tokio::test]
    async fn moderator_crud_uses_typed_masks_and_checks_edit_permission() {
        let owner_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:User:1000:127.0.0.1:alice,82368:0",
                "inited",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut owner = RoomSession::login_over(owner_peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(owner.add_moderator("Alice").await, Ok(()));
        assert_eq!(
            owner_peer.lock().unwrap().sent.last().unwrap(),
            "addmod:alice:82368\r\n"
        );
        let alice = owner.moderator("ALICE").unwrap();
        assert_eq!(alice.account, "alice");
        assert_eq!(alice.permissions, ModeratorPermissions::MODERATOR_DEFAULT);
        assert!(alice.can_broadcast());
        assert_eq!(
            owner
                .set_moderator_permission("alice", ModeratorPermission::EditRoom, true)
                .await,
            Ok(())
        );
        assert_eq!(
            owner_peer.lock().unwrap().sent.last().unwrap(),
            "updmod:alice:82400\r\n"
        );
        assert_eq!(
            owner
                .update_moderator("Alice", ModeratorPermissions::ADMINISTRATOR_DEFAULT)
                .await,
            Ok(())
        );
        assert_eq!(
            owner_peer.lock().unwrap().sent.last().unwrap(),
            "updmod:alice:1402876\r\n"
        );
        assert_eq!(owner.remove_moderator("Alice").await, Ok(()));
        assert_eq!(
            owner_peer.lock().unwrap().sent.last().unwrap(),
            "removemod:alice\r\n"
        );
        assert_eq!(
            owner
                .create_moderator("eve", ModeratorPermissions::from_bits_retain(1))
                .await,
            Err(ClientError::Protocol)
        );
        let invalid_edit_mods = ModeratorPermissions::from_bits_retain(
            ModeratorPermissions::MODERATOR_DEFAULT.bits()
                | ModeratorPermission::EditModerators.bit(),
        );
        let sent_before = owner_peer.lock().unwrap().sent.len();
        assert_eq!(
            owner.update_moderator("alice", invalid_edit_mods).await,
            Err(ClientError::InvalidModeratorPermissions {
                missing: [
                    ModeratorPermission::EditBannedContent,
                    ModeratorPermission::EditAutoModeration,
                    ModeratorPermission::BypassSendingLimitations,
                    ModeratorPermission::DisplayStaffBadge,
                    ModeratorPermission::UnbanAll,
                ]
                .into_iter()
                .collect(),
            })
        );
        assert_eq!(owner_peer.lock().unwrap().sent.len(), sent_before);

        let member_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["v:15:15", "ok:owner:123:M:User:1000:127.0.0.1::0", "inited"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut member = RoomSession::login_over(member_peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        let sent_before = member_peer.lock().unwrap().sent.len();
        assert_eq!(
            member.add_moderator("alice").await,
            Err(ClientError::DeliveryDenied)
        );
        assert_eq!(
            member.remove_moderator("alice").await,
            Err(ClientError::DeliveryDenied)
        );
        assert_eq!(member_peer.lock().unwrap().sent.len(), sent_before);

        let admin_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:owner:123:M:User:1000:127.0.0.1:user,2:0",
                "inited",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut admin = RoomSession::login_over(admin_peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(admin.role(), RoomRole::Moderator);
        assert_eq!(admin.remove_moderator("alice").await, Ok(()));
        assert_eq!(
            admin_peer.lock().unwrap().sent.last().unwrap(),
            "removemod:alice\r\n"
        );
    }

    #[tokio::test]
    async fn moderator_crud_rejections_are_typed_events() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:User:1000:127.0.0.1::0",
                "inited",
                "addmoderr:2",
                "updatemoderr:2:pr",
                "removemoderr",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::ModeratorChangeRejected {
                operation: ModeratorOperation::Create,
                code: Some(2),
                account: None
            }
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::ModeratorChangeRejected {
                operation: ModeratorOperation::Update,
                code: Some(2),
                account: Some(account)
            } if account == "pr"
        ));
        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::ModeratorChangeRejected {
                operation: ModeratorOperation::Delete,
                code: None,
                account: None
            }
        ));
    }

    #[tokio::test]
    async fn join_preserves_initial_history_as_typed_events() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:owner:123:M:User:1000:127.0.0.1::0",
                "i:1000:Alice::puid:unid:stable:127.0.0.1:0::old message",
                "inited",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();

        let RoomEvent::History(message) = room.read_event().await.unwrap() else {
            panic!("expected initial history")
        };
        assert_eq!(
            (
                message.sender.as_str(),
                message.server_id.as_str(),
                message.body.as_str()
            ),
            ("alice", "stable", "old message")
        );
    }

    #[tokio::test]
    async fn deleteall_is_a_typed_multi_message_event() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:owner:123:M:User:1000:127.0.0.1::0",
                "inited",
                "deleteall:first:second",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();

        assert!(matches!(
            room.read_event().await.unwrap(),
            RoomEvent::MessagesDeleted(ids) if ids == ["first", "second"]
        ));
    }

    #[tokio::test]
    async fn pm_inbox_reads_a_live_message_after_token_login() {
        let peer = MockRoomConnection {
            responses: [
                "time:1",
                "OK",
                "msgoff:alice:0:0:0:0:old",
                "msg:alice:0:0:0:0:<m v=\"1\">hello</m>",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut inbox = PmInbox::open_over(peer, "test-token", "123").await.unwrap();
        let pm = inbox.read_message().await.unwrap();
        assert_eq!((pm.sender.as_str(), pm.body.as_str()), ("alice", "hello"));
    }

    #[tokio::test]
    async fn contact_updates_match_the_widgets_state_and_force_guard() {
        for state in [
            PmContactState::Online,
            PmContactState::App,
            PmContactState::Offline,
        ] {
            for force in [false, true] {
                for timestamp in [0, 1_700_000_000] {
                    let mut contact = PmContact {
                        account: "alice".into(),
                        state: PmContactState::Offline,
                        idle_minutes: None,
                        last_active_at: Some(123),
                    };
                    let update = PmContact {
                        state,
                        last_active_at: Some(timestamp),
                        ..contact.clone()
                    };
                    let changed = state != PmContactState::Offline || force;
                    assert_eq!(contact.apply_status(&update, force), changed);
                    assert_eq!(
                        contact.last_active_at,
                        Some(if changed && timestamp > 0 {
                            timestamp
                        } else {
                            123
                        })
                    );
                }
            }
        }
        assert!(
            matches!(parse_contact_event("idleupdate:Alice:0").unwrap(), Some(PmEvent::IdleUpdate {account,active:false}) if account == "alice")
        );
    }

    #[tokio::test]
    async fn pm_contact_parser_accepts_the_fields_used_by_chatangos_tolerant_handler() {
        assert!(matches!(
            parse_contact_event("wladd:Agunq:offline:1700000000:ignored"),
            Ok(Some(PmEvent::ContactAdded(PmContact {
                account,
                state: PmContactState::Offline,
                idle_minutes: None,
                last_active_at: Some(1_700_000_000),
            }))) if account == "agunq"
        ));
        assert!(matches!(
            parse_contact_event("wldelete:Agunq:deleted:0"),
            Ok(Some(PmEvent::ContactRemoved { account })) if account == "agunq"
        ));
    }

    #[test]
    fn contact_timestamps_preserve_the_missing_marker_without_accepting_invalid_numbers() {
        for frame in [
            "wladd:alice:off:None",
            "wladd:alice:app:None",
            "status:alice:None:off",
            "wloffline:alice:None",
            "wlapp:alice:None",
        ] {
            let contact = match parse_contact_event(frame).unwrap().unwrap() {
                PmEvent::ContactAdded(contact) | PmEvent::ContactStatus(contact) => contact,
                _ => panic!("expected contact"),
            };
            assert_eq!(contact.last_active_at, None);
        }
        for value in [
            "",
            "invalid",
            "-1",
            "1.",
            ".5",
            "1.5.2",
            "18446744073709551616",
        ] {
            assert_eq!(
                parse_contact_last_active_at(value),
                Err(ClientError::Protocol)
            );
        }
        assert_eq!(parse_contact_last_active_at("0"), Ok(Some(0)));
        assert_eq!(
            parse_contact_last_active_at("1798253854.55"),
            Ok(Some(1798253854))
        );
    }

    #[test]
    fn offline_connect_converts_server_epoch_to_elapsed_minutes() {
        assert_eq!(offline_connect_age("1796793987", 1_796_801_187), Some(120));
        for value in ["0", "None", "", "-1", "invalid", "1796801188"] {
            assert_eq!(offline_connect_age(value, 1_796_801_187), None, "{value}");
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let frame = format!("connect:yr:{}:offline", now - 7_200);
        assert!(matches!(
            parse_account_lookup(&frame).unwrap(),
            Some(AccountLookup::Registered(Presence {
                state: PresenceState::Offline,
                last_active_minutes: Some(120),
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn pm_account_lookup_types_missing_invalid_and_app_states() {
        let cases = [
            (
                "connect:missing:0:nouser",
                AccountLookup::NotFound {
                    account: "missing".into(),
                },
            ),
            (
                "connect:somegroup:0:invalid",
                AccountLookup::Invalid {
                    account: "somegroup".into(),
                },
            ),
            (
                "connect:mobile:3:app",
                AccountLookup::Registered(Presence {
                    account: "mobile".into(),
                    state: PresenceState::App,
                    idle_minutes: None,
                    last_active_minutes: None,
                }),
            ),
        ];

        for (frame, expected) in cases {
            assert_eq!(parse_account_lookup(frame).unwrap(), Some(expected));
        }
        assert_eq!(
            parse_presence("presence:mobile:3:app").unwrap(),
            Some(Presence {
                account: "mobile".into(),
                state: PresenceState::App,
                idle_minutes: None,
                last_active_minutes: None,
            })
        );
    }

    #[tokio::test]
    async fn pm_text_uses_a_neutral_envelope_without_frame_injection() {
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["OK"].into_iter().map(str::to_owned).collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut inbox = PmInbox::open_over(peer.clone(), "test-token", "123")
            .await
            .unwrap();

        inbox.send_message("Alice", "one < two").await.unwrap();
        assert_eq!(
            peer.lock().unwrap().sent,
            [
                "tlogin:test-token:2:123\0",
                "msg:alice:<m v=\"1\">one &lt; two</m>\r\n"
            ]
        );
        inbox.send_message("alice", "line\nbreak").await.unwrap();
        assert_eq!(
            peer.lock().unwrap().sent.last().unwrap(),
            "msg:alice:<m v=\"1\"><P>line</P><P>break</P></m>\r\n"
        );
    }

    #[tokio::test]
    async fn room_delivery_rejections_keep_the_server_reason() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:user:123:M:user:1000:127.0.0.1::0",
                "inited",
                "show_fw",
                "show_tb:900",
                "tb:805",
                "show_nlp",
                "show_nlp_tb",
                "msglexceeded:2900",
                "limitexceeded",
                "commandlimited:1:bm:0:4",
                "proxybanned",
                "verificationrequired",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let mut room = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();

        assert!(matches!(
            room.read_event().await,
            Ok(RoomEvent::FloodWarning)
        ));
        assert!(
            matches!(room.read_event().await, Ok(RoomEvent::FloodRestricted { remaining }) if remaining == Duration::from_secs(900))
        );
        assert!(
            matches!(room.read_event().await, Ok(RoomEvent::FloodRestrictionRemaining { remaining }) if remaining == Duration::from_secs(805))
        );
        for reason in [
            DeliveryRejection::AutoModerationWarning,
            DeliveryRejection::AutoModerationBanned,
            DeliveryRejection::MessageTooLong,
            DeliveryRejection::SendingLimitExceeded,
            DeliveryRejection::CommandLimited,
            DeliveryRejection::ProxyBanned,
            DeliveryRejection::VerificationRequired,
        ] {
            assert!(matches!(
                room.read_event().await,
                Err(ClientError::DeliveryRejected(actual)) if actual == reason
            ));
        }
    }

    #[tokio::test]
    async fn authenticated_room_and_pm_keepalives_are_empty_crlf_text_commands() {
        let room_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["v:15:15", "ok:user:123:M:user:1000:127.0.0.1::0", "inited"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(room_peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        room.send_keepalive().await.unwrap();
        assert_eq!(room_peer.lock().unwrap().sent.last().unwrap(), "\r\n");

        let pm_peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["OK"].into_iter().map(str::to_owned).collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut inbox = PmInbox::open_over(pm_peer.clone(), "test-token", "123")
            .await
            .unwrap();
        inbox.send_keepalive().await.unwrap();
        assert_eq!(pm_peer.lock().unwrap().sent.last().unwrap(), "\r\n");
    }

    #[tokio::test]
    async fn moderator_commands_use_the_legacy_room_frames() {
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["v:15:15", "ok:user:123:M:user:1000:127.0.0.1::0", "inited"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        let target = ModerationTarget {
            account: "alice".into(),
            ip: "127.0.0.2".into(),
            moderation_id: "unid".into(),
        };
        let ban = BanRecord::new("alice", "127.0.0.2", "unid").unwrap();

        room.delete_message("message-id").await.unwrap();
        room.clear_user(&target).await.unwrap();
        room.ban_user(&target).await.unwrap();
        room.unban_user(&ban).await.unwrap();
        room.clear_all().await.unwrap();
        room.request_ban_list().await.unwrap();

        assert_eq!(
            peer.lock().unwrap().sent,
            [
                "v\0",
                "bauth:room::user:pass\0",
                "delmsg:message-id\r\n",
                "delallmsg:unid:127.0.0.2:alice\r\n",
                "block:unid:127.0.0.2:alice\r\n",
                "removeblock:unid:127.0.0.2:alice\r\n",
                "clearall\r\n",
                "blocklist:block::next:500\r\n",
            ]
        );
    }

    #[tokio::test]
    async fn reconnect_and_inspection_use_the_widget_handle() {
        for (input, expected) in [
            ("🦊", "xn--9s9h"),
            ("%F0%9F%A6%8A", "xn--9s9h"),
            ("-_-", "-_-"),
            ("ROOM_Name", "room_name"),
        ] {
            for handle in [input, expected] {
                let peer = Arc::new(Mutex::new(MockRoomConnection {
                    responses: ["v:15:15", "ok:owner:123:M:user:1000:127.0.0.1::0"]
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                    sent: Vec::new(),
                    closed: false,
                }));
                let observation = inspect_over(peer.clone(), handle, "user", "pass")
                    .await
                    .unwrap();
                assert_eq!(observation.room, expected);
                assert_eq!(
                    peer.lock().unwrap().sent,
                    ["v\0".to_string(), format!("bauth:{expected}::user:pass\0")]
                );
            }
        }
    }

    #[tokio::test]
    async fn member_cannot_submit_moderation_and_fields_cannot_inject_frames() {
        let peer = Arc::new(Mutex::new(MockRoomConnection {
            responses: ["v:15:15", "ok:owner:123:M:user:1000:127.0.0.1::0", "inited"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        }));
        let mut room = RoomSession::login_over(peer.clone(), "room", "user", "pass")
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        let target = ModerationTarget {
            account: "alice".into(),
            ip: "127.0.0.2".into(),
            moderation_id: "unid".into(),
        };

        assert_eq!(
            room.ban_user(&target).await,
            Err(ClientError::DeliveryDenied)
        );
        assert_eq!(room.clear_all().await, Err(ClientError::DeliveryDenied));
        assert_eq!(
            BanRecord::new("alice", "127.0.0.2\r\nclearall", "unid"),
            Err(ClientError::Protocol)
        );
        assert_eq!(
            peer.lock().unwrap().sent,
            ["v\0", "bauth:room::user:pass\0"]
        );
    }

    #[tokio::test]
    async fn joining_requires_the_end_of_initial_history() {
        let peer = MockRoomConnection {
            responses: [
                "v:15:15",
                "ok:owner:123:M:User:1000:127.0.0.1::0",
                "i:1000:Alice::puid:unid:stable:127.0.0.1:0::history",
                "denied",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            sent: Vec::new(),
            closed: false,
        };
        let login = RoomSession::login_over(peer, "room", "user", "pass")
            .await
            .unwrap();
        assert!(matches!(login.join().await, Err(ClientError::LoginDenied)));
    }

    #[tokio::test]
    async fn authenticated_observation_uses_the_named_room_handshake() {
        let socket = MockRoomConnection {
            responses: ["v:15:15", "ok:owner:123:M:User:1000:127.0.0.1:moda;modb:0"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            sent: Vec::new(),
            closed: false,
        };

        let observation = inspect_over(socket, "RoomName", "User", "pass")
            .await
            .unwrap();
        assert_eq!(observation.room, "roomname");
        assert_eq!(observation.title, "roomname");
        assert_eq!(observation.description, "None");
        assert_eq!(observation.owner, "owner");
        assert_eq!(observation.moderators, ["moda", "modb"]);
        assert_eq!(observation.role, RoomRole::Member);
    }
}
