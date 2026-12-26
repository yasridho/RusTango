//! Asynchronous room/PM sessions and public Chatango account metadata.
//!
//! Start with [`RoomSession`] for a room, [`PmInbox`] for private messages, or
//! [`premium_status`], [`message_style`] and [`user_profile`] for public metadata.
//! The application supplies a Tokio runtime with I/O and timers enabled. The
//! library owns protocol framing, socket progress and request correlation; it
//! does not choose rooms, credentials, message presentation or application policy.
//!
//! # Choose an operation
//!
//! | Need | Interface | Completion means |
//! | --- | --- | --- |
//! | Join a room | [`RoomSession::login`] then [`RoomSession::join`] | Authentication and initial room setup completed. |
//! | Send room text | [`RoomHandle::send`] | A matching server echo has a permanent message ID. |
//! | Send a PM | [`PmHandle::send_message`] | The socket write completed; there is no server delivery receipt. |
//! | Look up an account/presence over PM | [`PmHandle::lookup_account`], [`PmHandle::get_presence`] | A matching reply arrived. |
//! | Read public account information | [`premium_status`], [`message_style`], [`user_profile`], [`message_background`] | The expected HTTP representation was received and parsed. |
//! | Build resource URLs | [`profile_resources`], [`uploaded_image_urls`] | Local validation and path construction completed; nothing was fetched. |
//!
//! # Session ownership and event readers
//!
//! Each room and PM session has its own driver, keepalives, queues and pending
//! operations. A slow room does not serialize work in another room or in PM.
//! Clone a command handle for concurrent work and keep one event reader active.
//! [`SessionEvents`] is ordered and bounded; a full buffer closes that session
//! with [`ClientError::EventBufferOverflow`] instead of silently dropping events.
//! Dropping its event reader stops the session, even if handles still exist.
//!
//! ```no_run
//! use chatango::client::{ClientError, RoomEvent, RoomSession};
//!
//! async fn greet_room(name: &str, account: &str, password: &str) -> Result<(), ClientError> {
//!     let (room, mut events) = RoomSession::login(name, account, password)
//!         .await?.join().await?.split();
//!     let reader = tokio::spawn(async move {
//!         while let Ok(event) = events.read_event().await {
//!             if let RoomEvent::Premium(info) = event {
//!                 let _known_active_state = info.status.is_active();
//!             }
//!         }
//!     });
//!
//!     let result = room.send("Hello").await;
//!     room.close().await;
//!     let _ = reader.await;
//!     let confirmation = result?;
//!     let _permanent_message_id = confirmation.server_id;
//!     Ok(())
//! }
//! ```
//!
//! [`Delivery`] confirms the observed room message, not that anyone read it.
//! Confirmation matches the authenticated account and visible body before
//! correlating the server IDs. Identical text sent concurrently by another
//! connection of the same account cannot be distinguished. A written room send
//! without confirmation returns [`ClientError::DeliveryUnknown`] and is never
//! automatically resent. [`PmSubmission`] only confirms a completed local write.
//!
//! [`SessionOptions`] controls buffers, operation deadlines and keepalives.
//! Reconnect replaces a failed connection without replaying uncertain sends.
//! While [`ConnectionStatus::Reconnecting`], new commands fail as disconnected.
//! Caller-supplied [`RoomConnection`] transports disable automatic reconnect
//! because there is no replacement factory. Unsent cancelled work is discarded;
//! cancellation does not undo a write already made to the server.
//!
//! Room control requests such as [`RoomHandle::request_premium`] expose replies
//! through events after their write completes. PM lookup/contact methods await
//! correlated replies. [`PmHandle::request_presence`] also waits for the reply,
//! discarding the returned value; use [`PmHandle::get_presence`] to receive it.
//!
//! # Independent public HTTP reads
//!
//! Public reads require no socket, login or environment configuration. Handles
//! are trimmed and lowercased; invalid resource identifiers return
//! [`ClientError::Protocol`]. Reads share an HTTPS-only connection pool, up to
//! 16 concurrent requests, a ten-second deadline including capacity waiting and
//! body reading, at most three redirects and a 1 MiB response limit. Cancelling
//! a read releases its capacity. Session options do not change these HTTP limits.
//!
//! ```no_run
//! use chatango::client::{message_style, premium_status, ClientError};
//!
//! async fn inspect_account(account: &str) -> Result<(), ClientError> {
//!     let (premium, saved_style) = tokio::try_join!(
//!         premium_status(account), message_style(account),
//!     )?;
//!     let _known_active_state = premium.status.is_active(); // Option<bool>
//!     let _expiry_unix_seconds = premium.expires_at;
//!     // Explicit caller choice when no saved style file is available:
//!     let _style = saved_style.unwrap_or_default();
//!     Ok(())
//! }
//! ```
//!
//! [`PremiumInfo`] keeps classification separate from optional expiry.
//! [`MessageStyle`] describes saved preferences and never changes outgoing sends.
//! [`MessageBackground::recording_revision`] retains a raw revision/time value;
//! its persisted units are not assumed. Resource URLs locate data without proving
//! availability, account existence or entitlement. Profile text and markup are
//! user-controlled; use suitable escaping when presenting them in another format.
//!
//! # Handling errors
//!
//! - [`ClientError::Protocol`]: invalid arguments, unexpected framing or a payload
//!   that does not match its expected representation.
//! - [`ClientError::Transport`]: network/TLS/HTTP failures; `code` retains an HTTP
//!   status when available. Its display text omits detailed transport messages.
//! - [`ClientError::ResponseTooLarge`]: a public response exceeded the byte limit.
//! - [`ClientError::Timeout`]: an operation deadline elapsed; this alone does not
//!   prove that a PM or other side-effecting operation had no server effect.
//! - [`ClientError::DeliveryUnknown`]: a room message was written but unconfirmed;
//!   retrying it can duplicate the message.
//! - [`ClientError::Closed`], [`ClientError::Disconnected`] and
//!   [`ClientError::EventBufferOverflow`]: inspect session status, drain available
//!   events and decide whether the application should establish a new session.
//!
//! Fetch failures and malformed data are errors, not negative account or premium
//! results. Only [`message_style`] maps its documented missing-resource cases to
//! `None`. See individual functions for their errors and unavailable-data semantics.
mod protocol;
mod session;

#[doc(inline)]
pub use protocol::{
    language_pack, message_background, message_style, premium_expiration, premium_status,
    profile_resources, recording_url, uploaded_image_urls, user_profile, AccountLookup,
    AnnouncementSettings, BanRecord, ClientError, DeliveryRejection, LanguagePack,
    MessageBackground, MessageStyle, ModerationTarget, ModeratorActionRecord, ModeratorOperation,
    ModeratorPermission, ModeratorPermissions, ParticipantChangeKind, PmContact, PmContactState,
    PmEvent, PmSettings, PremiumInfo, PremiumStatus, Presence, PresenceState, ProfileLocation,
    ProfileResources, RoomAccessMode, RoomAnnouncement, RoomConnection, RoomEvent, RoomMetadata,
    RoomModerator, RoomObservation, RoomParticipant, RoomRole, RoomSettings, UploadedImageUrls,
    UserProfile, WidgetLanguage,
};
#[doc(inline)]
pub use session::{
    send_room_message, ConnectionStatus, Delivery, JoinedRoom, LoginSession, PmHandle, PmInbox,
    PmSubmission, ReconnectOptions, RoomHandle, RoomSession, RoomState, SessionEvents,
    SessionOptions,
};
