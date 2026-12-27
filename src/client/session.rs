//! Long-lived sessions: independent socket progress, bounded events and pending requests.

use super::protocol::{self, *};
use async_trait::async_trait;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, sleep_until, timeout, timeout_at, Instant};

/// In-memory equivalent of Chatango's session_id cookie for one account.
/// Clone this into the room and PM options that belong to that account.
/// Credentials and PM tokens are acquired separately.
#[derive(Clone)]
pub struct LoginSession {
    account: String,
    id: watch::Sender<String>,
}

impl std::fmt::Debug for LoginSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LoginSession([redacted])")
    }
}

impl LoginSession {
    /// Starts a fresh session with no server-assigned identifier.
    pub fn new(account: &str) -> Self {
        Self {
            account: account.to_ascii_lowercase(),
            id: watch::Sender::new(String::new()),
        }
    }

    /// Waits for a room or PM handshake to supply its identifier.
    pub async fn wait_for_id(&self) {
        let mut receiver = self.id.subscribe();
        let _ = receiver.wait_for(|value| !value.is_empty()).await;
    }

    pub(super) fn current(&self) -> String {
        self.id.borrow().clone()
    }

    pub(super) fn remember(&self, account: &str, id: &str) {
        if self.account.eq_ignore_ascii_case(account)
            && !id.is_empty()
            && id.len() <= 64
            && id.bytes().all(|c| c.is_ascii_digit())
        {
            self.id.send_replace(id.to_owned());
        }
    }
}

/// Buffer, deadline and reconnect settings shared by room and PM sessions.
///
/// Defaults are 512 buffered events, 128 queued commands, ten-second operation
/// deadlines, 90-second keepalives and reconnect delays from two to 30 seconds.
/// Capacities and durations must be positive, and the maximum reconnect delay
/// must be at least the initial delay. Invalid options return
/// [`ClientError::InvalidSessionOptions`] before a connection is started.
/// These settings do not change the [public HTTP limits](crate::client#independent-public-http-reads).
///
/// # Examples
///
/// ```
/// use chatango::client::SessionOptions;
/// use std::time::Duration;
///
/// let options = SessionOptions {
///     operation_timeout: Duration::from_secs(20),
///     reconnect: None, // Surface a connection failure instead of retrying it.
///     ..SessionOptions::default()
/// };
/// assert_eq!(options.event_capacity, 512);
/// ```
#[derive(Clone, Debug)]
pub struct SessionOptions {
    /// Share the server-issued session identifier across this account's connections.
    pub login_session: Option<LoginSession>,
    /// Maximum unread events. Overflow terminates the session; buffered events
    /// remain readable before the terminal error.
    pub event_capacity: usize,
    /// Capacity of the session command channel; callers wait within their deadline.
    pub command_capacity: usize,
    /// Includes queueing, writing and any required server response.
    pub operation_timeout: Duration,
    /// Interval between protocol keepalives while the session is connected.
    pub keepalive_interval: Duration,
    /// Retry policy for initial connection and later reconnection; `None` disables it.
    /// Caller-supplied transports disable it regardless of this value.
    pub reconnect: Option<ReconnectOptions>,
    /// Optional account presentation applied to outgoing text and room markup.
    pub message_style: Option<MessageStyle>,
}

/// Exponential reconnect delays, capped at [`Self::maximum_delay`].
///
/// Retries do not replay uncertain messages. Initial connections can keep
/// retrying until success or cancellation; the session operation timeout applies
/// to each connection attempt, not the entire retry sequence.
#[derive(Clone, Debug)]
pub struct ReconnectOptions {
    /// Positive delay before the first retry, doubled after subsequent failures.
    pub initial_delay: Duration,
    /// Upper bound on retry delays; must be at least the initial delay.
    pub maximum_delay: Duration,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            login_session: None,
            message_style: None,
            event_capacity: 512,
            command_capacity: 128,
            operation_timeout: Duration::from_secs(10),
            keepalive_interval: Duration::from_secs(90),
            reconnect: Some(ReconnectOptions {
                initial_delay: Duration::from_secs(2),
                maximum_delay: Duration::from_secs(30),
            }),
        }
    }
}

impl SessionOptions {
    fn session_for(&self, account: &str) -> Option<LoginSession> {
        self.login_session
            .as_ref()
            .filter(|session| session.account.eq_ignore_ascii_case(account))
            .cloned()
    }

    fn validate(&self) -> Result<(), ClientError> {
        let now = Instant::now();
        if self.event_capacity == 0
            || self.command_capacity == 0
            || self.event_capacity > tokio::sync::Semaphore::MAX_PERMITS
            || self.command_capacity > tokio::sync::Semaphore::MAX_PERMITS
            || self.operation_timeout.is_zero()
            || self.keepalive_interval.is_zero()
            || now.checked_add(self.operation_timeout).is_none()
            || now.checked_add(self.keepalive_interval).is_none()
            || self.reconnect.as_ref().is_some_and(|retry| {
                retry.initial_delay.is_zero()
                    || retry.maximum_delay < retry.initial_delay
                    || now.checked_add(retry.maximum_delay).is_none()
            })
        {
            return Err(ClientError::InvalidSessionOptions);
        }
        Ok(())
    }
}

/// Most recently observed lifecycle state of one room or PM session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionStatus {
    /// The session can accept commands.
    Connected,
    /// A replacement connection is being established; new commands fail as disconnected.
    Reconnecting {
        /// Zero while preparing to reconnect, then a one-based replacement attempt.
        attempt: u32,
        /// Failure that triggered replacement.
        cause: ClientError,
    },
    /// The session has stopped and will not reconnect.
    Closed {
        /// Terminal failure, or `None` for an ordinary requested shutdown.
        cause: Option<ClientError>,
    },
}

/// A room message observed with a permanent server identifier. This is not a read receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// Permanent server ID obtained from the matching room confirmation.
    pub server_id: String,
}

/// The PM socket accepted the write. Chatango supplies no positive PM delivery receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PmSubmission;

/// The most recently observed state of one room.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomState {
    /// Room handle used by this session.
    pub name: String,
    /// Authenticated account identity.
    pub account: String,
    /// Server-reported room owner.
    pub owner: String,
    /// This account's last observed room role.
    pub role: RoomRole,
    /// Last server-reported user count.
    pub user_count: usize,
    /// Last observed moderator records and permission masks.
    pub moderators: Vec<RoomModerator>,
    /// Last observed room settings.
    pub settings: RoomSettings,
}

impl RoomState {
    fn from_room(room: &protocol::JoinedRoom) -> Self {
        Self {
            name: room.name().to_owned(),
            account: room.session.username.clone(),
            owner: room.owner().to_owned(),
            role: room.role(),
            user_count: room.user_count(),
            moderators: room.moderator_records().collect(),
            settings: room.settings(),
        }
    }
}

/// One receiver owns the ordered event stream. Clone the command handle for concurrent work.
/// If the event buffer fills, this stream drains its buffered events and then returns
/// `EventBufferOverflow`; other sessions keep running.
pub struct SessionEvents<E> {
    receiver: mpsc::Receiver<E>,
    status: watch::Receiver<ConnectionStatus>,
}

impl<E> SessionEvents<E> {
    /// Waits for the next ordered event, draining available events before a
    /// terminal error. The terminal result can be [`ClientError::Closed`] or the
    /// session's recorded failure, including [`ClientError::EventBufferOverflow`].
    pub async fn read_event(&mut self) -> Result<E, ClientError> {
        loop {
            match self.receiver.try_recv() {
                Ok(event) => return Ok(event),
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(self.closed_error()),
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if matches!(*self.status.borrow(), ConnectionStatus::Closed { .. }) {
                // The driver can enqueue a final event and close between the
                // first try_recv and this status read.
                return self.receiver.try_recv().map_err(|_| self.closed_error());
            }
            tokio::select! {
                event = self.receiver.recv() => return event.ok_or_else(|| self.closed_error()),
                changed = self.status.changed() => {
                    if changed.is_err() { return self.receiver.try_recv().map_err(|_| self.closed_error()); }
                }
            }
        }
    }

    fn closed_error(&self) -> ClientError {
        match self.status.borrow().clone() {
            ConnectionStatus::Closed { cause: Some(error) } => error,
            _ => ClientError::Closed,
        }
    }

    /// Waits up to `wait` for one event. [`ClientError::Timeout`] leaves the
    /// session and buffered events available for a subsequent read.
    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<E, ClientError> {
        timeout(wait, self.read_event())
            .await
            .map_err(|_| ClientError::Timeout)?
    }

    /// Returns the latest lifecycle state without waiting for an event.
    pub fn status(&self) -> ConnectionStatus {
        self.status.borrow().clone()
    }

    /// Subscribes to lifecycle changes without taking ownership of the event stream.
    pub fn subscribe_status(&self) -> watch::Receiver<ConnectionStatus> {
        self.status.clone()
    }
}

struct Lifecycle {
    stop: watch::Sender<bool>,
    status: watch::Receiver<ConnectionStatus>,
    operation_timeout: Duration,
    message_style: Option<MessageStyle>,
}

impl Lifecycle {
    fn check_connected(&self) -> Result<(), ClientError> {
        match self.status.borrow().clone() {
            ConnectionStatus::Connected => Ok(()),
            ConnectionStatus::Reconnecting { .. } => Err(ClientError::Disconnected),
            ConnectionStatus::Closed { cause } => Err(cause.unwrap_or(ClientError::Closed)),
        }
    }

    async fn close(&self) {
        self.stop.send_replace(true);
        let mut status = self.status.clone();
        while !matches!(*status.borrow_and_update(), ConnectionStatus::Closed { .. }) {
            if status.changed().await.is_err() {
                break;
            }
        }
    }
}

/// Cloneable command handle for one room, paired with a single event reader.
///
/// Obtain it from [`JoinedRoom::handle`] or [`JoinedRoom::split`]. Keep the paired
/// reader active while sending commands. Sends are ordered within this room;
/// other sessions progress independently. Control methods complete after their
/// write, not after a server acknowledgement, unless explicitly documented.
#[derive(Clone)]
pub struct RoomHandle {
    commands: mpsc::Sender<RoomCommand>,
    state: watch::Receiver<RoomState>,
    lifecycle: Arc<Lifecycle>,
}

/// A joined room's handle and event reader, kept together for simple applications.
///
/// Use [`Self::split`] for concurrent sending and event handling, or clone
/// [`Self::handle`] before entering a read loop. Dropping the event-reader half
/// stops the session; cloning a handle does not create another connection.
pub struct JoinedRoom {
    handle: RoomHandle,
    events: SessionEvents<RoomEvent>,
}

/// Authenticated room state before initial history has finished.
pub struct RoomSession {
    inner: protocol::RoomSession,
    factory: Option<Arc<dyn RoomConnector>>,
    options: SessionOptions,
}

#[async_trait]
trait RoomConnector: Send + Sync {
    async fn login(&self) -> Result<protocol::RoomSession, ClientError>;
}

struct RoomCredentials {
    session: Option<LoginSession>,
    room: String,
    account: String,
    password: String,
}

#[async_trait]
impl RoomConnector for RoomCredentials {
    async fn login(&self) -> Result<protocol::RoomSession, ClientError> {
        let room = protocol::RoomSession::login(&self.room, &self.account, &self.password).await?;
        room.remember_session(self.session.as_ref());
        Ok(room)
    }
}

async fn connect_initial<T, F: std::future::Future<Output = Result<T, ClientError>>>(
    mut connect: impl FnMut() -> F,
    options: &SessionOptions,
) -> Result<T, ClientError> {
    let mut delay = options
        .reconnect
        .as_ref()
        .map_or(Duration::ZERO, |retry| retry.initial_delay);
    loop {
        match timeout(options.operation_timeout, connect())
            .await
            .map_err(|_| ClientError::Timeout)
            .and_then(|value| value)
        {
            Ok(value) => return Ok(value),
            Err(error) => {
                let Some(retry) = &options.reconnect else {
                    return Err(error);
                };
                if !can_reconnect(&error) {
                    return Err(error);
                }
                sleep(delay).await;
                delay = delay.saturating_mul(2).min(retry.maximum_delay);
            }
        }
    }
}

impl RoomSession {
    /// Authenticates one account in one caller-supplied room using default options.
    ///
    /// Requires a running Tokio runtime. With default reconnection enabled, initial
    /// transport failures are retried until success or cancellation; authentication
    /// rejection is returned. Use [`Self::login_with_options`] to disable retry, or
    /// wrap the future in a caller-selected deadline. Call [`Self::join`] next.
    pub async fn login(room: &str, account: &str, password: &str) -> Result<Self, ClientError> {
        Self::login_with_options(room, account, password, SessionOptions::default()).await
    }

    /// Authenticates with explicit buffer, timeout and retry settings.
    ///
    /// Returns [`ClientError::InvalidSessionOptions`] before networking if options
    /// are invalid. The operation deadline bounds each connection attempt; enabled
    /// reconnect can make the overall login wait longer. Credentials are retained
    /// by this session's connection factory for reconnect.
    pub async fn login_with_options(
        room: &str,
        account: &str,
        password: &str,
        options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        let factory: Arc<dyn RoomConnector> = Arc::new(RoomCredentials {
            session: options.session_for(account),
            room: crate::room::room_handle(room)?,
            account: account.to_owned(),
            password: password.to_owned(),
        });
        let inner = connect_initial(|| factory.login(), &options).await?;
        Ok(Self {
            inner,
            factory: Some(factory),
            options,
        })
    }

    /// A supplied transport receives the credentials. Automatic reconnection is disabled
    /// because there is no factory for replacing this caller-owned transport.
    pub async fn login_over(
        connection: impl RoomConnection + 'static,
        room: &str,
        account: &str,
        password: &str,
    ) -> Result<Self, ClientError> {
        Self::login_over_with_options(
            connection,
            room,
            account,
            password,
            SessionOptions::default(),
        )
        .await
    }

    /// Authenticates over a caller-supplied transport with explicit options.
    ///
    /// The transport receives credentials and must honor read/write deadlines.
    /// Reconnect is disabled even if enabled in `options`; the library has no
    /// factory to replace the supplied connection.
    pub async fn login_over_with_options(
        connection: impl RoomConnection + 'static,
        room: &str,
        account: &str,
        password: &str,
        mut options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        options.reconnect = None;
        let inner = timeout(
            options.operation_timeout,
            protocol::RoomSession::login_over(connection, room, account, password),
        )
        .await
        .map_err(|_| ClientError::Timeout)??;
        inner.remember_session(options.session_for(account).as_ref());
        Ok(Self {
            inner,
            factory: None,
            options,
        })
    }

    /// Consumes authenticated room state and finishes initial room setup.
    ///
    /// Returns a driven [`JoinedRoom`] with a command handle and bounded event
    /// reader. Connection failures during setup follow the configured reconnect
    /// policy. Keep its event reader active once the joined session is returned.
    pub async fn join(self) -> Result<JoinedRoom, ClientError> {
        let first = timeout(
            self.options.operation_timeout,
            self.inner
                .join_with_event_capacity(self.options.event_capacity),
        )
        .await
        .map_err(|_| ClientError::Timeout)
        .and_then(|value| value);
        let room = match first {
            Ok(room) => room,
            Err(error) => {
                let Some(factory) = &self.factory else {
                    return Err(error);
                };
                if self.options.reconnect.is_none() || !can_reconnect(&error) {
                    return Err(error);
                }
                connect_initial(
                    || async {
                        factory
                            .login()
                            .await?
                            .join_with_event_capacity(self.options.event_capacity)
                            .await
                    },
                    &self.options,
                )
                .await?
            }
        };
        Ok(start_room(room, self.factory, self.options))
    }

    /// Authenticates briefly to observe room access and moderation state.
    ///
    /// Closes the inspection socket without joining its history stream. This is
    /// an authenticated socket operation, distinct from [`Self::metadata`]'s
    /// credential-free HTTP title/description read.
    pub async fn inspect(
        room: &str,
        account: &str,
        password: &str,
    ) -> Result<RoomObservation, ClientError> {
        protocol::RoomSession::inspect(room, account, password).await
    }

    /// Reads public room title/description over HTTPS without joining the room.
    ///
    /// The room uses [the widget handle](crate::room::room_handle). Uses the [public HTTP limits](crate::client#independent-public-http-reads).
    /// Invalid handles or malformed/placeholder XML return [`ClientError::Protocol`];
    /// HTTP/network failures, deadlines and oversized bodies remain typed errors.
    pub async fn metadata(room: &str) -> Result<RoomMetadata, ClientError> {
        protocol::RoomSession::metadata(room).await
    }

    /// Closes this authenticated socket without joining or starting its event driver.
    pub async fn close(self) {
        self.inner.close().await;
    }
}

impl JoinedRoom {
    /// Clones this room's command handle without creating another connection.
    pub fn handle(&self) -> RoomHandle {
        self.handle.clone()
    }
    /// Consumes the wrapper into a cloneable handle and one ordered event reader.
    ///
    /// Keep the reader active independently of commands; dropping it stops the session.
    pub fn split(self) -> (RoomHandle, SessionEvents<RoomEvent>) {
        (self.handle, self.events)
    }
    /// Returns the last observed room snapshot; it does not request a server refresh.
    pub fn state(&self) -> RoomState {
        self.handle.state()
    }
    /// Returns the latest connection/reconnect/closed state.
    pub fn status(&self) -> ConnectionStatus {
        self.handle.status()
    }
    /// Receives the next room event. See [`SessionEvents::read_event`] for shutdown
    /// and overflow behavior.
    pub async fn read_event(&mut self) -> Result<RoomEvent, ClientError> {
        self.events.read_event().await
    }
    /// Receives one event within `wait`; a read timeout does not close the session.
    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<RoomEvent, ClientError> {
        self.events.read_event_timeout(wait).await
    }
    /// Sends plain text and awaits a permanent server confirmation.
    ///
    /// See [`RoomHandle::send`] for ordering, matching and uncertain-delivery behavior.
    pub async fn send(&self, message: &str) -> Result<Delivery, ClientError> {
        self.handle.send(message).await
    }
    /// Sends caller-supplied Chatango markup and awaits room confirmation.
    ///
    /// See [`RoomHandle::send_markup`]. This does not apply saved message styles.
    pub async fn send_markup(&self, message: &str) -> Result<Delivery, ClientError> {
        self.handle.send_markup(message).await
    }
    /// Stops the driver and closes the connection shared by all handle clones.
    pub async fn close(self) {
        self.handle.close().await;
    }
}

/// Commands that have no per-operation reply identifier retain their explicit
/// `request_*` form: the write completes here and the reply remains a typed event.
/// Room sends are different: they wait for a matching permanently identified echo.
impl RoomHandle {
    /// Returns the last observed snapshot without making a network request.
    pub fn state(&self) -> RoomState {
        self.state.borrow().clone()
    }
    /// Returns the latest lifecycle state without consuming an event.
    pub fn status(&self) -> ConnectionStatus {
        self.lifecycle.status.borrow().clone()
    }
    /// Requests shutdown and waits for the shared session driver to stop.
    ///
    /// All cloned handles refer to this same session and become unusable afterward.
    pub async fn close(&self) {
        self.lifecycle.close().await;
    }

    /// Sends are serialized within this room while confirmation is pending.
    /// Matching uses the authenticated account and visible text, then the server's
    /// provisional/permanent ID pair. It cannot distinguish an identical message
    /// concurrently posted by another connection of the same account.
    ///
    /// Text is escaped and the optional session presentation is applied. Keep the paired event reader
    /// active while this future waits. [`ClientError::DeliveryUnknown`] means the
    /// message was written but unconfirmed; it is not automatically resent.
    /// Queueing/pacing/confirmation share the session operation deadline.
    pub async fn send(&self, message: &str) -> Result<Delivery, ClientError> {
        self.send_inner(message, false).await
    }
    /// Sends complete caller-supplied Chatango room markup.
    ///
    /// Uses the ordering and confirmation semantics of [`Self::send`]. Protocol
    /// frame delimiters are encoded. A configured session presentation adds
    /// the name color and default font when needed, retaining explicit markup.
    /// It does not sanitize markup for use in another application's HTML.
    pub async fn send_markup(&self, message: &str) -> Result<Delivery, ClientError> {
        self.send_inner(message, true).await
    }

    async fn send_inner(&self, message: &str, markup: bool) -> Result<Delivery, ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        let (text, markup) = match &self.lifecycle.message_style {
            Some(style) => (style.room_markup(message, markup)?, true),
            None => (message.to_owned(), markup),
        };
        let command = RoomCommand::Send(PendingSend {
            text,
            markup,
            provisional_id: None,
            deadline,
            response,
        });
        timeout_at(deadline, self.commands.send(command))
            .await
            .map_err(|_| ClientError::Timeout)?
            .map_err(|_| ClientError::Closed)?;
        receiver.await.map_err(|_| ClientError::Closed)?
    }

    async fn execute(&self, action: RoomAction) -> Result<(), ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(RoomCommand::Action {
                action,
                deadline,
                response,
            }),
        )
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(|_| ClientError::Closed)?;
        receiver.await.map_err(|_| ClientError::Closed)?
    }

    /// Requests deletion of a permanent room message ID.
    ///
    /// Requires room authorization. Completion means the command write succeeded;
    /// observe [`RoomEvent::MessageDeleted`] for the corresponding server event.
    pub async fn delete_message(&self, id: &str) -> Result<(), ClientError> {
        self.execute(RoomAction::Delete(id.into())).await
    }
    /// Requests removal of messages addressed by the target's moderation evidence.
    ///
    /// Requires room authorization; completion is a command write, not deletion confirmation.
    pub async fn clear_user(&self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.execute(RoomAction::ClearUser(target.clone())).await
    }
    /// Requests a ban using server-supplied moderation evidence for the target.
    ///
    /// Requires room authorization. Observe ban events separately from write completion.
    pub async fn ban_user(&self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.execute(RoomAction::Ban(target.clone())).await
    }
    /// Requests removal of the ban identified by this server ban record.
    pub async fn unban_user(&self, record: &BanRecord) -> Result<(), ClientError> {
        self.execute(RoomAction::Unban(record.clone())).await
    }
    /// Requests clearing room messages, subject to the account's moderation permission.
    pub async fn clear_all(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::ClearAll).await
    }
    /// Creates a moderator with [`ModeratorPermissions::MODERATOR_DEFAULT`].
    ///
    /// Requires permission to edit moderators. Completion confirms the write only.
    pub async fn add_moderator(&self, account: &str) -> Result<(), ClientError> {
        self.create_moderator(account, ModeratorPermissions::MODERATOR_DEFAULT)
            .await
    }
    /// Creates a moderator with an explicitly selected, validated permission mask.
    ///
    /// Invalid permission dependencies return [`ClientError::InvalidModeratorPermissions`].
    pub async fn create_moderator(
        &self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::CreateModerator(account.into(), permissions))
            .await
    }
    /// Writes the complete permission mask for an existing moderator.
    ///
    /// The library validates mask dependencies before sending the command.
    pub async fn update_moderator(
        &self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::UpdateModerator(account.into(), permissions))
            .await
    }
    /// Changes one permission using Chatango's permission-dependency rules.
    ///
    /// Enabling or disabling a permission can change dependent bits as documented
    /// on [`ModeratorPermissions::set`].
    pub async fn set_moderator_permission(
        &self,
        account: &str,
        permission: ModeratorPermission,
        enabled: bool,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::SetModeratorPermission(
            account.into(),
            permission,
            enabled,
        ))
        .await
    }
    /// Requests removal of a moderator; requires permission to edit moderators.
    pub async fn remove_moderator(&self, account: &str) -> Result<(), ClientError> {
        self.execute(RoomAction::RemoveModerator(account.into()))
            .await
    }
    /// Writes a moderator-log page request. Consume `RoomEvent::ModeratorActions`.
    /// Requires SeeModeratorActions or ownership. Count must be 1 through 50.
    pub async fn request_moderator_actions(
        &self,
        previous: bool,
        offset: u64,
        count: u32,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::ModeratorActions(previous, offset, count))
            .await
    }
    /// Writes a ban-list request; results arrive as [`RoomEvent::BanList`].
    pub async fn request_ban_list(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::BanList).await
    }
    /// Writes a configured-word-list request; read [`RoomEvent::BannedWords`] for results.
    pub async fn request_banned_words(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::BannedWords).await
    }
    /// Writes a rate-limit query; server pacing information arrives in [`RoomEvent::RateLimit`].
    pub async fn request_rate_limit(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::RateLimit).await
    }
    /// Requests a fresh premium status for this session's authenticated account.
    ///
    /// Completes after writing Chatango's force-check request. Read
    /// [`RoomEvent::Premium`] for the [`PremiumInfo`] result. Use
    /// [`crate::client::premium_status`] for an independent public account lookup.
    pub async fn request_premium(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::Premium).await
    }
    /// Writes the session's `msgbg` preference, subject to server entitlement checks.
    ///
    /// This does not fetch or apply a [`MessageStyle`] or edit saved background metadata.
    pub async fn set_background_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(RoomAction::Background(enabled)).await
    }
    /// Writes Chatango's `msgmedia` session flag.
    ///
    /// This does not change [`MessageBackground::recording_revision`] or perform
    /// local audio/video recording.
    pub async fn set_recording_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(RoomAction::Recording(enabled)).await
    }
    /// Writes a participant-list request; consume [`RoomEvent::Participants`].
    pub async fn request_participants(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::Participants).await
    }
    /// Requests twenty older messages with a caller-selected correlation ID.
    ///
    /// Completion/throttling events carry that ID; individual history messages and
    /// exhaustion do not. Request one batch at a time and consume history events;
    /// this method's completion confirms only the command write.
    pub async fn request_history(&self, request_id: u32) -> Result<(), ClientError> {
        self.execute(RoomAction::History(request_id)).await
    }
    /// Writes an announcement-settings query; consume [`RoomEvent::AnnouncementSettings`].
    pub async fn request_announcement(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::Announcement).await
    }
}

enum RoomAction {
    Delete(String),
    ClearUser(ModerationTarget),
    Ban(ModerationTarget),
    Unban(BanRecord),
    ClearAll,
    CreateModerator(String, ModeratorPermissions),
    UpdateModerator(String, ModeratorPermissions),
    RemoveModerator(String),
    SetModeratorPermission(String, ModeratorPermission, bool),
    BanList,
    ModeratorActions(bool, u64, u32),
    BannedWords,
    RateLimit,
    Premium,
    Background(bool),
    Recording(bool),
    Participants,
    History(u32),
    Announcement,
}

impl RoomAction {
    async fn apply(self, room: &mut protocol::JoinedRoom) -> Result<(), ClientError> {
        match self {
            Self::Delete(id) => room.delete_message(&id).await,
            Self::ClearUser(target) => room.clear_user(&target).await,
            Self::Ban(target) => room.ban_user(&target).await,
            Self::Unban(record) => room.unban_user(&record).await,
            Self::ClearAll => room.clear_all().await,
            Self::CreateModerator(account, permissions) => {
                room.create_moderator(&account, permissions).await
            }
            Self::UpdateModerator(account, permissions) => {
                room.update_moderator(&account, permissions).await
            }
            Self::RemoveModerator(account) => room.remove_moderator(&account).await,
            Self::SetModeratorPermission(account, permission, enabled) => {
                room.set_moderator_permission(&account, permission, enabled)
                    .await
            }
            Self::BanList => room.request_ban_list().await,
            Self::ModeratorActions(previous, offset, count) => {
                room.request_moderator_actions(previous, offset, count)
                    .await
            }
            Self::BannedWords => room.request_banned_words().await,
            Self::RateLimit => room.request_rate_limit().await,
            Self::Premium => room.request_premium().await,
            Self::Background(enabled) => room.set_background_mode(enabled).await,
            Self::Recording(enabled) => room.set_recording_mode(enabled).await,
            Self::Participants => room.request_participants().await,
            Self::History(id) => room.request_history(id).await,
            Self::Announcement => room.request_announcement().await,
        }
    }
}

struct PendingSend {
    text: String,
    markup: bool,
    provisional_id: Option<String>,
    deadline: Instant,
    response: oneshot::Sender<Result<Delivery, ClientError>>,
}

impl PendingSend {
    fn observe(&mut self, event: &RoomEvent, room: &RoomState) -> Option<Delivery> {
        match event {
            RoomEvent::Message(message)
                if message.room == room.name
                    && message.sender.eq_ignore_ascii_case(&room.account)
                    && message.body
                        == if self.markup {
                            crate::visible_room_markup(&self.text)
                        } else {
                            crate::visible_room_markup(&crate::room::escape_text(&self.text))
                        } =>
            {
                if message.server_id.starts_with('~') {
                    self.provisional_id = Some(message.server_id.clone());
                    None
                } else {
                    Some(Delivery {
                        server_id: message.server_id.clone(),
                    })
                }
            }
            RoomEvent::MessageConfirmed(confirmation)
                if self.provisional_id.as_deref() == Some(&confirmation.provisional_id) =>
            {
                Some(Delivery {
                    server_id: confirmation.server_id.clone(),
                })
            }
            _ => None,
        }
    }
}

enum RoomCommand {
    Send(PendingSend),
    Action {
        action: RoomAction,
        deadline: Instant,
        response: oneshot::Sender<Result<(), ClientError>>,
    },
}

impl RoomCommand {
    fn fail(self, error: ClientError) {
        match self {
            Self::Send(pending) => {
                let _ = pending.response.send(Err(error));
            }
            Self::Action { response, .. } => {
                let _ = response.send(Err(error));
            }
        }
    }
}

fn start_room(
    room: protocol::JoinedRoom,
    factory: Option<Arc<dyn RoomConnector>>,
    options: SessionOptions,
) -> JoinedRoom {
    let (commands, receiver) = mpsc::channel(options.command_capacity);
    let (events, event_receiver) = mpsc::channel(options.event_capacity);
    let (state, state_receiver) = watch::channel(RoomState::from_room(&room));
    let (status, status_receiver) = watch::channel(ConnectionStatus::Connected);
    let (stop, stop_receiver) = watch::channel(false);
    let lifecycle = Arc::new(Lifecycle {
        stop,
        status: status_receiver.clone(),
        operation_timeout: options.operation_timeout,
        message_style: options.message_style.clone(),
    });
    let handle = RoomHandle {
        commands,
        state: state_receiver,
        lifecycle,
    };
    tokio::spawn(run_room(
        room,
        receiver,
        RoomDriverChannels {
            events,
            state,
            status,
            stop: stop_receiver,
        },
        factory,
        options,
    ));
    JoinedRoom {
        handle,
        events: SessionEvents {
            receiver: event_receiver,
            status: status_receiver,
        },
    }
}

fn publish<E>(events: &mpsc::Sender<E>, event: E) -> Result<(), ClientError> {
    reserve_event(events)?.send(event);
    Ok(())
}

fn reserve_event<E>(events: &mpsc::Sender<E>) -> Result<mpsc::Permit<'_, E>, ClientError> {
    events.try_reserve().map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => ClientError::EventBufferOverflow,
        mpsc::error::TrySendError::Closed(_) => ClientError::Closed,
    })
}

fn can_reconnect(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Disconnected
            | ClientError::Io
            | ClientError::Timeout
            | ClientError::DeliveryUnknown
            | ClientError::Transport { .. }
    )
}

struct RoomDriverChannels {
    events: mpsc::Sender<RoomEvent>,
    state: watch::Sender<RoomState>,
    status: watch::Sender<ConnectionStatus>,
    stop: watch::Receiver<bool>,
}

async fn run_room(
    mut room: protocol::JoinedRoom,
    mut commands: mpsc::Receiver<RoomCommand>,
    channels: RoomDriverChannels,
    factory: Option<Arc<dyn RoomConnector>>,
    options: SessionOptions,
) {
    let RoomDriverChannels {
        events,
        state,
        status,
        mut stop,
    } = channels;
    let mut queue: VecDeque<PendingSend> = VecDeque::new();
    let mut active: Option<PendingSend> = None;
    let mut interval = Duration::ZERO;
    let mut last_send: Option<Instant> = None;
    let mut cooldown_until = Instant::now();
    let mut flood_until = Instant::now();
    let mut keepalive_at = Instant::now() + options.keepalive_interval;
    let mut terminal = None;
    while let Some(event) = room.pending_events.pop_front() {
        if let Err(error) = publish(&events, event) {
            terminal = Some(error);
            break;
        }
    }
    // Pacing comes from the server, independently of bot initialization policy.
    let mut connection_error = room.request_rate_limit().await.err();
    'session: loop {
        if terminal.is_some() || *stop.borrow() || events.is_closed() {
            break;
        }
        if let Some(error) = connection_error.take() {
            if let Some(pending) = active.take() {
                let _ = pending.response.send(Err(ClientError::DeliveryUnknown));
            }
            for pending in queue.drain(..) {
                let _ = pending.response.send(Err(ClientError::Disconnected));
            }
            status.send_replace(ConnectionStatus::Reconnecting {
                attempt: 0,
                cause: error.clone(),
            });
            while let Ok(command) = commands.try_recv() {
                command.fail(ClientError::Disconnected);
            }
            let _ = timeout(options.operation_timeout, room.session.socket.close()).await;
            let (Some(factory), Some(retry)) = (&factory, &options.reconnect) else {
                terminal = Some(error);
                break;
            };
            if !can_reconnect(&error) {
                terminal = Some(error);
                break;
            }
            let mut cause = error;
            let mut delay = retry.initial_delay;
            let mut attempt = 0;
            loop {
                attempt += 1;
                status.send_replace(ConnectionStatus::Reconnecting {
                    attempt,
                    cause: cause.clone(),
                });
                tokio::select! {
                    biased;
                    _ = stop.changed() => break 'session,
                    _ = events.closed() => break 'session,
                    _ = sleep(delay) => {},
                }
                // Dropping this future on close also cancels a stalled authentication.
                let result = tokio::select! {
                    biased;
                    _ = stop.changed() => break 'session,
                    _ = events.closed() => break 'session,
                    result = timeout(options.operation_timeout, async { factory.login().await?.join_with_event_capacity(options.event_capacity).await }) => result.map_err(|_| ClientError::Timeout).and_then(|value| value),
                };
                match result {
                    Ok(mut next) => {
                        if let Err(error) = next.request_rate_limit().await {
                            cause = error;
                        } else {
                            room = next;
                            state.send_replace(RoomState::from_room(&room));
                            if let Err(error) = publish(&events, RoomEvent::Reconnected) {
                                terminal = Some(error);
                                break 'session;
                            }
                            interval = Duration::ZERO;
                            last_send = None;
                            cooldown_until = Instant::now();
                            flood_until = Instant::now();
                            keepalive_at = Instant::now() + options.keepalive_interval;
                            while let Ok(command) = commands.try_recv() {
                                command.fail(ClientError::Disconnected);
                            }
                            status.send_replace(ConnectionStatus::Connected);
                            break;
                        }
                    }
                    Err(error) => cause = error,
                }
                if !can_reconnect(&cause) {
                    terminal = Some(cause);
                    break 'session;
                }
                delay = delay.saturating_mul(2).min(retry.maximum_delay);
            }
        }
        let now = Instant::now();
        let send_at = cooldown_until
            .max(flood_until)
            .max(last_send.map_or(now, |sent| sent + interval));
        // Cancelled callers cannot leave unsent messages behind.
        queue.retain(|pending| !pending.response.is_closed());
        while queue.front().is_some_and(|pending| pending.deadline <= now) {
            let pending = queue.pop_front().unwrap();
            let _ = pending.response.send(Err(ClientError::Timeout));
        }
        if active
            .as_ref()
            .is_some_and(|pending| pending.deadline <= now)
        {
            connection_error = Some(ClientError::DeliveryUnknown);
            continue;
        }
        if active.is_none() && now >= send_at {
            if let Some(pending) = queue.pop_front() {
                // No pre-send history can acknowledge this send: drain it through
                // the event stream before accepting the command, not by discarding it.
                let result = timeout_at(pending.deadline, async {
                    if pending.markup {
                        room.send_markup(&pending.text).await
                    } else {
                        room.send(&pending.text).await
                    }
                })
                .await
                .map_err(|_| ClientError::DeliveryUnknown)
                .and_then(|value| value);
                match result {
                    Ok(()) => {
                        last_send = Some(Instant::now());
                        active = Some(pending);
                    }
                    Err(error) => {
                        let reconnect = can_reconnect(&error);
                        let _ = pending.response.send(Err(if reconnect {
                            ClientError::DeliveryUnknown
                        } else {
                            error.clone()
                        }));
                        if reconnect {
                            connection_error = Some(error);
                        }
                    }
                }
                continue;
            }
        }
        if now >= keepalive_at {
            connection_error = room.send_keepalive().await.err();
            keepalive_at = Instant::now() + options.keepalive_interval;
            if connection_error.is_some() {
                continue;
            }
        }
        let mut wake = keepalive_at;
        if let Some(pending) = &active {
            wake = wake.min(pending.deadline);
        }
        if let Some(pending) = queue.front() {
            wake = wake.min(pending.deadline);
            if active.is_none() {
                wake = wake.min(send_at);
            }
        }
        enum Input {
            Stop,
            Tick,
            Command(Option<RoomCommand>),
            Event(Result<Option<RoomEvent>, ClientError>),
        }
        let input = tokio::select! {
            _ = stop.changed() => Input::Stop,
            _ = events.closed() => Input::Stop,
            event = room.read_event_frame_from(None) => Input::Event(event),
            _ = sleep_until(wake) => Input::Tick,
            command = commands.recv() => Input::Command(command),
        };
        match input {
            Input::Stop | Input::Command(None) => break,
            Input::Tick => {}
            Input::Command(Some(RoomCommand::Send(pending))) => {
                if queue.len() >= options.command_capacity {
                    let _ = pending.response.send(Err(ClientError::QueueFull));
                } else {
                    queue.push_back(pending);
                }
            }
            Input::Command(Some(RoomCommand::Action {
                action,
                deadline,
                response,
            })) => {
                if response.is_closed() {
                    continue;
                }
                if deadline <= Instant::now() {
                    let _ = response.send(Err(ClientError::Timeout));
                    continue;
                }
                let result = timeout_at(deadline, action.apply(&mut room))
                    .await
                    .map_err(|_| ClientError::Timeout)
                    .and_then(|value| value);
                if let Err(error) = &result {
                    if can_reconnect(error) {
                        connection_error = Some(error.clone());
                    }
                }
                let _ = response.send(result);
            }
            Input::Event(Ok(None)) => {}
            Input::Event(Ok(Some(event))) => {
                let snapshot = RoomState::from_room(&room);
                state.send_replace(snapshot.clone());
                match &event {
                    RoomEvent::RateLimit {
                        interval: next,
                        remaining,
                    } => {
                        interval = *next;
                        cooldown_until = Instant::now() + *remaining;
                    }
                    RoomEvent::FloodRestricted { remaining }
                    | RoomEvent::FloodRestrictionRemaining { remaining } => {
                        flood_until = Instant::now() + *remaining;
                        if let Some(pending) = active.take() {
                            let _ = pending
                                .response
                                .send(Err(ClientError::RateLimited(*remaining)));
                        }
                    }
                    _ => {}
                }
                let delivery = active
                    .as_mut()
                    .and_then(|pending| pending.observe(&event, &snapshot));
                // An overflowing stream must not report a successful send while
                // silently losing the confirmation that established it.
                if let Err(error) = publish(&events, event) {
                    terminal = Some(error);
                    break;
                }
                if let Some(delivery) = delivery {
                    let _ = active.take().unwrap().response.send(Ok(delivery));
                }
            }
            Input::Event(Err(ClientError::Timeout)) => {}
            Input::Event(Err(ClientError::DeliveryRejected(reason))) => {
                if let Some(pending) = active.take() {
                    let _ = pending
                        .response
                        .send(Err(ClientError::DeliveryRejected(reason)));
                }
                if let Err(error) = publish(&events, RoomEvent::SendWarning(reason)) {
                    terminal = Some(error);
                    break;
                }
            }
            Input::Event(Err(ClientError::RateLimited(remaining))) => {
                cooldown_until = Instant::now() + remaining;
                if let Some(pending) = active.take() {
                    let _ = pending
                        .response
                        .send(Err(ClientError::RateLimited(remaining)));
                }
                if let Err(error) = publish(
                    &events,
                    RoomEvent::RateLimit {
                        interval,
                        remaining,
                    },
                ) {
                    terminal = Some(error);
                    break;
                }
            }
            Input::Event(Err(error)) => connection_error = Some(error),
        }
    }
    if let Some(pending) = active {
        let _ = pending.response.send(Err(ClientError::DeliveryUnknown));
    }
    for pending in queue {
        let _ = pending
            .response
            .send(Err(terminal.clone().unwrap_or(ClientError::Closed)));
    }
    while let Ok(command) = commands.try_recv() {
        command.fail(terminal.clone().unwrap_or(ClientError::Closed));
    }
    status.send_replace(ConnectionStatus::Closed { cause: terminal });
    let _ = timeout(options.operation_timeout, room.close()).await;
}

/// Cloneable command and lookup handle for one PM connection.
///
/// Keep the paired [`SessionEvents<PmEvent>`] reader active. Requests are matched
/// by reply family and account: same-key requests wait their turn, while queries
/// for other accounts can progress. A timed-out written query causes connection
/// replacement before the reply key is reused, preventing stale-response matches.
/// Sends return [`PmSubmission`], not a recipient delivery acknowledgement.
#[derive(Clone)]
pub struct PmHandle {
    commands: mpsc::Sender<PmCommand>,
    diagnostics: Arc<PmDiagnostics>,
    driver: tokio::task::AbortHandle,
    lifecycle: Arc<Lifecycle>,
}

/// A connected PM session's command handle and single event reader.
///
/// PM login is independent of rooms. Use [`Self::split`] to keep receiving events
/// while cloned handles send messages or await account/contact queries.
pub struct PmInbox {
    handle: PmHandle,
    events: SessionEvents<PmEvent>,
}

#[async_trait]
trait PmConnector: Send + Sync {
    async fn login(&self) -> Result<protocol::PmInbox, ClientError>;
}

struct PmCredentials {
    session: Option<LoginSession>,
    account: String,
    password: String,
}

#[async_trait]
impl PmConnector for PmCredentials {
    async fn login(&self) -> Result<protocol::PmInbox, ClientError> {
        protocol::PmInbox::login(&self.account, &self.password, self.session.clone()).await
    }
}

impl PmInbox {
    /// Connects directly to PM. No room name or room connection is required.
    pub async fn login(account: &str, password: &str) -> Result<Self, ClientError> {
        Self::login_with_options(account, password, SessionOptions::default()).await
    }

    /// Connects directly to PM with explicit buffer, deadline and retry settings.
    ///
    /// Initial transport failures can retry while reconnect is enabled. Credentials
    /// are retained for reconnect; no room is opened by this operation.
    pub async fn login_with_options(
        account: &str,
        password: &str,
        options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        let factory: Arc<dyn PmConnector> = Arc::new(PmCredentials {
            session: options.session_for(account),
            account: account.into(),
            password: password.into(),
        });
        let inbox = connect_initial(|| factory.login(), &options).await?;
        Ok(start_pm(inbox, Some(factory), options))
    }

    /// Uses a caller-supplied PM transport and token, without automatic reconnect.
    pub async fn login_over(
        connection: impl RoomConnection + 'static,
        token: &str,
        options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        let inbox = timeout(
            options.operation_timeout,
            protocol::PmInbox::open_with_session(connection, token, options.login_session.clone()),
        )
        .await
        .map_err(|_| ClientError::Timeout)??;
        Ok(start_pm(inbox, None, options))
    }

    /// Clones this PM session's command/query handle without opening another socket.
    pub fn handle(&self) -> PmHandle {
        self.handle.clone()
    }
    /// Consumes the wrapper into its handle and one ordered event reader.
    ///
    /// Keep the reader active while handles send or await correlated replies.
    pub fn split(self) -> (PmHandle, SessionEvents<PmEvent>) {
        (self.handle, self.events)
    }
    /// Returns the latest lifecycle state without consuming a PM event.
    pub fn status(&self) -> ConnectionStatus {
        self.handle.status()
    }
    /// Receives the next PM event; buffered events precede terminal failures.
    pub async fn read_event(&mut self) -> Result<PmEvent, ClientError> {
        self.events.read_event().await
    }
    /// Receives a PM event within `wait`; timeout leaves the session available.
    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<PmEvent, ClientError> {
        self.events.read_event_timeout(wait).await
    }
    /// Sends escaped text to a caller-supplied account.
    ///
    /// Returns after the write completes; see [`PmHandle::send_message`] for the
    /// absence of positive delivery acknowledgement.
    pub async fn send_message(
        &self,
        account: &str,
        message: &str,
    ) -> Result<PmSubmission, ClientError> {
        self.handle.send_message(account, message).await
    }
    /// Writes complete caller-supplied PM markup. See [`PmHandle::send_markup`].
    pub async fn send_markup(
        &self,
        account: &str,
        markup: &str,
    ) -> Result<PmSubmission, ClientError> {
        self.handle.send_markup(account, markup).await
    }
    /// Stops the PM driver and closes the connection shared by all handle clones.
    pub async fn close(self) {
        self.handle.close().await;
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum PmRequest {
    Lookup(String),
    Presence(String),
    Contacts,
    AddContact(String),
    RemoveContact(String),
}

enum PmReply {
    Submitted,
    Lookup(AccountLookup),
    Presence(Presence),
    Contacts(Vec<PmContact>),
    Contact(PmContact),
    Removed,
}

impl PmRequest {
    async fn write(&self, inbox: &mut protocol::PmInbox) -> Result<(), ClientError> {
        match self {
            Self::Lookup(account) => inbox.request_account_lookup(account).await,
            Self::Presence(account) => inbox.request_presence(account).await,
            Self::Contacts => inbox.request_contacts().await,
            Self::AddContact(account) => inbox.request_add_contact(account).await,
            Self::RemoveContact(account) => inbox.request_remove_contact(account).await,
        }
    }

    fn reply(event: &PmEvent) -> Option<(Self, PmReply)> {
        match event {
            PmEvent::AccountLookup(value) => Some((
                Self::Lookup(value.account().to_lowercase()),
                PmReply::Lookup(value.clone()),
            )),
            PmEvent::Presence(value) => Some((
                Self::Presence(value.account.to_lowercase()),
                PmReply::Presence(value.clone()),
            )),
            PmEvent::ContactList(value) => Some((Self::Contacts, PmReply::Contacts(value.clone()))),
            PmEvent::ContactAdded(value) => Some((
                Self::AddContact(value.account.to_lowercase()),
                PmReply::Contact(value.clone()),
            )),
            PmEvent::ContactRemoved { account } => Some((
                Self::RemoveContact(account.to_lowercase()),
                PmReply::Removed,
            )),
            _ => None,
        }
    }
}

struct PendingPmRequest {
    job: Option<PmJob>,
    request: PmRequest,
    deadline: Instant,
    response: oneshot::Sender<Result<PmReply, ClientError>>,
}

/// The PM contact list is initialized once and maintained by server events.
#[derive(Default)]
struct PmContactList {
    contacts: Option<Vec<PmContact>>,
}

impl PmContactList {
    fn snapshot(&self) -> Option<Vec<PmContact>> {
        self.contacts.clone()
    }

    fn observe(&mut self, event: &PmEvent) {
        if let PmEvent::ContactList(contacts) = event {
            self.contacts = Some(contacts.clone());
            return;
        }
        let Some(contacts) = self.contacts.as_mut() else {
            return;
        };
        match event {
            PmEvent::ContactAdded(contact) => {
                if let Some(existing) = contacts
                    .iter_mut()
                    .find(|value| value.account.eq_ignore_ascii_case(&contact.account))
                {
                    *existing = contact.clone();
                } else {
                    contacts.push(contact.clone());
                }
            }
            PmEvent::ContactRemoved { account } => {
                contacts.retain(|contact| !contact.account.eq_ignore_ascii_case(account))
            }
            PmEvent::ContactStatus(update) => {
                if let Some(contact) = contacts
                    .iter_mut()
                    .find(|value| value.account.eq_ignore_ascii_case(&update.account))
                {
                    if contact.state != update.state {
                        contact.idle_minutes = None;
                    }
                    contact.state = update.state;
                    if update.last_active_at.is_some_and(|timestamp| timestamp > 0) {
                        contact.last_active_at = update.last_active_at;
                    }
                }
            }
            PmEvent::IdleUpdate { account, active } => {
                if let Some(contact) = contacts.iter_mut().find(|value| {
                    value.account.eq_ignore_ascii_case(account)
                        && value.state == PmContactState::Online
                }) {
                    // The event says active/idle, not the number of idle minutes.
                    contact.idle_minutes = active.then_some(0);
                }
            }
            _ => {}
        }
    }
}

enum PmAction {
    InitializeLists,
    AutoIdle,
    Idle(bool),
    Disconnect(String),
    Send(String, String),
    SendMarkup(String, String),
    BlockList,
    Block(String),
    Unblock(String),
    Premium,
    Background(bool),
    Recording(bool),
}

enum PmCommand {
    Request(PendingPmRequest),
    Action {
        action: PmAction,
        deadline: Instant,
        response: oneshot::Sender<Result<(), ClientError>>,
    },
}

impl PmCommand {
    fn fail(self, error: ClientError) {
        match self {
            Self::Request(pending) => {
                let _ = pending.response.send(Err(error));
            }
            Self::Action { response, .. } => {
                let _ = response.send(Err(error));
            }
        }
    }
}

impl PmHandle {
    /// Whether the last accepted token login included the optional session field.
    /// Exposes only the frame shape for diagnostics.
    pub fn login_included_session_id(&self) -> bool {
        self.diagnostics.sent_session_id.load(Ordering::Acquire)
    }

    /// Static command family for a malformed PM frame, available after closure.
    /// No raw command, account or message is retained.
    pub fn protocol_failure_family(&self) -> Option<&'static str> {
        self.diagnostics.failure_family.get().copied()
    }

    /// One for the first socket, incremented before each replacement becomes
    /// connected. Each ordered Reconnected event advances the reader by one.
    pub fn connection_generation(&self) -> u64 {
        self.diagnostics.generation.load(Ordering::Acquire)
    }

    /// Shuts down, aborting stalled transport work after the supplied grace
    /// period. Waits for the driver to release its socket before returning.
    pub async fn close_with_timeout(&self, grace: Duration) {
        if timeout(grace, self.close()).await.is_err() {
            self.driver.abort();
            self.close().await;
        }
    }

    /// Returns this PM session's latest lifecycle state.
    /// Inspect the attempt and cause during retry. Log only a failure category
    /// and attempt number because transport errors may carry diagnostic text.
    pub fn status(&self) -> ConnectionStatus {
        self.lifecycle.status.borrow().clone()
    }
    /// Requests shutdown and waits for the shared PM driver to stop.
    pub async fn close(&self) {
        self.lifecycle.stop.send_replace(true);
        // Closed is visible before socket cleanup so consumers can drain errors.
        // The PM driver owns the only status sender until cleanup finishes.
        let mut status = self.lifecycle.status.clone();
        while status.changed().await.is_ok() {}
    }

    async fn request(&self, request: PmRequest) -> Result<PmReply, ClientError> {
        self.request_with_job(request, None).await
    }

    async fn request_with_job(
        &self,
        request: PmRequest,
        job: Option<PmJob>,
    ) -> Result<PmReply, ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(PmCommand::Request(PendingPmRequest {
                job,
                request,
                deadline,
                response,
            })),
        )
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(|_| ClientError::Closed)?;
        receiver.await.map_err(|_| ClientError::Closed)?
    }

    async fn execute(&self, action: PmAction) -> Result<(), ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(PmCommand::Action {
                action,
                deadline,
                response,
            }),
        )
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(|_| ClientError::Closed)?;
        receiver.await.map_err(|_| ClientError::Closed)?
    }

    /// Opens a chat using Chatango's conversation setup, writes one escaped
    /// message, then removes the conversation from this socket's recent list.
    /// The driver keeps reading for up to one second after writing. A socket
    /// warning during this window fails the relay and remains an event. These
    /// notices have no message ID. Silence confirms only a local write.
    pub async fn send_chat_message(
        &self,
        account: &str,
        message: &str,
    ) -> Result<PmSubmission, ClientError> {
        let account = protocol::normalized_handle(account)?;
        if message.is_empty() {
            return Err(ClientError::Protocol);
        }
        match self
            .request_with_job(
                PmRequest::Lookup(account),
                Some(PmJob::Send(message.into())),
            )
            .await?
        {
            PmReply::Submitted => Ok(PmSubmission),
            _ => Err(ClientError::Protocol),
        }
    }

    /// Looks up an account, then releases its conversation on the same socket.
    pub async fn lookup_and_disconnect(&self, account: &str) -> Result<AccountLookup, ClientError> {
        let account = protocol::normalized_handle(account)?;
        match self
            .request_with_job(PmRequest::Lookup(account), Some(PmJob::Lookup))
            .await?
        {
            PmReply::Lookup(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }

    /// Marks the authenticated account idle (true) or active (false).
    pub async fn set_idle(&self, idle: bool) -> Result<(), ClientError> {
        self.execute(PmAction::Idle(idle)).await
    }

    /// Requests contacts and socket settings once per authenticated connection.
    /// Calls share the initial contact request with [`Self::list_contacts`].
    /// Returns after the writes. Read [`PmEvent::Settings`] and
    /// [`PmEvent::ContactList`] for replies, in either order.
    pub async fn initialize_lists(&self) -> Result<(), ClientError> {
        self.execute(PmAction::InitializeLists).await
    }

    /// Enables Chatango's 60-second inactivity timer for this session. Incoming
    /// live messages, account queries and sends wake the account while connected.
    pub async fn enable_idle_reporting(&self) -> Result<(), ClientError> {
        self.execute(PmAction::AutoIdle).await
    }

    /// Removes a recent-chat subscription without closing the PM socket.
    pub async fn disconnect_chat(&self, account: &str) -> Result<(), ClientError> {
        self.execute(PmAction::Disconnect(protocol::normalized_handle(account)?))
            .await
    }

    /// Writes escaped plain text and returns [`PmSubmission`] after write completion.
    ///
    /// Chatango provides no positive PM delivery receipt. Success does not prove
    /// that the recipient received/read the message, and a write failure is not
    /// proof that the server received nothing. Any later server notices remain
    /// events. The paired event reader must stay active.
    pub async fn send_message(
        &self,
        account: &str,
        message: &str,
    ) -> Result<PmSubmission, ClientError> {
        if let Some(style) = &self.lifecycle.message_style {
            return self.send_markup(account, &style.pm_markup(message)?).await;
        }
        self.execute(PmAction::Send(account.into(), message.into()))
            .await?;
        Ok(PmSubmission)
    }
    /// Writes complete caller-supplied PM markup without adding a style.
    pub async fn send_markup(
        &self,
        account: &str,
        markup: &str,
    ) -> Result<PmSubmission, ClientError> {
        self.execute(PmAction::SendMarkup(account.into(), markup.into()))
            .await?;
        Ok(PmSubmission)
    }
    /// Requests this account's own block list. Read `PmEvent::BlockList`.
    pub async fn request_block_list(&self) -> Result<(), ClientError> {
        self.execute(PmAction::BlockList).await
    }
    /// Blocks a registered PM account. The updated list arrives as a block-list event.
    pub async fn block_account(&self, account: &str) -> Result<(), ClientError> {
        self.execute(PmAction::Block(account.into())).await
    }
    /// Unblocks a PM account. The server may acknowledge with `PmEvent::Unblocked`.
    pub async fn unblock_account(&self, account: &str) -> Result<(), ClientError> {
        self.execute(PmAction::Unblock(account.into())).await
    }
    /// Awaits a correlated presence reply and discards its returned value.
    ///
    /// Unlike room `request_*` writes, this waits for the reply. Use
    /// [`Self::get_presence`] to receive it directly; the event stream remains available.
    pub async fn request_presence(&self, account: &str) -> Result<(), ClientError> {
        self.get_presence(account).await.map(|_| ())
    }
    /// Writes a premium query for the connected account; consume [`PmEvent::Premium`].
    ///
    /// Write completion does not wait for that reply. Use
    /// [`crate::client::premium_status`] for a separate public HTTP lookup.
    pub async fn request_premium(&self) -> Result<(), ClientError> {
        self.execute(PmAction::Premium).await
    }
    /// Writes the PM `msgbg` preference, subject to server entitlement checks.
    pub async fn set_background_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(PmAction::Background(enabled)).await
    }
    /// Writes the PM `msgmedia` preference without performing local recording.
    pub async fn set_recording_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(PmAction::Recording(enabled)).await
    }
    /// Awaits the account-addressability result from Chatango's PM `connect` exchange.
    ///
    /// Returns [`AccountLookup`], retaining registered, not-found and invalid outcomes.
    /// Offline replies with a usable Unix-seconds value provide a reported
    /// last-active age in [`Presence::last_active_minutes`].
    /// This starts a protocol lookup on the authenticated PM connection; it is not
    /// an HTTP profile scrape or an instruction to send a private message.
    pub async fn lookup_account(&self, account: &str) -> Result<AccountLookup, ClientError> {
        match self
            .request(PmRequest::Lookup(account.to_lowercase()))
            .await?
        {
            PmReply::Lookup(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    /// Awaits presence for the requested account using the PM presence protocol.
    ///
    /// A timeout or unrecognized reply remains an error, not an offline result.
    /// Activity fields retain their documented units in [`Presence`].
    pub async fn get_presence(&self, account: &str) -> Result<Presence, ClientError> {
        match self
            .request(PmRequest::Presence(account.to_lowercase()))
            .await?
        {
            PmReply::Presence(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    /// Reads the PM friend list without adding or removing contacts.
    ///
    /// The first call on a connection requests Chatango's `wl` snapshot. Later
    /// calls use the state maintained by contact addition, removal, status and
    /// idle events, since Chatango may ignore repeated `wl` commands. Concurrent
    /// first reads share one snapshot request. Reconnection discards that state
    /// and the next read requests a new snapshot. Cached reads do not emit
    /// synthetic [`PmEvent::ContactList`] events. Idle minutes reflect the last
    /// server report; use [`Self::get_presence`] for a fresh account query.
    pub async fn list_contacts(&self) -> Result<Vec<PmContact>, ClientError> {
        match self.request(PmRequest::Contacts).await? {
            PmReply::Contacts(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    /// Adds an account to the authenticated account's PM friend list and awaits its reply.
    ///
    /// This changes server-side contact state; it is not a read-only presence lookup.
    pub async fn add_contact(&self, account: &str) -> Result<PmContact, ClientError> {
        match self
            .request(PmRequest::AddContact(account.to_lowercase()))
            .await?
        {
            PmReply::Contact(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    /// Removes an account from the PM friend list and awaits the matching reply.
    ///
    /// This changes server-side contact state and is not automatically retried on failure.
    pub async fn remove_contact(&self, account: &str) -> Result<(), ClientError> {
        match self
            .request(PmRequest::RemoveContact(account.to_lowercase()))
            .await?
        {
            PmReply::Removed => Ok(()),
            _ => Err(ClientError::Protocol),
        }
    }
}

fn start_pm(
    inbox: protocol::PmInbox,
    factory: Option<Arc<dyn PmConnector>>,
    options: SessionOptions,
) -> PmInbox {
    let (commands, receiver) = mpsc::channel(options.command_capacity);
    let (events, event_receiver) = mpsc::channel(options.event_capacity);
    let (status, status_receiver) = watch::channel(ConnectionStatus::Connected);
    let (stop, stop_receiver) = watch::channel(false);
    let lifecycle = Arc::new(Lifecycle {
        stop,
        status: status_receiver.clone(),
        operation_timeout: options.operation_timeout,
        message_style: options.message_style.clone(),
    });
    let diagnostics = Arc::new(PmDiagnostics {
        sent_session_id: AtomicBool::new(inbox.sent_session_id),
        failure_family: OnceLock::new(),
        generation: AtomicU64::new(1),
    });
    let driver = tokio::spawn(run_pm(
        inbox,
        receiver,
        events,
        PmDriverState {
            status,
            diagnostics: diagnostics.clone(),
        },
        stop_receiver,
        factory,
        options,
    ));
    let handle = PmHandle {
        diagnostics,
        driver: driver.abort_handle(),
        commands,
        lifecycle,
    };
    PmInbox {
        handle,
        events: SessionEvents {
            receiver: event_receiver,
            status: status_receiver,
        },
    }
}

struct PmDriverState {
    status: watch::Sender<ConnectionStatus>,
    diagnostics: Arc<PmDiagnostics>,
}

impl Drop for PmDriverState {
    fn drop(&mut self) {
        // Forced shutdown cancels the future before its normal cleanup path.
        self.status.send_if_modified(|status| {
            if matches!(status, ConnectionStatus::Closed { .. }) {
                return false;
            }
            *status = ConnectionStatus::Closed { cause: None };
            true
        });
    }
}

struct PmDiagnostics {
    sent_session_id: AtomicBool,
    generation: AtomicU64,
    failure_family: OnceLock<&'static str>,
}

fn pm_retry_delay(delay: Duration, sample: u8) -> Duration {
    // Spread repeated retries over the last fifth of each backoff window.
    delay - (delay / 5).saturating_mul(u32::from(sample)) / 255
}

mod conversations;
use conversations::{ConversationState, PmJob};

async fn run_pm(
    mut inbox: protocol::PmInbox,
    mut commands: mpsc::Receiver<PmCommand>,
    events: mpsc::Sender<PmEvent>,
    state: PmDriverState,
    mut stop: watch::Receiver<bool>,
    factory: Option<Arc<dyn PmConnector>>,
    options: SessionOptions,
) {
    let PmDriverState {
        status,
        diagnostics,
    } = &state;
    let mut queue: VecDeque<PendingPmRequest> = VecDeque::new();
    let mut active: HashMap<PmRequest, PendingPmRequest> = HashMap::new();
    let mut contact_list = PmContactList::default();
    let mut chats = ConversationState::default();
    let mut keepalive_at = Instant::now() + options.keepalive_interval;
    let mut terminal = None;
    let mut connection_error: Option<ClientError> = None;
    'session: loop {
        if *stop.borrow() || events.is_closed() {
            break;
        }
        if let Some(error) = connection_error.take() {
            contact_list = PmContactList::default();
            if error == ClientError::Timeout {
                chats
                    .release_jobs(&mut inbox, &active, options.operation_timeout)
                    .await;
            }
            chats.reset(&error);
            for (_, pending) in active.drain() {
                let _ = pending.response.send(Err(error.clone()));
            }
            for pending in queue.drain(..) {
                let _ = pending.response.send(Err(ClientError::Disconnected));
            }
            if let Some(family) = inbox.failure_family {
                let _ = diagnostics.failure_family.set(family);
            }
            let (Some(factory), Some(retry)) = (&factory, &options.reconnect) else {
                terminal = Some(error);
                break;
            };
            if !can_reconnect(&error) {
                terminal = Some(error);
                break;
            }
            status.send_replace(ConnectionStatus::Reconnecting {
                attempt: 0,
                cause: error.clone(),
            });
            while let Ok(command) = commands.try_recv() {
                command.fail(ClientError::Disconnected);
            }
            tokio::select! {
                _ = stop.changed() => break,
                _ = events.closed() => break,
                _ = timeout(options.operation_timeout, inbox.socket.close()) => {}
            }
            let mut cause = error;
            let mut delay = retry.initial_delay;
            let mut attempt = 0u32;
            loop {
                attempt = attempt.saturating_add(1);
                let wait = if delay == retry.initial_delay {
                    delay
                } else {
                    pm_retry_delay(delay, getrandom::u32().unwrap_or(255) as u8)
                        .max(retry.initial_delay)
                };
                status.send_replace(ConnectionStatus::Reconnecting {
                    attempt,
                    cause: cause.clone(),
                });
                tokio::select! {
                    biased;
                    _ = stop.changed() => break 'session,
                    _ = events.closed() => break 'session,
                    _ = sleep(wait) => {},
                }
                let result = tokio::select! {
                    biased;
                    _ = stop.changed() => break 'session,
                    _ = events.closed() => break 'session,
                    result = timeout(options.operation_timeout, factory.login()) => result.map_err(|_| ClientError::Timeout).and_then(|value| value),
                };
                match result {
                    Ok(next) => {
                        inbox = next;
                        while let Ok(command) = commands.try_recv() {
                            command.fail(ClientError::Disconnected);
                        }
                        let permit = match reserve_event(&events) {
                            Ok(permit) => permit,
                            Err(error) => {
                                terminal = Some(error);
                                break 'session;
                            }
                        };
                        diagnostics
                            .sent_session_id
                            .store(inbox.sent_session_id, Ordering::Release);
                        diagnostics.generation.fetch_add(1, Ordering::Release);
                        status.send_replace(ConnectionStatus::Connected);
                        permit.send(PmEvent::Reconnected);
                        keepalive_at = Instant::now() + options.keepalive_interval;
                        break;
                    }
                    Err(error) => cause = error,
                }
                if !can_reconnect(&cause) {
                    terminal = Some(cause);
                    break 'session;
                }
                delay = delay.saturating_mul(2).min(retry.maximum_delay);
            }
        }
        let now = Instant::now();
        queue.retain(|pending| !pending.response.is_closed());
        if let Some(opening) = chats.opening.as_ref() {
            if opening.close_at.is_some_and(|time| time <= now) {
                connection_error = chats.finish_written(&mut inbox, Ok(())).await.err();
                continue;
            }
            if opening.pending.deadline <= now {
                connection_error = Some(ClientError::Timeout);
                continue;
            }
        }
        if active.values().any(|pending| pending.deadline <= now) {
            // Without wire request IDs, an old reply must not satisfy a later
            // request for the same account/family. Replace the connection first.
            connection_error = Some(ClientError::Timeout);
            continue;
        }
        let mut waiting = VecDeque::new();
        while let Some(pending) = queue.pop_front() {
            if pending.deadline <= now {
                let _ = pending.response.send(Err(ClientError::Timeout));
                continue;
            }
            if pending.request == PmRequest::Contacts {
                if let Some(contacts) = contact_list.snapshot() {
                    let _ = pending.response.send(Ok(PmReply::Contacts(contacts)));
                    continue;
                }
            }
            if active.contains_key(&pending.request)
                || chats.busy(&pending)
                || pending.is_relay() && active.values().any(PendingPmRequest::is_relay)
            {
                waiting.push_back(pending);
            } else {
                let result = timeout_at(pending.deadline, async {
                    if matches!(
                        pending.request,
                        PmRequest::Lookup(_) | PmRequest::Presence(_)
                    ) {
                        chats.activity(&mut inbox).await?;
                    }
                    pending.request.write(&mut inbox).await
                })
                .await
                .map_err(|_| ClientError::Timeout)
                .and_then(|value| value);
                match result {
                    Ok(()) => {
                        active.insert(pending.request.clone(), pending);
                    }
                    Err(error) => {
                        if can_reconnect(&error) {
                            connection_error = Some(error.clone());
                        }
                        let _ = pending.response.send(Err(error));
                    }
                }
                if connection_error.is_some() {
                    break;
                }
            }
        }
        waiting.append(&mut queue);
        queue = waiting;
        if connection_error.is_some() {
            continue;
        }
        let idle_at = chats.next_idle(active.values().any(|request| request.job.is_some()));
        if idle_at.is_some_and(|time| time <= now) {
            connection_error = timeout(options.operation_timeout, inbox.set_idle(true))
                .await
                .unwrap_or(Err(ClientError::Timeout))
                .err();
            chats.set_idle(true);
            continue;
        }
        if now >= keepalive_at {
            let deadline = active
                .values()
                .map(|request| request.deadline)
                .fold(Instant::now() + options.operation_timeout, Instant::min);
            connection_error = tokio::select! {
                biased;
                _ = stop.changed() => break,
                _ = events.closed() => break,
                result = timeout_at(deadline, inbox.send_keepalive()) => {
                    result.unwrap_or(Err(ClientError::Timeout)).err()
                }
            };
            keepalive_at = Instant::now() + options.keepalive_interval;
            if connection_error.is_some() {
                continue;
            }
        }
        let wake = active
            .values()
            .map(|pending| pending.deadline)
            .chain(queue.iter().map(|pending| pending.deadline))
            .chain(
                chats
                    .opening
                    .as_ref()
                    .map(|chat| chat.close_at.unwrap_or(chat.pending.deadline)),
            )
            .chain(idle_at)
            .fold(keepalive_at, Instant::min);
        enum Input {
            Stop,
            Tick,
            Command(Option<PmCommand>),
            Event(Result<Option<PmEvent>, ClientError>),
        }
        let input = tokio::select! {
            _ = stop.changed() => Input::Stop,
            _ = events.closed() => Input::Stop,
            _ = sleep_until(wake) => Input::Tick,
            event = inbox.read_event_frame(None) => Input::Event(event),
            command = commands.recv() => Input::Command(command),
        };
        match input {
            Input::Stop | Input::Command(None) => break,
            Input::Tick => {}
            Input::Command(Some(PmCommand::Request(pending))) => {
                if queue.len() + active.len() + usize::from(chats.opening.is_some())
                    >= options.command_capacity
                {
                    let _ = pending.response.send(Err(ClientError::QueueFull));
                } else {
                    queue.push_back(pending);
                }
            }
            Input::Command(Some(PmCommand::Action {
                action,
                deadline,
                response,
            })) => {
                if response.is_closed() {
                    continue;
                }
                if deadline <= Instant::now() {
                    let _ = response.send(Err(ClientError::Timeout));
                    continue;
                }
                let result = timeout_at(deadline, async {
                    match action {
                        PmAction::InitializeLists => {
                            inbox.request_contacts().await?;
                            inbox.request_settings().await
                        }
                        PmAction::AutoIdle => {
                            chats.enable();
                            Ok(())
                        }
                        PmAction::Idle(idle) => {
                            inbox.set_idle(idle).await?;
                            chats.set_idle(idle);
                            Ok(())
                        }
                        PmAction::Disconnect(account) => {
                            if active.contains_key(&PmRequest::Lookup(account.clone()))
                                || chats.owns(&account)
                            {
                                return Err(ClientError::QueueFull);
                            }
                            chats.disconnect(&mut inbox, &account).await
                        }
                        PmAction::Send(account, message) => {
                            chats.activity(&mut inbox).await?;
                            inbox.send_message(&account, &message).await
                        }
                        PmAction::SendMarkup(account, markup) => {
                            chats.activity(&mut inbox).await?;
                            inbox.send_markup(&account, &markup).await
                        }
                        PmAction::BlockList => inbox.request_block_list().await,
                        PmAction::Block(account) => inbox.block_account(&account).await,
                        PmAction::Unblock(account) => inbox.unblock_account(&account).await,
                        PmAction::Premium => inbox.request_premium().await,
                        PmAction::Background(enabled) => inbox.set_background_mode(enabled).await,
                        PmAction::Recording(enabled) => inbox.set_recording_mode(enabled).await,
                    }
                })
                .await
                .map_err(|_| ClientError::Timeout)
                .and_then(|value| value);
                if let Err(error) = &result {
                    if can_reconnect(error) {
                        connection_error = Some(error.clone());
                    }
                }
                let _ = response.send(result);
            }
            Input::Event(Ok(None)) => {}
            Input::Event(Ok(Some(event))) => {
                contact_list.observe(&event);
                let reply = PmRequest::reply(&event)
                    .and_then(|(key, value)| active.remove(&key).map(|pending| (pending, value)));
                let result = timeout(
                    options.operation_timeout,
                    chats.observe(&event, &mut inbox, options.event_capacity),
                )
                .await
                .unwrap_or(Err(ClientError::Timeout));
                if let Err(error) = publish(&events, event) {
                    if let Some((pending, _)) = reply {
                        let _ = pending.response.send(Err(error.clone()));
                    }
                    terminal = Some(error);
                    break;
                }
                if let Err(error) = result {
                    connection_error = Some(error);
                    continue;
                }
                if let Some((pending, value)) = reply {
                    if pending.job.is_some() {
                        connection_error = chats.connected(&mut inbox, pending, value).await.err();
                    } else {
                        let _ = pending.response.send(Ok(value));
                    }
                }
                if chats.ready() && connection_error.is_none() {
                    connection_error = chats.submit(&mut inbox).await.err();
                }
            }
            Input::Event(Err(ClientError::Timeout)) => {}
            Input::Event(Err(ClientError::DeliveryRejected(reason))) => {
                connection_error = chats
                    .finish_written(&mut inbox, Err(ClientError::DeliveryRejected(reason)))
                    .await
                    .err();
                if let Err(error) = publish(&events, PmEvent::SendWarning(reason)) {
                    terminal = Some(error);
                    break;
                }
            }
            Input::Event(Err(error)) => connection_error = Some(error),
        }
    }
    let failure = terminal.clone().unwrap_or(ClientError::Closed);
    chats
        .release_jobs(&mut inbox, &active, options.operation_timeout)
        .await;
    chats.reset(&failure);
    status.send_replace(ConnectionStatus::Closed { cause: terminal });
    commands.close();
    for (_, pending) in active {
        let _ = pending.response.send(Err(failure.clone()));
    }
    for pending in queue {
        let _ = pending.response.send(Err(failure.clone()));
    }
    while let Ok(command) = commands.try_recv() {
        command.fail(failure.clone());
    }
    let _ = timeout(options.operation_timeout, inbox.close()).await;
}

/// Sends once, waits for a permanent room confirmation, then closes the session.
pub async fn send_room_message(
    room: &str,
    account: &str,
    password: &str,
    message: &str,
) -> Result<Delivery, ClientError> {
    let joined = RoomSession::login(room, account, password)
        .await?
        .join()
        .await?;
    let (handle, mut events) = joined.split();
    let result = {
        let sending = handle.send(message);
        tokio::pin!(sending);
        loop {
            tokio::select! {
                result = &mut sending => break result,
                event = events.read_event() => { if let Err(error) = event { break Err(error); } },
            }
        }
    };
    handle.close().await;
    result
}

#[cfg(test)]
mod tests;
