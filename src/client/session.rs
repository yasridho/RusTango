//! Long-lived sessions: independent socket progress, bounded events and pending requests.

use super::protocol::{self, *};
use async_trait::async_trait;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, sleep_until, timeout, timeout_at, Instant};

/// Options shared by room and PM sessions. All buffers are bounded.
#[derive(Clone, Debug)]
pub struct SessionOptions {
    pub event_capacity: usize,
    pub command_capacity: usize,
    /// Includes queueing, writing and any required server response.
    pub operation_timeout: Duration,
    pub keepalive_interval: Duration,
    pub reconnect: Option<ReconnectOptions>,
}

#[derive(Clone, Debug)]
pub struct ReconnectOptions {
    pub initial_delay: Duration,
    pub maximum_delay: Duration,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionStatus {
    Connected,
    Reconnecting { attempt: u32, cause: ClientError },
    Closed { cause: Option<ClientError> },
}

/// A room message observed with a permanent server identifier. This is not a read receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub server_id: String,
}

/// The PM socket accepted the write. Chatango supplies no positive PM delivery receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PmSubmission;

/// The most recently observed state of one room.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomState {
    pub name: String,
    pub account: String,
    pub owner: String,
    pub role: RoomRole,
    pub user_count: usize,
    pub moderators: Vec<RoomModerator>,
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
    pub async fn read_event(&mut self) -> Result<E, ClientError> {
        loop {
            match self.receiver.try_recv() {
                Ok(event) => return Ok(event),
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(self.closed_error()),
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if matches!(*self.status.borrow(), ConnectionStatus::Closed { .. }) {
                return Err(self.closed_error());
            }
            tokio::select! {
                event = self.receiver.recv() => return event.ok_or_else(|| self.closed_error()),
                changed = self.status.changed() => {
                    if changed.is_err() { return Err(self.closed_error()); }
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

    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<E, ClientError> {
        timeout(wait, self.read_event())
            .await
            .map_err(|_| ClientError::Timeout)?
    }

    pub fn status(&self) -> ConnectionStatus {
        self.status.borrow().clone()
    }

    pub fn subscribe_status(&self) -> watch::Receiver<ConnectionStatus> {
        self.status.clone()
    }
}

struct Lifecycle {
    stop: watch::Sender<bool>,
    status: watch::Receiver<ConnectionStatus>,
    operation_timeout: Duration,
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

#[derive(Clone)]
pub struct RoomHandle {
    commands: mpsc::Sender<RoomCommand>,
    state: watch::Receiver<RoomState>,
    lifecycle: Arc<Lifecycle>,
}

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
    room: String,
    account: String,
    password: String,
}

#[async_trait]
impl RoomConnector for RoomCredentials {
    async fn login(&self) -> Result<protocol::RoomSession, ClientError> {
        protocol::RoomSession::login(&self.room, &self.account, &self.password).await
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
    pub async fn login(room: &str, account: &str, password: &str) -> Result<Self, ClientError> {
        Self::login_with_options(room, account, password, SessionOptions::default()).await
    }

    pub async fn login_with_options(
        room: &str,
        account: &str,
        password: &str,
        options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        let factory: Arc<dyn RoomConnector> = Arc::new(RoomCredentials {
            room: room.to_owned(),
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
        Ok(Self {
            inner,
            factory: None,
            options,
        })
    }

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

    pub async fn inspect(
        room: &str,
        account: &str,
        password: &str,
    ) -> Result<RoomObservation, ClientError> {
        protocol::RoomSession::inspect(room, account, password).await
    }

    pub async fn metadata(room: &str) -> Result<RoomMetadata, ClientError> {
        protocol::RoomSession::metadata(room).await
    }

    pub async fn close(self) {
        self.inner.close().await;
    }
}

impl JoinedRoom {
    pub fn handle(&self) -> RoomHandle {
        self.handle.clone()
    }
    pub fn split(self) -> (RoomHandle, SessionEvents<RoomEvent>) {
        (self.handle, self.events)
    }
    pub fn state(&self) -> RoomState {
        self.handle.state()
    }
    pub fn status(&self) -> ConnectionStatus {
        self.handle.status()
    }
    pub async fn read_event(&mut self) -> Result<RoomEvent, ClientError> {
        self.events.read_event().await
    }
    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<RoomEvent, ClientError> {
        self.events.read_event_timeout(wait).await
    }
    pub async fn send(&self, message: &str) -> Result<Delivery, ClientError> {
        self.handle.send(message).await
    }
    pub async fn send_markup(&self, message: &str) -> Result<Delivery, ClientError> {
        self.handle.send_markup(message).await
    }
    pub async fn close(self) {
        self.handle.close().await;
    }
}

/// Commands that have no per-operation reply identifier retain their explicit
/// `request_*` form: the write completes here and the reply remains a typed event.
/// Room sends are different: they wait for a matching permanently identified echo.
impl RoomHandle {
    pub fn state(&self) -> RoomState {
        self.state.borrow().clone()
    }
    pub fn status(&self) -> ConnectionStatus {
        self.lifecycle.status.borrow().clone()
    }
    pub async fn close(&self) {
        self.lifecycle.close().await;
    }

    /// Sends are serialized within this room while confirmation is pending.
    /// Matching uses the authenticated account and visible text, then the server's
    /// provisional/permanent ID pair. It cannot distinguish an identical message
    /// concurrently posted by another connection of the same account.
    pub async fn send(&self, message: &str) -> Result<Delivery, ClientError> {
        self.send_inner(message, false).await
    }
    pub async fn send_markup(&self, message: &str) -> Result<Delivery, ClientError> {
        self.send_inner(message, true).await
    }

    async fn send_inner(&self, message: &str, markup: bool) -> Result<Delivery, ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        let command = RoomCommand::Send(PendingSend {
            text: message.to_owned(),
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

    pub async fn delete_message(&self, id: &str) -> Result<(), ClientError> {
        self.execute(RoomAction::Delete(id.into())).await
    }
    pub async fn clear_user(&self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.execute(RoomAction::ClearUser(target.clone())).await
    }
    pub async fn ban_user(&self, target: &ModerationTarget) -> Result<(), ClientError> {
        self.execute(RoomAction::Ban(target.clone())).await
    }
    pub async fn unban_user(&self, record: &BanRecord) -> Result<(), ClientError> {
        self.execute(RoomAction::Unban(record.clone())).await
    }
    pub async fn clear_all(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::ClearAll).await
    }
    pub async fn add_moderator(&self, account: &str) -> Result<(), ClientError> {
        self.create_moderator(account, ModeratorPermissions::MODERATOR_DEFAULT)
            .await
    }
    pub async fn create_moderator(
        &self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::CreateModerator(account.into(), permissions))
            .await
    }
    pub async fn update_moderator(
        &self,
        account: &str,
        permissions: ModeratorPermissions,
    ) -> Result<(), ClientError> {
        self.execute(RoomAction::UpdateModerator(account.into(), permissions))
            .await
    }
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
    pub async fn remove_moderator(&self, account: &str) -> Result<(), ClientError> {
        self.execute(RoomAction::RemoveModerator(account.into()))
            .await
    }
    pub async fn request_ban_list(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::BanList).await
    }
    pub async fn request_banned_words(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::BannedWords).await
    }
    pub async fn request_rate_limit(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::RateLimit).await
    }
    pub async fn request_premium(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::Premium).await
    }
    pub async fn set_background_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(RoomAction::Background(enabled)).await
    }
    pub async fn set_recording_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(RoomAction::Recording(enabled)).await
    }
    pub async fn request_participants(&self) -> Result<(), ClientError> {
        self.execute(RoomAction::Participants).await
    }
    pub async fn request_history(&self, request_id: u32) -> Result<(), ClientError> {
        self.execute(RoomAction::History(request_id)).await
    }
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
    events.try_send(event).map_err(|error| match error {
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

#[derive(Clone)]
pub struct PmHandle {
    commands: mpsc::Sender<PmCommand>,
    lifecycle: Arc<Lifecycle>,
}

pub struct PmInbox {
    handle: PmHandle,
    events: SessionEvents<PmEvent>,
}

#[async_trait]
trait PmConnector: Send + Sync {
    async fn login(&self) -> Result<protocol::PmInbox, ClientError>;
}

struct PmCredentials {
    account: String,
    password: String,
}

#[async_trait]
impl PmConnector for PmCredentials {
    async fn login(&self) -> Result<protocol::PmInbox, ClientError> {
        protocol::PmInbox::login(&self.account, &self.password).await
    }
}

impl PmInbox {
    /// Connects directly to PM. No room name or room connection is required.
    pub async fn login(account: &str, password: &str) -> Result<Self, ClientError> {
        Self::login_with_options(account, password, SessionOptions::default()).await
    }

    pub async fn login_with_options(
        account: &str,
        password: &str,
        options: SessionOptions,
    ) -> Result<Self, ClientError> {
        options.validate()?;
        let factory: Arc<dyn PmConnector> = Arc::new(PmCredentials {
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
            protocol::PmInbox::open_over(connection, token, ""),
        )
        .await
        .map_err(|_| ClientError::Timeout)??;
        Ok(start_pm(inbox, None, options))
    }

    pub fn handle(&self) -> PmHandle {
        self.handle.clone()
    }
    pub fn split(self) -> (PmHandle, SessionEvents<PmEvent>) {
        (self.handle, self.events)
    }
    pub fn status(&self) -> ConnectionStatus {
        self.handle.status()
    }
    pub async fn read_event(&mut self) -> Result<PmEvent, ClientError> {
        self.events.read_event().await
    }
    pub async fn read_event_timeout(&mut self, wait: Duration) -> Result<PmEvent, ClientError> {
        self.events.read_event_timeout(wait).await
    }
    pub async fn send_message(
        &self,
        account: &str,
        message: &str,
    ) -> Result<PmSubmission, ClientError> {
        self.handle.send_message(account, message).await
    }
    pub async fn send_markup(
        &self,
        account: &str,
        markup: &str,
    ) -> Result<PmSubmission, ClientError> {
        self.handle.send_markup(account, markup).await
    }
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
    request: PmRequest,
    deadline: Instant,
    response: oneshot::Sender<Result<PmReply, ClientError>>,
}

enum PmAction {
    Send(String, String),
    SendMarkup(String, String),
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
    pub fn status(&self) -> ConnectionStatus {
        self.lifecycle.status.borrow().clone()
    }
    pub async fn close(&self) {
        self.lifecycle.close().await;
    }

    async fn request(&self, request: PmRequest) -> Result<PmReply, ClientError> {
        self.lifecycle.check_connected()?;
        let deadline = Instant::now() + self.lifecycle.operation_timeout;
        let (response, receiver) = oneshot::channel();
        timeout_at(
            deadline,
            self.commands.send(PmCommand::Request(PendingPmRequest {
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

    /// Completes when the write succeeds; it does not wait for a nonexistent PM receipt.
    pub async fn send_message(
        &self,
        account: &str,
        message: &str,
    ) -> Result<PmSubmission, ClientError> {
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
    pub async fn request_presence(&self, account: &str) -> Result<(), ClientError> {
        self.get_presence(account).await.map(|_| ())
    }
    pub async fn request_premium(&self) -> Result<(), ClientError> {
        self.execute(PmAction::Premium).await
    }
    pub async fn set_background_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(PmAction::Background(enabled)).await
    }
    pub async fn set_recording_mode(&self, enabled: bool) -> Result<(), ClientError> {
        self.execute(PmAction::Recording(enabled)).await
    }
    pub async fn lookup_account(&self, account: &str) -> Result<AccountLookup, ClientError> {
        match self
            .request(PmRequest::Lookup(account.to_lowercase()))
            .await?
        {
            PmReply::Lookup(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    pub async fn get_presence(&self, account: &str) -> Result<Presence, ClientError> {
        match self
            .request(PmRequest::Presence(account.to_lowercase()))
            .await?
        {
            PmReply::Presence(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    pub async fn list_contacts(&self) -> Result<Vec<PmContact>, ClientError> {
        match self.request(PmRequest::Contacts).await? {
            PmReply::Contacts(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
    pub async fn add_contact(&self, account: &str) -> Result<PmContact, ClientError> {
        match self
            .request(PmRequest::AddContact(account.to_lowercase()))
            .await?
        {
            PmReply::Contact(value) => Ok(value),
            _ => Err(ClientError::Protocol),
        }
    }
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
    });
    let handle = PmHandle {
        commands,
        lifecycle,
    };
    tokio::spawn(run_pm(
        inbox,
        receiver,
        events,
        status,
        stop_receiver,
        factory,
        options,
    ));
    PmInbox {
        handle,
        events: SessionEvents {
            receiver: event_receiver,
            status: status_receiver,
        },
    }
}

async fn run_pm(
    mut inbox: protocol::PmInbox,
    mut commands: mpsc::Receiver<PmCommand>,
    events: mpsc::Sender<PmEvent>,
    status: watch::Sender<ConnectionStatus>,
    mut stop: watch::Receiver<bool>,
    factory: Option<Arc<dyn PmConnector>>,
    options: SessionOptions,
) {
    let mut queue: VecDeque<PendingPmRequest> = VecDeque::new();
    let mut active: HashMap<PmRequest, PendingPmRequest> = HashMap::new();
    let mut keepalive_at = Instant::now() + options.keepalive_interval;
    let mut terminal = None;
    let mut connection_error: Option<ClientError> = None;
    'session: loop {
        if *stop.borrow() || events.is_closed() {
            break;
        }
        if let Some(error) = connection_error.take() {
            for (_, pending) in active.drain() {
                let _ = pending.response.send(Err(error.clone()));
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
            let _ = timeout(options.operation_timeout, inbox.socket.close()).await;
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
                let result = tokio::select! {
                    biased;
                    _ = stop.changed() => break 'session,
                    _ = events.closed() => break 'session,
                    result = timeout(options.operation_timeout, factory.login()) => result.map_err(|_| ClientError::Timeout).and_then(|value| value),
                };
                match result {
                    Ok(next) => {
                        inbox = next;
                        if let Err(error) = publish(&events, PmEvent::Reconnected) {
                            terminal = Some(error);
                            break 'session;
                        }
                        while let Ok(command) = commands.try_recv() {
                            command.fail(ClientError::Disconnected);
                        }
                        status.send_replace(ConnectionStatus::Connected);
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
            } else if active.contains_key(&pending.request) {
                waiting.push_back(pending);
            } else {
                let result = timeout_at(pending.deadline, pending.request.write(&mut inbox))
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
        if now >= keepalive_at {
            connection_error = inbox.send_keepalive().await.err();
            keepalive_at = Instant::now() + options.keepalive_interval;
            if connection_error.is_some() {
                continue;
            }
        }
        let wake = active
            .values()
            .map(|pending| pending.deadline)
            .chain(queue.iter().map(|pending| pending.deadline))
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
                if queue.len() + active.len() >= options.command_capacity {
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
                        PmAction::Send(account, message) => {
                            inbox.send_message(&account, &message).await
                        }
                        PmAction::SendMarkup(account, markup) => {
                            inbox.send_markup(&account, &markup).await
                        }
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
                let reply = PmRequest::reply(&event)
                    .and_then(|(key, value)| active.remove(&key).map(|pending| (pending, value)));
                if let Err(error) = publish(&events, event) {
                    if let Some((pending, _)) = reply {
                        let _ = pending.response.send(Err(error.clone()));
                    }
                    terminal = Some(error);
                    break;
                }
                if let Some((pending, value)) = reply {
                    let _ = pending.response.send(Ok(value));
                }
            }
            Input::Event(Err(ClientError::Timeout)) => {}
            Input::Event(Err(ClientError::DeliveryRejected(reason))) => {
                if let Err(error) = publish(&events, PmEvent::SendWarning(reason)) {
                    terminal = Some(error);
                    break;
                }
            }
            Input::Event(Err(error)) => connection_error = Some(error),
        }
    }
    for (_, pending) in active {
        let _ = pending
            .response
            .send(Err(terminal.clone().unwrap_or(ClientError::Closed)));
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
