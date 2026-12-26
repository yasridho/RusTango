use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

struct ScriptedConnection {
    incoming: mpsc::UnboundedReceiver<Result<String, ClientError>>,
    stall_keepalive: bool,
    stall_close: bool,
    outgoing: mpsc::UnboundedSender<String>,
    closed: Arc<AtomicBool>,
}

struct Peer {
    frames: mpsc::UnboundedSender<Result<String, ClientError>>,
    writes: mpsc::UnboundedReceiver<String>,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl RoomConnection for ScriptedConnection {
    async fn send_text(&mut self, text: &str) -> Result<(), ClientError> {
        if self.stall_keepalive && text == "\r\n" {
            std::future::pending::<()>().await;
        }
        self.outgoing
            .send(text.into())
            .map_err(|_| ClientError::Disconnected)
    }
    async fn read_text(&mut self) -> Result<String, ClientError> {
        self.incoming
            .recv()
            .await
            .unwrap_or(Err(ClientError::Disconnected))
    }
    async fn read_text_timeout(&mut self, wait: Duration) -> Result<String, ClientError> {
        timeout(wait, self.read_text())
            .await
            .map_err(|_| ClientError::Timeout)?
    }
    async fn close(&mut self) {
        if self.stall_close {
            std::future::pending::<()>().await;
        }
        self.closed.store(true, Ordering::SeqCst);
    }
}

impl Peer {
    fn pair() -> (ScriptedConnection, Self) {
        let (frames, incoming) = mpsc::unbounded_channel();
        let (outgoing, writes) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicBool::new(false));
        (
            ScriptedConnection {
                incoming,
                stall_keepalive: false,
                stall_close: false,
                outgoing,
                closed: closed.clone(),
            },
            Self {
                frames,
                writes,
                closed,
            },
        )
    }
    fn emit(&self, text: &str) {
        self.frames.send(Ok(text.into())).unwrap();
    }
    fn disconnect(&self) {
        self.frames.send(Err(ClientError::Disconnected)).unwrap();
    }
    fn handshake(&self) {
        self.emit("v:15:15");
        self.emit("ok:user:123:M:user:1000:192.0.2.1::0");
        self.emit("inited");
    }
    async fn write(&mut self) -> String {
        timeout(Duration::from_secs(1), self.writes.recv())
            .await
            .expect("socket write should make progress")
            .expect("socket still exists")
    }
    async fn expect_prefix(&mut self, prefix: &str) -> String {
        let next = self.write().await;
        assert!(
            next.starts_with(prefix),
            "expected {prefix:?}, got {next:?}"
        );
        next
    }
    fn confirm(&self, text: &str, temporary: &str, permanent: &str) {
        self.emit(&format!(
            "b:1001:user::puid:unid:{temporary}:192.0.2.1:0::{text}"
        ));
        self.emit(&format!("u:{temporary}:{permanent}"));
    }
}

fn options() -> SessionOptions {
    SessionOptions {
        operation_timeout: Duration::from_secs(10),
        reconnect: None,
        ..SessionOptions::default()
    }
}

async fn room(options: SessionOptions) -> (JoinedRoom, Peer) {
    let (connection, mut peer) = Peer::pair();
    peer.handshake();
    let room =
        RoomSession::login_over_with_options(connection, "sample", "user", "password", options)
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
    peer.expect_prefix("v\0").await;
    peer.expect_prefix("bauth:").await;
    peer.expect_prefix("getratelimit\r\n").await;
    (room, peer)
}

async fn pm(options: SessionOptions) -> (PmInbox, Peer) {
    let (connection, mut peer) = Peer::pair();
    peer.emit("OK");
    let inbox = PmInbox::login_over(connection, "test-token", options)
        .await
        .unwrap();
    assert_eq!(peer.write().await, "tlogin:test-token:2\0");
    (inbox, peer)
}

async fn settle() {
    for _ in 0..12 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn pm_block_commands_and_reply_variants_are_typed() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    handle.block_account("Pr").await.unwrap();
    assert_eq!(peer.write().await, "block:pr:pr:S\r\n");
    peer.emit("block_list:pr");
    assert!(
        matches!(inbox.read_event().await.unwrap(), PmEvent::BlockList(accounts) if accounts == ["pr"])
    );
    handle.request_block_list().await.unwrap();
    assert_eq!(peer.write().await, "getblock\r\n");
    peer.emit("blocklist:pr:yr");
    assert!(
        matches!(inbox.read_event().await.unwrap(), PmEvent::BlockList(accounts) if accounts == ["pr", "yr"])
    );
    handle.unblock_account("pr").await.unwrap();
    assert_eq!(peer.write().await, "unblock:pr\r\n");
    peer.emit("unblocked:pr");
    assert!(
        matches!(inbox.read_event().await.unwrap(), PmEvent::Unblocked { account } if account == "pr")
    );
    inbox.close().await;
}

#[tokio::test]
async fn session_style_applies_to_room_and_pm_wire_sends() {
    let style = MessageStyle {
        name_color: "8e8c8f".into(),
        text_color: "d4d5d7".into(),
        font_family: "2".into(),
        ..MessageStyle::default()
    };
    let (room, mut peer) = room(SessionOptions {
        message_style: Some(style.clone()),
        ..options()
    })
    .await;
    let handle = room.handle();
    let send = tokio::spawn(async move { handle.send_markup("<f xd4d5d7=\"2\">hello").await });
    let frame = peer.expect_prefix("bm:").await;
    assert!(
        frame.ends_with(":<n8e8c8f/><f xd4d5d7=\"2\">hello\r\n"),
        "{frame}"
    );
    peer.confirm("hello", "temporary", "permanent");
    assert!(send.await.unwrap().is_ok());
    room.close().await;
    let (inbox, mut peer) = pm(SessionOptions {
        message_style: Some(style),
        ..options()
    })
    .await;
    inbox.handle().send_message("alice", "hello").await.unwrap();
    assert_eq!(
        peer.write().await,
        "msg:alice:<n8e8c8f/><m v=\"1\"><g x11sd4d5d7=\"2\">hello</g></m>\r\n"
    );
    inbox.close().await;
}

#[tokio::test]
async fn delegated_moderator_mask_can_submit_changes_without_ownership() {
    let (connection, mut peer) = Peer::pair();
    peer.emit("v:15:15");
    peer.emit("ok:owner:123:M:bot:1000:192.0.2.1:bot,387066;alice,387066:0");
    peer.emit("inited");
    let room =
        RoomSession::login_over_with_options(connection, "sample", "bot", "password", options())
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
    peer.expect_prefix("v\0").await;
    peer.expect_prefix("bauth:").await;
    peer.expect_prefix("getratelimit\r\n").await;
    assert_eq!(room.state().role, RoomRole::Moderator);
    let handle = room.handle();
    handle
        .create_moderator("pr", ModeratorPermissions::MODERATOR_DEFAULT)
        .await
        .unwrap();
    assert_eq!(peer.write().await, "addmod:pr:82368\r\n");
    // Preserve the existing server mask without injecting the UnbanAll bit.
    handle
        .update_moderator("alice", ModeratorPermissions::from_bits_retain(387070))
        .await
        .unwrap();
    assert_eq!(peer.write().await, "updmod:alice:387070\r\n");
    room.close().await;
}

#[tokio::test]
async fn moderator_actions_page_preserves_payloads_with_internal_commas() {
    let (mut room, mut peer) = room(options()).await;
    room.handle()
        .request_moderator_actions(true, 0, 50)
        .await
        .unwrap();
    assert_eq!(peer.write().await, "getmodactions:prev:0:50\r\n");
    peer.emit("modactions:7151984,emod,yr,192.0.2.1,kazu,1797501063,[82368,65984];7152297,rmod,yr,192.0.2.1,rno,1797578397,");
    let RoomEvent::ModeratorActions(actions) = room.read_event().await.unwrap() else {
        panic!("expected actions page");
    };
    assert_eq!(actions.len(), 2);
    assert_eq!(actions[0].extra, "[82368,65984]");
    assert_eq!(actions[0].timestamp, 1797501063);
    assert!(actions[1].extra.is_empty());
    room.close().await;
}

#[tokio::test]
async fn confirmation_wait_does_not_block_incoming_events_or_other_room_commands() {
    let (mut room, mut peer) = room(options()).await;
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("hello").await });
    peer.expect_prefix("bm:").await;
    peer.emit("b:1001:alice::puid:unid:other:192.0.2.2:0::incoming");
    assert!(
        matches!(room.read_event().await, Ok(RoomEvent::Message(message)) if message.body == "incoming")
    );
    room.handle().request_participants().await.unwrap();
    peer.expect_prefix("gparticipants").await;
    peer.emit("b:1001:user::puid:unid:mine:192.0.2.1:0::hello");
    assert!(matches!(room.read_event().await, Ok(RoomEvent::Message(_))));
    assert!(
        !sending.is_finished(),
        "the provisional message is not permanent confirmation"
    );
    peer.emit("u:mine:permanent");
    assert_eq!(sending.await.unwrap().unwrap().server_id, "permanent");
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::MessageConfirmed(_))
    ));
    room.close().await;
    assert!(peer.closed.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn silent_room_drop_becomes_unknown_without_blocking_other_rooms_or_pm() {
    let (first, mut first_peer) = room(options()).await;
    let (second, mut second_peer) = room(options()).await;
    let (pm, mut pm_peer) = pm(options()).await;
    let first_handle = first.handle();
    let stalled = tokio::spawn(async move { first_handle.send("silently dropped").await });
    first_peer.expect_prefix("bm:").await;
    let second_handle = second.handle();
    let delivered = tokio::spawn(async move { second_handle.send("other room").await });
    second_peer.expect_prefix("bm:").await;
    second_peer.confirm("other room", "temp", "final");
    assert_eq!(delivered.await.unwrap().unwrap().server_id, "final");
    assert_eq!(
        pm.send_message("alice", "private").await.unwrap(),
        PmSubmission
    );
    pm_peer.expect_prefix("msg:alice:").await;
    assert!(!stalled.is_finished());
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(stalled.await.unwrap(), Err(ClientError::DeliveryUnknown));
    while let Ok(write) = first_peer.writes.try_recv() {
        assert!(!write.starts_with("bm:"), "never resend an unknown message");
    }
    first.close().await;
    second.close().await;
    pm.close().await;
}

#[tokio::test]
async fn a_flood_warning_is_an_event_and_does_not_fabricate_a_rejection() {
    let (mut room, mut peer) = room(options()).await;
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("hello").await });
    peer.expect_prefix("bm:").await;
    peer.emit("show_fw");
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::FloodWarning)
    ));
    assert!(!sending.is_finished());
    peer.confirm("hello", "temp", "final");
    assert!(sending.await.unwrap().is_ok());
    room.close().await;
}

#[tokio::test(start_paused = true)]
async fn flood_restriction_timers_pause_sends_while_other_work_continues() {
    let (mut room, mut peer) = room(SessionOptions {
        operation_timeout: Duration::from_secs(1_000),
        ..options()
    })
    .await;
    let handle = room.handle();
    let first = tokio::spawn(async move { handle.send("first").await });
    peer.expect_prefix("bm:").await;
    peer.emit("show_tb:900");
    assert!(
        matches!(room.read_event().await, Ok(RoomEvent::FloodRestricted { remaining }) if remaining == Duration::from_secs(900))
    );
    assert_eq!(
        first.await.unwrap(),
        Err(ClientError::RateLimited(Duration::from_secs(900)))
    );
    let handle = room.handle();
    let waiting = tokio::spawn(async move { handle.send("after restriction").await });
    peer.emit("tb:805");
    assert!(
        matches!(room.read_event().await, Ok(RoomEvent::FloodRestrictionRemaining { remaining }) if remaining == Duration::from_secs(805))
    );
    room.handle().request_participants().await.unwrap();
    peer.expect_prefix("gparticipants").await;
    tokio::time::advance(Duration::from_secs(804)).await;
    settle().await;
    while let Ok(write) = peer.writes.try_recv() {
        assert!(!write.starts_with("bm:"));
    }
    assert!(!waiting.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    let mut sent = false;
    while let Ok(write) = peer.writes.try_recv() {
        if write.starts_with("bm:") {
            sent = true;
        }
    }
    assert!(sent, "resume at the remaining restriction timer");
    peer.confirm("after restriction", "after", "final");
    assert!(waiting.await.unwrap().is_ok());
    room.close().await;
}

#[tokio::test(start_paused = true)]
async fn keepalives_continue_while_a_room_send_is_waiting_for_confirmation() {
    let (room, mut peer) = room(SessionOptions {
        keepalive_interval: Duration::from_secs(2),
        ..options()
    })
    .await;
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("waiting").await });
    peer.expect_prefix("bm:").await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(peer.write().await, "\r\n");
    assert!(!sending.is_finished());
    peer.confirm("waiting", "temp", "final");
    assert!(sending.await.unwrap().is_ok());
    room.close().await;
}

#[tokio::test]
async fn identical_room_sends_wait_for_separate_permanent_confirmations() {
    let (room, mut peer) = room(options()).await;
    let handle = room.handle();
    let first = tokio::spawn(async move { handle.send("same").await });
    peer.expect_prefix("bm:").await;
    let handle = room.handle();
    let second = tokio::spawn(async move { handle.send("same").await });
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    peer.confirm("same", "first", "final-first");
    assert_eq!(first.await.unwrap().unwrap().server_id, "final-first");
    peer.expect_prefix("bm:").await;
    assert!(!second.is_finished());
    peer.confirm("same", "second", "final-second");
    assert_eq!(second.await.unwrap().unwrap().server_id, "final-second");
    room.close().await;
}

#[tokio::test]
async fn pm_requests_route_by_account_preserve_events_and_serialize_identical_keys() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let first = tokio::spawn(async move { handle.lookup_account("alice").await });
    assert_eq!(peer.write().await, "connect:alice\r\n");
    let handle = inbox.handle();
    let same = tokio::spawn(async move { handle.lookup_account("alice").await });
    let handle = inbox.handle();
    let other = tokio::spawn(async move { handle.lookup_account("bob").await });
    assert_eq!(peer.write().await, "connect:bob\r\n");
    peer.emit("msg:carol:0:0:0:0:incoming PM");
    assert!(
        matches!(inbox.read_event().await, Ok(PmEvent::Message(crate::ChatEvent::LivePm(message))) if message.body == "incoming PM")
    );
    peer.emit("connect:bob:0:online");
    assert!(
        matches!(other.await.unwrap(), Ok(AccountLookup::Registered(value)) if value.account == "bob")
    );
    assert!(!first.is_finished() && !same.is_finished());
    peer.emit("connect:alice:0:online");
    assert!(first.await.unwrap().is_ok());
    assert_eq!(peer.write().await, "connect:alice\r\n");
    assert!(!same.is_finished());
    peer.emit("connect:alice:0:offline");
    assert!(
        matches!(same.await.unwrap(), Ok(AccountLookup::Registered(value)) if value.state == PresenceState::Offline)
    );
    inbox.close().await;
}

#[tokio::test]
async fn pm_submission_does_not_wait_for_server_feedback_and_notices_remain_events() {
    let (mut inbox, mut peer) = pm(options()).await;
    assert_eq!(
        inbox.send_message("alice", "hello").await.unwrap(),
        PmSubmission
    );
    peer.expect_prefix("msg:alice:").await;
    peer.emit("toofast");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::SendWarning(DeliveryRejection::TooFast))
    ));
    inbox.close().await;
}

#[tokio::test]
async fn overflowing_one_session_preserves_the_error_and_leaves_other_sessions_running() {
    let (mut overloaded, peer) = room(SessionOptions {
        event_capacity: 1,
        ..options()
    })
    .await;
    let (healthy, mut healthy_peer) = room(options()).await;
    peer.emit("n:1");
    peer.emit("n:2");
    settle().await;
    assert!(matches!(
        overloaded.read_event().await,
        Ok(RoomEvent::UserCount(1))
    ));
    assert!(matches!(
        overloaded.read_event().await,
        Err(ClientError::EventBufferOverflow)
    ));
    let handle = healthy.handle();
    let sending = tokio::spawn(async move { handle.send("still connected").await });
    healthy_peer.expect_prefix("bm:").await;
    healthy_peer.confirm("still connected", "temp", "final");
    assert!(sending.await.unwrap().is_ok());
    overloaded.close().await;
    healthy.close().await;
}

struct ReplacingRoomConnection {
    connections: Mutex<VecDeque<ScriptedConnection>>,
}
#[async_trait]
impl RoomConnector for ReplacingRoomConnection {
    async fn login(&self) -> Result<protocol::RoomSession, ClientError> {
        let connection = self
            .connections
            .lock()
            .unwrap()
            .pop_front()
            .ok_or(ClientError::LoginDenied)?;
        protocol::RoomSession::login_over(connection, "sample", "user", "password").await
    }
}

#[tokio::test(start_paused = true)]
async fn reconnect_fails_unknown_sends_without_replaying_and_restores_room_state() {
    let (connection, mut first_peer) = Peer::pair();
    first_peer.handshake();
    let (replacement, mut next_peer) = Peer::pair();
    next_peer.handshake();
    let initial = protocol::RoomSession::login_over(connection, "sample", "user", "password")
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let factory = Arc::new(ReplacingRoomConnection {
        connections: Mutex::new([replacement].into()),
    });
    let mut room = start_room(initial, Some(factory), SessionOptions::default());
    first_peer.expect_prefix("v\0").await;
    first_peer.expect_prefix("bauth:").await;
    first_peer.expect_prefix("getratelimit").await;
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("uncertain").await });
    first_peer.expect_prefix("bm:").await;
    first_peer.disconnect();
    assert_eq!(sending.await.unwrap(), Err(ClientError::DeliveryUnknown));
    tokio::time::advance(Duration::from_secs(2)).await;
    next_peer.expect_prefix("v\0").await;
    next_peer.expect_prefix("bauth:").await;
    next_peer.expect_prefix("getratelimit").await;
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::Reconnected)
    ));
    assert_eq!(room.status(), ConnectionStatus::Connected);
    assert!(
        next_peer.writes.try_recv().is_err(),
        "no replay on the replacement connection"
    );
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("new request").await });
    next_peer.expect_prefix("bm:").await;
    next_peer.confirm("new request", "new", "final");
    assert!(sending.await.unwrap().is_ok());
    room.close().await;
}

#[tokio::test(start_paused = true)]
async fn cancellation_before_write_does_not_send_and_shutdown_cancels_pending_work() {
    let (mut room, mut peer) = room(options()).await;
    peer.emit("show_tb:900");
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::FloodRestricted { .. })
    ));
    let handle = room.handle();
    let cancelled = tokio::spawn(async move { handle.send("cancelled").await });
    settle().await;
    cancelled.abort();
    settle().await;
    let handle = room.handle();
    let pending = tokio::spawn(async move { handle.send("pending").await });
    settle().await;
    room.close().await;
    assert_eq!(pending.await.unwrap(), Err(ClientError::Closed));
    assert!(peer.writes.try_recv().is_err());
    assert!(peer.closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn malformed_restriction_timers_are_protocol_errors_without_an_invented_countdown() {
    for frame in [
        "show_tb",
        "show_tb:-1",
        "tb:NaN",
        "tb:18446744073709551616",
        "show_tb:18446744073709551615",
    ] {
        let (mut room, peer) = room(options()).await;
        peer.emit(frame);
        assert!(matches!(
            room.read_event().await,
            Err(ClientError::Protocol)
        ));
        room.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn advertised_slow_mode_paces_messages_without_delaying_control_commands() {
    let (mut room, mut peer) = room(SessionOptions {
        operation_timeout: Duration::from_secs(20),
        ..options()
    })
    .await;
    let handle = room.handle();
    let first = tokio::spawn(async move { handle.send("first").await });
    peer.expect_prefix("bm:").await;
    peer.confirm("first", "first", "final-first");
    first.await.unwrap().unwrap();
    peer.emit("getratelimit:5:0");
    while !matches!(room.read_event().await, Ok(RoomEvent::RateLimit { .. })) {}
    let handle = room.handle();
    let second = tokio::spawn(async move { handle.send("second").await });
    room.handle().request_participants().await.unwrap();
    peer.expect_prefix("gparticipants").await;
    tokio::time::advance(Duration::from_secs(4)).await;
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    peer.expect_prefix("bm:").await;
    peer.confirm("second", "second", "final-second");
    second.await.unwrap().unwrap();
    room.close().await;
}

#[tokio::test]
async fn early_permanent_id_and_different_text_do_not_confuse_room_confirmation() {
    let (mut room, mut peer) = room(options()).await;
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send("expected").await });
    peer.expect_prefix("bm:").await;
    peer.confirm("different text", "other", "other-final");
    assert!(matches!(room.read_event().await, Ok(RoomEvent::Message(_))));
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::MessageConfirmed(_))
    ));
    assert!(!sending.is_finished());
    peer.emit("u:mine:permanent");
    peer.emit("b:1001:user::different-puid:unid:mine:192.0.2.1:0::expected");
    assert_eq!(sending.await.unwrap().unwrap().server_id, "permanent");
    room.close().await;
}

#[tokio::test]
async fn presence_batches_keep_messages_other_accounts_and_friend_status_separate() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let lookup = tokio::spawn(async move { handle.get_presence("Alice").await });
    assert_eq!(peer.write().await, "getpresence:alice\r\n");
    peer.emit("msg:carol:0:0:0:0:hello");
    peer.emit("wloffline:alice:1700000000");
    peer.emit("presence:bob:3:online:alice:19:offline");
    let result = lookup.await.unwrap().unwrap();
    assert_eq!(result.last_active_minutes, Some(19));
    assert_eq!(result.idle_minutes, None);
    assert_eq!(result.state, PresenceState::Offline);
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Message(_))));
    assert!(
        matches!(inbox.read_event().await, Ok(PmEvent::ContactStatus(value)) if value.last_active_at == Some(1_700_000_000))
    );
    assert!(
        matches!(inbox.read_event().await, Ok(PmEvent::Presence(value)) if value.account == "bob" && value.idle_minutes == Some(3))
    );
    assert!(
        matches!(inbox.read_event().await, Ok(PmEvent::Presence(value)) if value.account == "alice")
    );
    assert!(
        peer.writes.try_recv().is_err(),
        "a presence request must not mutate contacts"
    );
    let handle = inbox.handle();
    let lookup = tokio::spawn(async move { handle.get_presence("alice").await });
    peer.expect_prefix("getpresence:").await;
    peer.emit("presence:alice:0:offline");
    assert_eq!(lookup.await.unwrap().unwrap().last_active_minutes, None);
    inbox.close().await;
}

#[tokio::test]
async fn contact_requests_preserve_absolute_timestamps_and_their_original_events() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let snapshot = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(peer.write().await, "wl\r\n");
    peer.emit("wl:bob:1:off:0");
    assert_eq!(snapshot.await.unwrap().unwrap()[0].account, "bob");
    let handle = inbox.handle();
    let add = tokio::spawn(async move { handle.add_contact("Alice").await });
    assert_eq!(peer.write().await, "wladd:alice\r\n");
    assert_eq!(peer.write().await, "track:alice\r\n");
    peer.emit("wladd:alice:off:1700000000");
    assert_eq!(
        add.await.unwrap().unwrap().last_active_at,
        Some(1_700_000_000)
    );
    let handle = inbox.handle();
    let remove = tokio::spawn(async move { handle.remove_contact("Alice").await });
    assert_eq!(peer.write().await, "wldelete:alice\r\n");
    peer.emit("wldelete:alice:deleted:0");
    remove.await.unwrap().unwrap();
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactList(_))
    ));
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactAdded(_))
    ));
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactRemoved { .. })
    ));
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn repeated_contact_reads_follow_updates_without_requesting_another_snapshot() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let first = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(peer.write().await, "wl\r\n");
    peer.emit("wl:alice:1700000000:off:0");
    assert_eq!(first.await.unwrap().unwrap()[0].account, "alice");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactList(_))
    ));
    let current = timeout(Duration::from_secs(1), inbox.handle().list_contacts())
        .await
        .expect("Chatango may ignore repeated wl requests; reuse the synchronized contact state")
        .unwrap();
    assert_eq!(current[0].last_active_at, Some(1_700_000_000));
    assert!(
        peer.writes.try_recv().is_err(),
        "a repeated read must not write wl again"
    );
    peer.emit("wlonline:alice:1700000001");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactStatus(_))
    ));
    assert_eq!(
        inbox.handle().list_contacts().await.unwrap()[0].state,
        PmContactState::Online
    );
    peer.emit("idleupdate:alice:1");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::IdleUpdate { .. })
    ));
    assert_eq!(
        inbox.handle().list_contacts().await.unwrap()[0].idle_minutes,
        Some(0)
    );
    peer.emit("idleupdate:alice:0");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::IdleUpdate { .. })
    ));
    assert_eq!(
        inbox.handle().list_contacts().await.unwrap()[0].idle_minutes,
        None
    );
    peer.emit("wloffline:alice:1700000003");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactStatus(_))
    ));
    let contacts = inbox.handle().list_contacts().await.unwrap();
    assert_eq!(contacts[0].state, PmContactState::Offline);
    assert_eq!(contacts[0].last_active_at, Some(1_700_000_003));
    peer.emit("wladd:bob:off:1700000002");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactAdded(_))
    ));
    assert_eq!(inbox.handle().list_contacts().await.unwrap().len(), 2);
    peer.emit("wldelete:alice:deleted:0");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactRemoved { .. })
    ));
    let contacts = inbox.handle().list_contacts().await.unwrap();
    assert_eq!(contacts.len(), 1);
    assert_eq!(contacts[0].account, "bob");
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}

#[tokio::test]
async fn contact_missing_last_online_does_not_break_later_pm_requests() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let snapshot = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(peer.write().await, "wl\r\n");
    peer.emit("wl:alice:None:off:0:bob:1700000000:off:0");
    let contacts = snapshot
        .await
        .unwrap()
        .expect("None means an unknown timestamp");
    assert_eq!(contacts.len(), 2);
    assert_eq!(contacts[0].last_active_at, None);
    assert_eq!(contacts[1].last_active_at, Some(1_700_000_000));
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactList(_))
    ));
    let handle = inbox.handle();
    let lookup = tokio::spawn(async move { handle.lookup_account("carol").await });
    assert_eq!(peer.write().await, "connect:carol\r\n");
    peer.emit("connect:carol:0:online");
    assert!(
        matches!(lookup.await.unwrap(), Ok(AccountLookup::Registered(value)) if value.state == PresenceState::Online)
    );
    assert!(!peer.closed.load(Ordering::SeqCst));
    inbox.close().await;
}

struct ReplacingPmConnection {
    connections: Mutex<VecDeque<ScriptedConnection>>,
}
#[async_trait]
impl PmConnector for ReplacingPmConnection {
    async fn login(&self) -> Result<protocol::PmInbox, ClientError> {
        let connection = self
            .connections
            .lock()
            .unwrap()
            .pop_front()
            .ok_or(ClientError::LoginDenied)?;
        protocol::PmInbox::open_over(connection, "test-token", "").await
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_contact_reads_share_one_initial_server_snapshot() {
    let (inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let first = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(peer.write().await, "wl\r\n");
    let handle = inbox.handle();
    let second = tokio::spawn(async move { handle.list_contacts().await });
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    peer.emit("wl");
    assert!(first.await.unwrap().unwrap().is_empty());
    assert!(timeout(Duration::from_secs(1), second)
        .await
        .expect("initial readers share the same snapshot")
        .unwrap()
        .unwrap()
        .is_empty());
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_reconnection_discards_the_previous_contact_snapshot() {
    let (connection, mut first_peer) = Peer::pair();
    first_peer.emit("OK");
    let (replacement, mut next_peer) = Peer::pair();
    next_peer.emit("OK");
    let initial = protocol::PmInbox::open_over(connection, "test-token", "")
        .await
        .unwrap();
    let factory = Arc::new(ReplacingPmConnection {
        connections: Mutex::new([replacement].into()),
    });
    let mut inbox = start_pm(initial, Some(factory), SessionOptions::default());
    first_peer.expect_prefix("tlogin:").await;
    let handle = inbox.handle();
    handle.initialize_lists().await.unwrap();
    let first = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(first_peer.write().await, "wl\r\n");
    assert_eq!(first_peer.write().await, "settings\r\n");
    first_peer.emit("wl:alice:1700000000:off:0");
    first.await.unwrap().unwrap();
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::ContactList(_))
    ));
    first_peer.disconnect();
    settle().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    next_peer.expect_prefix("tlogin:").await;
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Reconnected)));
    let handle = inbox.handle();
    let current = tokio::spawn(async move { handle.list_contacts().await });
    assert_eq!(next_peer.write().await, "wl\r\n");
    inbox.handle().initialize_lists().await.unwrap();
    assert_eq!(next_peer.write().await, "settings\r\n");
    next_peer.emit("wl:bob:None:off:0");
    let current = current.await.unwrap().unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].account, "bob");
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_deadline_survives_unrelated_traffic_and_old_replies_cannot_satisfy_new_requests() {
    let (connection, mut first_peer) = Peer::pair();
    first_peer.emit("OK");
    let (replacement, mut next_peer) = Peer::pair();
    next_peer.emit("OK");
    let initial = protocol::PmInbox::open_over(connection, "test-token", "")
        .await
        .unwrap();
    let factory = Arc::new(ReplacingPmConnection {
        connections: Mutex::new([replacement].into()),
    });
    let mut inbox = start_pm(initial, Some(factory), SessionOptions::default());
    first_peer.expect_prefix("tlogin:").await;
    let handle = inbox.handle();
    let expired = tokio::spawn(async move { handle.lookup_account("alice").await });
    assert_eq!(first_peer.write().await, "connect:alice\r\n");
    for _ in 0..128 {
        first_peer.emit("unrelated:frame");
    }
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(matches!(expired.await.unwrap(), Err(ClientError::Timeout)));
    assert!(first_peer.closed.load(Ordering::SeqCst));
    let _ = first_peer.frames.send(Ok("connect:alice:0:online".into()));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(next_peer.write().await, "tlogin:test-token:2\0");
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Reconnected)));
    let handle = inbox.handle();
    let current = tokio::spawn(async move { handle.lookup_account("alice").await });
    assert_eq!(next_peer.write().await, "connect:alice\r\n");
    settle().await;
    assert!(!current.is_finished());
    next_peer.emit("connect:alice:0:offline");
    assert!(
        matches!(current.await.unwrap(), Ok(AccountLookup::Registered(value)) if value.state == PresenceState::Offline && value.last_active_minutes.is_none())
    );
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn session_replacement_is_terminal_and_close_interrupts_a_reconnect_delay() {
    let (connection, mut peer) = Peer::pair();
    peer.handshake();
    let initial = protocol::RoomSession::login_over(connection, "sample", "user", "password")
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let factory = Arc::new(ReplacingRoomConnection {
        connections: Mutex::new(VecDeque::new()),
    });
    let mut room = start_room(initial, Some(factory.clone()), SessionOptions::default());
    peer.expect_prefix("v\0").await;
    peer.expect_prefix("bauth:").await;
    peer.expect_prefix("getratelimit").await;
    peer.emit("kickingoff");
    assert!(matches!(
        room.read_event().await,
        Err(ClientError::SessionReplaced)
    ));
    assert!(matches!(
        room.status(),
        ConnectionStatus::Closed {
            cause: Some(ClientError::SessionReplaced)
        }
    ));
    room.close().await;
    let (connection, mut peer) = Peer::pair();
    peer.handshake();
    let initial = protocol::RoomSession::login_over(connection, "sample", "user", "password")
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let room = start_room(initial, Some(factory), SessionOptions::default());
    peer.expect_prefix("v\0").await;
    peer.expect_prefix("bauth:").await;
    peer.expect_prefix("getratelimit").await;
    peer.disconnect();
    settle().await;
    assert!(matches!(
        room.status(),
        ConnectionStatus::Reconnecting { .. }
    ));
    let before = Instant::now();
    room.close().await;
    assert_eq!(
        before,
        Instant::now(),
        "shutdown must not wait for the reconnect timer"
    );
}

#[tokio::test]
async fn initial_history_overflow_is_explicit_instead_of_discarding_messages() {
    let (connection, peer) = Peer::pair();
    peer.emit("v:15:15");
    peer.emit("ok:user:123:M:user:1000:192.0.2.1::0");
    peer.emit("i:1000:alice::puid:unid:one:192.0.2.2:0::first");
    peer.emit("i:1000:alice::puid:unid:two:192.0.2.2:0::second");
    peer.emit("inited");
    let session = RoomSession::login_over_with_options(
        connection,
        "sample",
        "user",
        "password",
        SessionOptions {
            event_capacity: 1,
            ..options()
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        session.join().await,
        Err(ClientError::EventBufferOverflow)
    ));
}

#[tokio::test]
async fn text_and_caller_markup_use_neutral_framing_and_preserve_message_content() {
    let (mut room, mut peer) = room(options()).await;
    let handle = room.handle();
    let sending = tokio::spawn(async move {
        handle
            .send("first\r\nsecond & <tag>\u{2067}hello\u{2069}")
            .await
    });
    let frame = peer.expect_prefix("bm:").await;
    let markup = frame
        .splitn(4, ':')
        .nth(3)
        .unwrap()
        .strip_suffix("\r\n")
        .unwrap();
    assert_eq!(
        markup,
        "first<br/>second &amp; &lt;tag&gt;\u{2067}hello\u{2069}"
    );
    peer.confirm(markup, "plain", "plain-final");
    assert_eq!(sending.await.unwrap().unwrap().server_id, "plain-final");
    assert!(
        matches!(room.read_event().await, Ok(RoomEvent::Message(message))
        if message.body == "first\nsecond & <tag>\u{2067}hello\u{2069}" && message.source.as_ref().unwrap().markup == markup)
    );
    assert!(matches!(
        room.read_event().await,
        Ok(RoomEvent::MessageConfirmed(_))
    ));
    let caller_markup = "<nabcdef/><f x12abc123='1'><b>Styled</b>";
    let handle = room.handle();
    let sending = tokio::spawn(async move { handle.send_markup(caller_markup).await });
    let frame = peer.expect_prefix("bm:").await;
    assert_eq!(
        frame.splitn(4, ':').nth(3).unwrap(),
        format!("{caller_markup}\r\n")
    );
    peer.confirm(caller_markup, "styled", "styled-final");
    assert_eq!(sending.await.unwrap().unwrap().server_id, "styled-final");
    room.close().await;
}

#[tokio::test]
async fn pm_handles_preserve_caller_presentation_and_plain_sends_have_no_style() {
    let (inbox, mut peer) = pm(options()).await;
    inbox.send_message("alice", "plain & <text>").await.unwrap();
    assert_eq!(
        peer.write().await,
        "msg:alice:<m v=\"1\">plain &amp; &lt;text&gt;</m>\r\n"
    );
    let markup = "<n123abc/><m v=\"1\"><g x12sabcdef='1'>styled</g></m>";
    inbox.send_markup("alice", markup).await.unwrap();
    assert_eq!(peer.write().await, format!("msg:alice:{markup}\r\n"));
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_silence_is_allowed_but_a_stuck_keepalive_has_a_deadline() {
    let settings = SessionOptions {
        keepalive_interval: Duration::from_secs(1),
        ..options()
    };
    let (healthy, mut peer) = pm(settings.clone()).await;
    let (mut socket, stalled) = Peer::pair();
    socket.stall_keepalive = true;
    stalled.emit("OK");
    let mut inbox = PmInbox::login_over(socket, "test-token", settings)
        .await
        .unwrap();
    settle().await;
    for _ in 0..11 {
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(peer.write().await, "\r\n");
    }
    assert!(matches!(
        inbox.read_event().await,
        Err(ClientError::Timeout)
    ));
    assert_eq!(healthy.status(), ConnectionStatus::Connected);
    healthy.close().await;
}

#[tokio::test]
async fn pm_malformed_frames_fail_closed_without_exposing_content() {
    for (frame, family) in [
        ("msg:private", "message"),
        ("connect:alice", "account_lookup"),
        ("presence:alice", "presence"),
        ("wl:alice", "contacts"),
    ] {
        let (mut inbox, mut peer) = pm(options()).await;
        let handle = inbox.handle();
        let request = tokio::spawn(async move { handle.lookup_account("alice").await });
        peer.expect_prefix("connect:alice").await;
        peer.emit(frame);
        assert!(matches!(request.await.unwrap(), Err(ClientError::Protocol)));
        assert!(matches!(
            inbox.read_event().await,
            Err(ClientError::Protocol)
        ));
        assert_eq!(inbox.handle().protocol_failure_family(), Some(family));
        inbox.close().await;
    }
}

#[tokio::test]
async fn pm_overflow_drains_in_order_and_does_not_close_another_session() {
    let (mut inbox, peer) = pm(SessionOptions {
        event_capacity: 1,
        ..options()
    })
    .await;
    let (other, mut next) = pm(options()).await;
    peer.emit("connect:alice:0:online");
    peer.emit("connect:bob:0:online");
    settle().await;
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::AccountLookup(_))
    ));
    assert!(matches!(
        inbox.read_event().await,
        Err(ClientError::EventBufferOverflow)
    ));
    assert_eq!(
        inbox.status(),
        ConnectionStatus::Closed {
            cause: Some(ClientError::EventBufferOverflow)
        }
    );
    other.handle().request_premium().await.unwrap();
    assert_eq!(next.write().await, "getpremium\r\n");
    other.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_retries_transport_failures_then_accepts_setup_and_never_replays_sends() {
    let (socket, mut peer) = Peer::pair();
    peer.emit("OK");
    let first = protocol::PmInbox::open_over(socket, "token", "")
        .await
        .unwrap();
    peer.expect_prefix("tlogin:").await;
    let (failed, bad_peer) = Peer::pair();
    bad_peer.disconnect();
    let (again, bad_peer2) = Peer::pair();
    bad_peer2.disconnect();
    let (next, mut replacement) = Peer::pair();
    replacement.emit("OK");
    let factory = Arc::new(ReplacingPmConnection {
        connections: Mutex::new([failed, again, next].into()),
    });
    let mut inbox = start_pm(first, Some(factory), SessionOptions::default());
    inbox.send_message("alice", "once").await.unwrap();
    peer.expect_prefix("msg:alice:").await;
    peer.disconnect();
    for attempt in 1..=3 {
        settle().await;
        assert!(matches!(inbox.status(), ConnectionStatus::Reconnecting {
            attempt: observed, cause: ClientError::Disconnected
        } if observed == attempt));
        tokio::time::advance(Duration::from_secs(1 << attempt)).await;
    }
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Reconnected)));
    assert_eq!(inbox.status(), ConnectionStatus::Connected);
    assert_eq!(inbox.handle().connection_generation(), 2);
    inbox.handle().request_premium().await.unwrap();
    replacement.expect_prefix("tlogin:").await;
    replacement.expect_prefix("getpremium").await;
    let handle = inbox.handle();
    let query = tokio::spawn(async move { handle.lookup_account("alice").await });
    replacement.expect_prefix("connect:alice").await;
    replacement.emit("connect:alice:0:online");
    assert!(matches!(
        query.await.unwrap(),
        Ok(AccountLookup::Registered(_))
    ));
    inbox.close().await;
}

#[test]
fn pm_retry_jitter_stays_within_the_backoff_window() {
    let delay = Duration::from_secs(30);
    assert_eq!(pm_retry_delay(delay, 0), delay);
    assert_eq!(pm_retry_delay(delay, 255), Duration::from_secs(24));
}

#[tokio::test(start_paused = true)]
async fn pm_replacement_and_rejected_login_stop_retries_and_close_cancels_login() {
    for (frame, expected) in [
        ("kickingoff", ClientError::SessionReplaced),
        ("DENIED", ClientError::LoginDenied),
    ] {
        let (socket, peer) = Peer::pair();
        peer.emit("OK");
        let first = protocol::PmInbox::open_over(socket, "token", "")
            .await
            .unwrap();
        let factory = Arc::new(ReplacingPmConnection {
            connections: Mutex::default(),
        });
        let mut inbox = start_pm(first, Some(factory), SessionOptions::default());
        peer.emit(frame);
        assert!(matches!(inbox.read_event().await, Err(error) if error == expected));
        assert_eq!(
            inbox.status(),
            ConnectionStatus::Closed {
                cause: Some(expected)
            }
        );
    }
    let (socket, peer) = Peer::pair();
    peer.emit("OK");
    let first = protocol::PmInbox::open_over(socket, "token", "")
        .await
        .unwrap();
    let (next, rejected) = Peer::pair();
    rejected.emit("DENIED");
    let factory = Arc::new(ReplacingPmConnection {
        connections: Mutex::new([next].into()),
    });
    let mut inbox = start_pm(first, Some(factory), SessionOptions::default());
    peer.disconnect();
    assert!(matches!(
        inbox.read_event().await,
        Err(ClientError::LoginDenied)
    ));
    inbox.close().await;

    for during_login in [false, true] {
        let (socket, peer) = Peer::pair();
        peer.emit("OK");
        let first = protocol::PmInbox::open_over(socket, "token", "")
            .await
            .unwrap();
        let (next, mut silent) = Peer::pair();
        let factory = Arc::new(ReplacingPmConnection {
            connections: Mutex::new([next].into()),
        });
        let inbox = start_pm(first, Some(factory), SessionOptions::default());
        peer.disconnect();
        settle().await;
        if during_login {
            tokio::time::advance(Duration::from_secs(2)).await;
            silent.expect_prefix("tlogin:").await;
        }
        let start = Instant::now();
        inbox.close().await;
        assert_eq!(Instant::now(), start);
    }
}

#[tokio::test(start_paused = true)]
async fn pm_shutdown_drops_a_stalled_socket_before_returning() {
    let (mut socket, mut peer) = Peer::pair();
    socket.stall_close = true;
    peer.emit("OK");
    let inbox = PmInbox::login_over(socket, "test-token", options())
        .await
        .unwrap();
    peer.expect_prefix("tlogin:").await;
    let start = Instant::now();
    inbox
        .handle()
        .close_with_timeout(Duration::from_secs(1))
        .await;
    assert_eq!(Instant::now() - start, Duration::from_secs(1));
    assert!(peer.frames.is_closed());
    assert_eq!(inbox.status(), ConnectionStatus::Closed { cause: None });
}

#[tokio::test(start_paused = true)]
async fn pm_initial_login_is_cancellable_and_retries_only_transport_failures() {
    let (socket, mut peer) = Peer::pair();
    peer.emit("OK");
    let mut attempts = 0;
    let mut next = Some(socket);
    let inbox = connect_initial(
        || {
            attempts += 1;
            let socket = (attempts == 3).then(|| next.take().unwrap());
            async move {
                protocol::PmInbox::open_over(socket.ok_or(ClientError::Io)?, "token", "").await
            }
        },
        &SessionOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(attempts, 3);
    peer.expect_prefix("tlogin:").await;
    inbox.close().await;
    let (socket, mut peer) = Peer::pair();
    let login = PmInbox::login_over(socket, "test-token", options());
    tokio::select! {
        _ = peer.expect_prefix("tlogin:") => {},
        _ = login => panic!("waiting for login reply"),
    }
    assert!(peer.frames.is_closed());
}

#[tokio::test(start_paused = true)]
async fn pm_new_chat_opens_tracks_refreshes_and_disconnects_without_stopping_the_socket() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let job = tokio::spawn(async move {
        handle
            .send_chat_message("BoB", "[PM] From alice: Hello & goodbye")
            .await
    });
    assert_eq!(peer.write().await, "connect:bob\r\n");
    peer.emit("connect:someoneelse:0:online");
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    peer.emit("connect:bob:0:online");
    assert_eq!(peer.write().await, "track:bob\r\n");
    assert_eq!(peer.write().await, "getblock\r\n");
    peer.emit("track:bob:0:online");
    assert_eq!(peer.write().await, "getblock\r\n");
    peer.emit("idleupdate:bob:0");
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    peer.emit("block_list:");
    assert_eq!(
        peer.write().await,
        "msg:bob:<m v=\"1\">[PM] From alice: Hello &amp; goodbye</m>\r\n"
    );
    settle().await;
    assert!(
        peer.writes.try_recv().is_err(),
        "keep reading the socket after msg"
    );
    assert!(!job.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(peer.write().await, "disconnect:bob\r\n");
    job.await.unwrap().unwrap();
    for _ in 0..3 {
        inbox.read_event().await.unwrap();
    }
    assert!(
        matches!(inbox.read_event().await, Ok(PmEvent::IdleUpdate { account, active: false }) if account == "bob")
    );
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::BlockList(_))
    ));
    assert_eq!(inbox.status(), ConnectionStatus::Connected);
    assert!(!peer.closed.load(Ordering::SeqCst));
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_recent_chat_needs_no_new_track_and_removal_makes_it_new_again() {
    let (mut inbox, mut peer) = pm(options()).await;
    peer.emit("msg:bob:0:0:0:0:previous");
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Message(_))));
    peer.emit("wlonline:bob:1700000000.55");
    peer.emit("status:bob:1700000000.55:online:");
    let handle = inbox.handle();
    let first = tokio::spawn(async move { handle.send_chat_message("bob", "reply").await });
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:online");
    assert_eq!(peer.write().await, "getblock\r\n");
    peer.emit("block_list:");
    peer.expect_prefix("msg:bob:").await;
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(peer.write().await, "disconnect:bob\r\n");
    first.await.unwrap().unwrap();
    let handle = inbox.handle();
    let next = tokio::spawn(async move { handle.send_chat_message("bob", "again").await });
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:offline");
    peer.expect_prefix("track:bob").await;
    peer.expect_prefix("getblock").await;
    peer.emit("track:bob:0:offline");
    peer.expect_prefix("getblock").await;
    peer.emit("block_list:bob");
    peer.expect_prefix("disconnect:bob").await;
    assert!(matches!(
        next.await.unwrap(),
        Err(ClientError::DeliveryDenied)
    ));
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_chat_cancellation_and_same_account_lookup_cleanup_do_not_send_or_replay() {
    let (inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let draft = tokio::spawn(async move { handle.send_chat_message("bob", "cancelled").await });
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:online");
    peer.expect_prefix("track:bob").await;
    peer.expect_prefix("getblock").await;
    let handle = inbox.handle();
    let query = tokio::spawn(async move { handle.lookup_and_disconnect("bob").await });
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    draft.abort();
    assert!(draft.await.unwrap_err().is_cancelled());
    peer.emit("track:bob:0:online");
    peer.expect_prefix("getblock").await;
    peer.emit("block_list:");
    peer.expect_prefix("disconnect:bob").await;
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:online");
    peer.expect_prefix("disconnect:bob").await;
    assert!(matches!(
        query.await.unwrap(),
        Ok(AccountLookup::Registered(_))
    ));
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_idle_is_account_wide_resets_on_activity_and_ignores_remote_idle_notices() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    handle.enable_idle_reporting().await.unwrap();
    tokio::time::advance(Duration::from_secs(59)).await;
    peer.emit("msg:alice:0:0:0:0:hi");
    assert!(matches!(inbox.read_event().await, Ok(PmEvent::Message(_))));
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert!(peer.writes.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(peer.write().await, "\r\n");
    tokio::time::advance(Duration::from_secs(29)).await;
    assert_eq!(peer.write().await, "idle:0\r\n");
    peer.emit("idleupdate:alice:1");
    assert!(matches!(
        inbox.read_event().await,
        Ok(PmEvent::IdleUpdate { active: true, .. })
    ));
    assert!(peer.writes.try_recv().is_err());
    let query = tokio::spawn(async move { handle.lookup_and_disconnect("alice").await });
    assert_eq!(peer.write().await, "idle:1\r\n");
    peer.expect_prefix("connect:alice").await;
    peer.emit("connect:alice:0:online");
    assert_eq!(peer.write().await, "disconnect:alice\r\n");
    query.await.unwrap().unwrap();
    assert_eq!(inbox.status(), ConnectionStatus::Connected);
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_stalled_conversation_cleanup_precedes_socket_replacement() {
    let (inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let job = tokio::spawn(async move { handle.send_chat_message("bob", "expired").await });
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:online");
    peer.expect_prefix("track:bob").await;
    peer.expect_prefix("getblock").await;
    tokio::time::advance(options().operation_timeout).await;
    assert_eq!(peer.write().await, "disconnect:bob\r\n");
    assert_eq!(job.await.unwrap(), Err(ClientError::Timeout));
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_unavailable_recipient_releases_setup_without_sending() {
    let (inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    let send = tokio::spawn(async move { handle.send_chat_message("bob", "draft").await });
    peer.expect_prefix("connect:bob").await;
    peer.emit("connect:bob:0:nouser");
    assert_eq!(peer.write().await, "disconnect:bob\r\n");
    assert_eq!(send.await.unwrap(), Err(ClientError::DeliveryDenied));
    let handle = inbox.handle();
    let send = tokio::spawn(async move { handle.send_chat_message("alice", "draft").await });
    peer.expect_prefix("connect:alice").await;
    peer.emit("connect:alice:0:app");
    peer.expect_prefix("track:alice").await;
    peer.expect_prefix("getblock").await;
    peer.emit("track:alice:None:invalid");
    peer.expect_prefix("getblock").await;
    peer.expect_prefix("disconnect:alice").await;
    assert_eq!(send.await.unwrap(), Err(ClientError::DeliveryDenied));
    assert_eq!(inbox.status(), ConnectionStatus::Connected);
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn room_login_and_pm_reconnect_share_the_server_session_field() {
    let session = LoginSession::new("User");
    let mut settings = options();
    settings.login_session = Some(session.clone());
    let waiter = tokio::spawn({
        let session = session.clone();
        async move { session.wait_for_id().await }
    });
    settle().await;
    assert!(!waiter.is_finished());
    let (joined, _room_peer) = room(settings.clone()).await;
    waiter.await.unwrap();
    assert!(settings.session_for("someoneelse").is_none());
    assert!(!format!("{settings:?}").contains("123"));

    let (connection, mut peer) = Peer::pair();
    peer.emit("seller_name:user:456");
    peer.emit("OK");
    let mut inbox = PmInbox::login_over(connection, "test-token", settings.clone())
        .await
        .unwrap();
    assert_eq!(peer.write().await, "tlogin:test-token:2:123\0");
    let handle = inbox.handle();
    assert_eq!(session.current(), "456");
    assert!(handle.login_included_session_id());
    handle.initialize_lists().await.unwrap();
    assert_eq!(peer.write().await, "wl\r\n");
    assert_eq!(peer.write().await, "settings\r\n");
    peer.emit("seller_name:user:9876543210123456");
    peer.emit("seller_name:somebodyelse:555");
    peer.emit("seller_name:user:bad\r\nmsg");
    peer.emit("settings:0:1:0");
    peer.emit("wl:");
    assert!(matches!(
        inbox.read_event().await.unwrap(),
        PmEvent::ContactList(_)
    ));
    inbox.close().await;
    let (connection, mut peer) = Peer::pair();
    peer.emit("OK");
    let replacement = PmInbox::login_over(connection, "new-token", settings)
        .await
        .unwrap();
    assert_eq!(peer.write().await, "tlogin:new-token:2:9876543210123456\0");
    replacement.close().await;
    joined.close().await;
}

#[tokio::test]
async fn pm_standalone_login_omits_empty_session_id_and_waits_for_ok() {
    let mut settings = options();
    settings.login_session = Some(LoginSession::new("user"));
    let (connection, mut peer) = Peer::pair();
    let login = tokio::spawn(PmInbox::login_over(connection, "test-token", settings));
    assert_eq!(peer.write().await, "tlogin:test-token:2\0");
    assert!(!login.is_finished());
    peer.emit("OK");
    let inbox = login.await.unwrap().unwrap();
    assert!(!inbox.handle().login_included_session_id());
    inbox.close().await;
}

#[tokio::test(start_paused = true)]
async fn pm_warning_after_msg_prevents_a_false_submission_and_keeps_reading() {
    for (frame, reason) in [
        ("toofast", DeliveryRejection::TooFast),
        ("show_fw:1", DeliveryRejection::FloodWarning),
        ("show_offline_limit", DeliveryRejection::OfflineMessageLimit),
    ] {
        let (mut inbox, mut peer) = pm(options()).await;
        peer.emit("msg:bob:0:0:0:0:previous");
        inbox.read_event().await.unwrap();
        let handle = inbox.handle();
        let job = tokio::spawn(async move { handle.send_chat_message("bob", "only once").await });
        peer.expect_prefix("connect:bob").await;
        peer.emit("connect:bob:0:online");
        peer.expect_prefix("getblock").await;
        peer.emit("block_list:");
        peer.expect_prefix("msg:bob:").await;
        tokio::time::advance(Duration::from_millis(350)).await;
        peer.emit("idleupdate:alice:0");
        settle().await;
        assert!(peer.writes.try_recv().is_err());
        assert!(!job.is_finished());
        peer.emit(frame);
        assert_eq!(peer.write().await, "disconnect:bob\r\n");
        assert_eq!(
            job.await.unwrap(),
            Err(ClientError::DeliveryRejected(reason))
        );
        for _ in 0..3 {
            inbox.read_event().await.unwrap();
        }
        assert!(
            matches!(inbox.read_event().await, Ok(PmEvent::SendWarning(value)) if value == reason)
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(peer.writes.try_recv().is_err());
        inbox.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn pm_startup_shares_subscription_and_reads_preferences_without_writing_them_back() {
    let (mut inbox, mut peer) = pm(options()).await;
    let handle = inbox.handle();
    handle.initialize_lists().await.unwrap();
    assert_eq!(peer.write().await, "wl\r\n");
    assert_eq!(peer.write().await, "settings\r\n");
    handle.initialize_lists().await.unwrap();
    let contacts = tokio::spawn(async move { handle.list_contacts().await });
    settle().await;
    assert!(!contacts.is_finished());
    assert!(peer.writes.try_recv().is_err());

    peer.emit("settings:email_offline_msg:on:other:value:disable_idle_time:off:allow_anon:on");
    assert!(matches!(
        inbox.read_event().await.unwrap(),
        PmEvent::Settings(PmSettings {
            disable_idle_time: Some(false),
            allow_anon: Some(true),
            email_offline_msg: Some(true),
        })
    ));
    peer.emit("settings:allow_anon:off:disable_idle_time:unknown:email_offline_msg");
    assert!(matches!(
        inbox.read_event().await.unwrap(),
        PmEvent::Settings(PmSettings {
            allow_anon: Some(false),
            disable_idle_time: None,
            email_offline_msg: None,
        })
    ));
    peer.emit("wl:");
    assert!(contacts.await.unwrap().unwrap().is_empty());
    assert!(matches!(
        inbox.read_event().await.unwrap(),
        PmEvent::ContactList(_)
    ));
    assert!(peer.writes.try_recv().is_err());
    inbox.close().await;
}
