# RusTango

Rust support for Chatango room conversations and private messaging. Each Room
Session and PM Session owns its connection, incoming events, pending operations,
keepalives, and optional reconnection. The caller supplies a Tokio runtime.

A slow room does not stop another room or PM. Bot commands, authorization policy,
presentation choices, and persistence belong to the application.

## Use from another project

Add the library from GitHub (the Cargo package and Rust import remain `chatango`):

```toml
[dependencies]
chatango = { git = "https://github.com/yasridho/RusTango.git" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

For reproducible builds, add `rev` with a full commit SHA and commit your
application's `Cargo.lock`. For local development, clone this repository beside
your application and use `chatango = { path = "../RusTango" }` instead.

No environment variables are needed by the library: accounts, passwords, room
names, and session options are explicit arguments. The optional command-line
example reads the sample configuration in [`.env.example`](.env.example).

The API is pre-1.0. Room delivery confirmation and PM submission have different
guarantees, described below. This is an independent client, not an official
Chatango SDK.

## Routing and presentation

Room names are always supplied by the caller. Routing uses Chatango's shard weights
and official digest overrides, with no application-specific room assignments.

Plain room and PM sends encode text without choosing a name color, font, or text
color. Room `send_markup` preserves caller-supplied formatting. PM `send_markup`
accepts complete PM markup, including the `<m v="1">` envelope. Applications can
use `room::escape_text` and `pm::escape_text` when building their own presentation.

Decoded message bodies retain Unicode direction-formatting controls. Original
markup and sender presentation are available separately in `source`. Command
sanitization, output filtering, and storage date limits are application choices.

## Room messages

Keep one event reader running and clone the command handle for concurrent work.
A room send waits for a matching message with a permanent server identifier.
Other incoming events and control commands continue while confirmation is pending.

```no_run
use chatango::client::{ClientError, RoomEvent, RoomSession};

async fn use_room(name: &str, account: &str, password: &str) -> Result<(), ClientError> {
    let (room, mut events) = RoomSession::login(name, account, password)
        .await?
        .join()
        .await?
        .split();

    let reader = tokio::spawn(async move {
        while let Ok(event) = events.read_event().await {
            match event {
                RoomEvent::Message(message) => {
                    // Pass the message to your application's own handler.
                    let _ = message;
                }
                RoomEvent::FloodWarning => {
                    // Chatango warned this account about sending too quickly.
                }
                RoomEvent::FloodRestricted { remaining }
                | RoomEvent::FloodRestrictionRemaining { remaining } => {
                    // The library pauses outgoing room messages for this time.
                    let _ = remaining;
                }
                _ => {}
            }
        }
    });

    let result = room.send("Hello").await;
    room.close().await;
    let _ = reader.await;
    let confirmation = result?;
    let _ = confirmation.server_id;
    Ok(())
}
```

For multiple rooms, create a Room Session and event reader for each room. Handles
from different sessions are independent. `RoomHandle::state()` returns the latest
owner, moderators, permissions, settings, and participant count.

Room sends are ordered while confirmation is pending. Confirmation matching uses
the authenticated account and visible message text, then follows the server's
provisional/permanent identifier pair. An identical message sent concurrently by
another connection of the same account cannot be distinguished by this matching.
The outgoing client identifier is not assumed to be the incoming server identifier.

A missing confirmation returns `ClientError::DeliveryUnknown`. A silent drop,
including a drop while the sender is banned, does not establish the reason for
that result. A message with unknown delivery is never automatically resent.
After a confirmation timeout, that room connection is reset before accepting
later sends, so a late echo cannot confirm a new request. Confirmation means the
server recorded the room message, not that anyone read it.

## Private messages

PM connects directly with the account credentials. No bootstrap room is required.
The token login omits the optional room-session identifier, matching the captured
first-party PM client. The network-dependent PM login test is opt-in.

```no_run
use chatango::client::{ClientError, PmInbox};

async fn use_pm(account: &str, password: &str, recipient: &str) -> Result<(), ClientError> {
    let (pm, mut events) = PmInbox::login(account, password).await?.split();
    let reader = tokio::spawn(async move {
        while let Ok(event) = events.read_event().await {
            // Dispatch the original typed PM event in your application.
            let _ = event;
        }
    });

    let result = pm.send_message(recipient, "Hello").await;
    pm.close().await;
    let _ = reader.await;
    let _submission = result?;
    Ok(())
}
```

`PmSubmission` means the socket write succeeded. Chatango supplies no positive
PM delivery receipt. The library does not invent a receipt or wait through an
artificial refusal window. Server notices remain `PmEvent::SendWarning` events;
they are not treated as a receipt for a particular PM.

`get_presence`, `lookup_account`, `list_contacts`, `add_contact`, and
`remove_contact` wait for their matching replies without taking over the event
reader. Original replies remain available as events. Requests for different
accounts can overlap; requests with the same account and reply family are
serialized because Chatango supplies no unique request identifier.

Presence queries do not add or remove friends. Presence minutes and a friend's
absolute last-active timestamp retain their separate meanings.

## Sending restrictions

| Server frame | Room event | Effect |
| --- | --- | --- |
| `show_fw` | `FloodWarning` | Exposes the flood warning; does not invent a ban or delivery result. |
| `show_tb:900` | `FloodRestricted { remaining }` | Records a 900-second sending restriction. |
| `tb:805` | `FloodRestrictionRemaining { remaining }` | Updates the remaining restriction to 805 seconds. |

The library applies these timers and Chatango's advertised slow-mode interval to
outgoing room messages. Incoming events, control requests, keepalives, and other
sessions continue. A queued message whose deadline expires before writing returns
`Timeout` and is not sent. An already-written message without confirmation returns
`DeliveryUnknown`.

## Session lifetime

`SessionOptions` controls event capacity, command capacity, operation timeout,
keepalive interval, and optional `ReconnectOptions`. Capacities and durations must
be positive. `login_with_options` accepts these settings for either kind of session.

Transient connection failures reconnect by default, with an increasing delay.
Rejected credentials, replacement by another account session, malformed protocol,
and event-buffer overflow stop the affected session. Set `reconnect: None` to
return transient connection failures without retrying. Initial connection attempts
also use this policy; cancel the login future to stop retrying.

An operation's timeout includes waiting in the command queue, writing, and any
required response. Each connection attempt has the same timeout. Unsent queued
work is discarded when its caller cancels. A written request remains internally
pending until its reply or deadline, even if its caller stops waiting. If a PM
request times out, the connection is replaced before its reply family is reused,
so a late response from the old socket cannot satisfy a new request.

Read the event stream regularly. Its buffer is bounded. Overflow closes that
session and, after buffered events have been read, returns `EventBufferOverflow`.
It does not silently drop an event or freeze other sessions. Dropping the event
receiver stops its session. `close().await` requests shutdown; command handles also
provide `status()`, and event readers provide `subscribe_status()`.

## Other Chatango behavior

Typed room operations cover moderation, participants, history, announcements,
premium status, and room settings. Moderator permission rules and wire escaping
stay in the library. Methods named `request_*` write a request and expose its reply
through events; completion of that write is not a server acknowledgement.

`request_history(request_id)` requests twenty older messages. History, completion,
exhaustion, and throttling are separate events. History request IDs correlate
completion and throttle responses; individual history messages and exhaustion do
not carry that ID. Request one batch at a time. The library does not automatically
retry history requests.

Room and PM messages preserve original server time in `sent_at`, and original
sender spelling, markup, and flags in `source`. PM source also retains its original
display-name field. Confirmation events retain the original
message under its permanent identifier. Announcements and stored announcement
settings are room content, separate from participant messages.

`user_profile`, `message_background`, `language_pack`, and room metadata reads use
asynchronous HTTPS. The library does not depend on a bot application or its database.

## Transport and development

Room WebSockets use Rustls with certificate and hostname verification. PM uses the
platform TLS backend for compatibility with Chatango's legacy PM endpoint; PM
HTTPS token acquisition uses Rustls. RFC 6455 framing and control frames use
`tokio-tungstenite`. There is no private runtime per connection and no libcurl.

For an alternate trusted transport, implement the async `RoomConnection` interface.
Its timeout method is required rather than silently falling back to an unbounded
read. `login_over` disables automatic reconnection because a supplied socket has no
replacement factory. Custom transports receive credentials and must honor their
read deadlines.

From the development workspace:

```sh
cargo test -p chatango --offline
cargo check --workspace --all-targets --offline
```

The executable and opt-in account tests use `CHATANGO_USERNAME`,
`CHATANGO_PASSWORD`, `BOT_ROOM`, and `BOT_MESSAGE` from `.env`; see
[the example configuration](.env.example). The executable reads `.env` from its
working directory. Tests prefer `.env` beside this crate's manifest and otherwise
use the parent workspace's `.env`. No particular checkout name is required.

Network-dependent account tests are ignored by default. They use explicitly
configured test credentials; the room test sends a message. Do not log credentials,
raw authenticated frames, or sensitive sender evidence.
