# RusTango

Rust support for Chatango room conversations and private messaging. Each Room
Session and PM Session owns its connection, incoming events, pending operations,
keepalives, and optional reconnection. The caller supplies a Tokio runtime.

A slow room does not stop another room or PM. Bot commands, authorization policy,
presentation choices, and persistence belong to the application.

Read the [API documentation](https://yasridho.github.io/RusTango/chatango/) for
module guides, examples, and the full public interface.

## Documentation

The hosted documentation follows `main`. The `Documentation` GitHub Actions
workflow checks the rustdoc examples, builds the API reference with warnings
treated as errors, and deploys it to GitHub Pages after each push to `main`.
It can also be run manually from the Actions tab. Pull requests check rustdoc
through CI without publishing it.

For a new repository, select **Settings → Pages → Build and deployment → Source →
GitHub Actions** once, then run the `Documentation` workflow or push to `main`.
Subsequent deployments use GitHub's built-in token; no extra secret is needed.

To read the documentation locally, run `cargo doc --no-deps --lib --open`.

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
example reads the sample configuration in [`.env.example`](https://github.com/yasridho/RusTango/blob/main/.env.example).

The API is pre-1.0. Room delivery confirmation and PM submission have different
guarantees, described below. This is an independent client, not an official
Chatango SDK.

## Routing and presentation

Room names are always supplied by the caller. Routing uses Chatango's shard weights
and official digest overrides, with no application-specific room assignments.

Use `room::room_handle` for keys shared between room sessions and metadata.
A group page uses the ASCII DNS label in its widget. For example, the fox
emoji, its UTF-8 URL spelling and its DNS label identify one room. Both
the socket login and the group profile request carry that label. The
underscores in `-_-` remain literal. Captured widget fixtures in
`src/room.rs` and `src/client/resources.rs` cover both paths. User profile
lookups retain their account syntax.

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

PM can connect directly with account credentials. Give the room and PM
`SessionOptions` clones of one `LoginSession::new(account)` to share the
server-issued `session_id` in memory. Room authentication and PM `seller_name`
updates populate it. Each PM login still obtains its own HTTP token.
The login frame is `tlogin:<token>:2[:<session_id>]` terminated by NUL.
Without an identifier the optional field is omitted. The live login test is opt-in.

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

    let result = pm.send_chat_message(recipient, "Hello").await;
    pm.close().await;
    let _ = reader.await;
    let _submission = result?;
    Ok(())
}
```

`PmSubmission` confirms a local socket write. Chatango provides no positive
PM delivery receipt. Server notices are available as `PmEvent::SendWarning`.

After authentication, call `pm.handle().initialize_lists().await?` to request
the initial contact list and PM settings. The call completes after writing
`wl` and `settings`. Each subscription is sent once per socket, even if a
concurrent `list_contacts` call already requested `wl`. Repeat initialization
after `PmEvent::Reconnected`. The replies arrive independently as
`PmEvent::ContactList` and `PmEvent::Settings`. Each settings event contains
only the recognized fields in that reply. No account preferences are changed.

The browser also reads directory visibility via a separate HTTP request to
`/flashset`. That read belongs to its privacy controls. The library uses the
PM socket for messaging and fetches public mini-profiles only on request.

Use `send_chat_message` to open a conversation, track a new recipient, check the
block list, submit one escaped message and send `disconnect` for that account.
`send_chat_message` keeps reading the socket for up to one second after writing.
A send warning during that interval returns `ClientError::DeliveryRejected` and
remains available as an event. Warnings apply to the socket and carry no
message ID. Avoid mixing raw sends with conversation sends on that socket
when interpreting warnings.

Use `lookup_and_disconnect` for a one-shot account check. Both release the
conversation on the shared socket. `send_message` writes directly for callers
that manage their own conversation setup.

`enable_idle_reporting` starts a 60-second inactivity timer. The session sends
`idle:0` once when the timer expires and `idle:1` on renewed activity.
`IdleUpdate` describes a peer and leaves the local timer alone.

`get_presence`, `lookup_account`, `add_contact`, and
`remove_contact` wait for their matching replies without taking over the event
reader. Original replies remain available as events. Requests for different
accounts can overlap; requests with the same account and reply family are
serialized because Chatango supplies no unique request identifier.

`list_contacts` requests the initial friend list once per connection, then reads
the state maintained by contact additions, removals, status changes and idle
events. Chatango can ignore repeated `wl` requests; reading this synchronized
state avoids waiting for a second reply. Concurrent initial reads share one
request. Reconnection discards the old state and the next read requests a fresh
snapshot. Cached reads do not invent incoming events. Idle minutes retain the
last server report; `get_presence` makes a fresh query for an account.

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

### PM recovery contract

Split the inbox once. Keep a single reader draining events while cloned handles
submit commands. Subscribe to status before checking its current value. During
transient retry, use the attempt number and error variant from `Reconnecting`.
The first wait uses the configured initial delay. Repeated replacement attempts
vary over the last 20% of each doubled delay, within the initial and maximum
bounds. Initial login retains its existing schedule. A rejected login or
`SessionReplaced` ends the session. Resolve the account conflict before relogin.

`Connected` is set before the ordered `Reconnected` event becomes readable.
A later failure can supersede that status. Count sockets from one, advancing
on each `Reconnected`, and compare with `PmHandle::connection_generation()`
before applying buffered setup replies. Watch updates can coalesce. The
contact snapshot resets on replacement. Outgoing PMs are submitted once.
A successful write confirms local submission only.

Keepalive writes use the operation deadline or the earliest active reply
deadline, whichever comes first. Quiet sockets can remain connected. WebSocket
control frames are handled by the transport. The empty Chatango keepalive
has no verified response deadline. A stalled write or expired query causes
replacement under the configured retry policy.

Unknown extensions are ignored. Malformed known messages, contact updates
and correlated replies close the session with `Protocol`, since skipping one
can lose content or misroute a later reply. For diagnostics use
`PmHandle::protocol_failure_family()`, which returns a static category for
recognized parser failures. Drain buffered events before handling the terminal
cause. After overflow assume an event gap. Await `close()` before starting
another login, or use `close_with_timeout` to abort a stalled driver after a
grace period. Existing session options and error variants remain compatible.

## Other Chatango behavior

Typed room operations cover moderation, participants, history, announcements,
premium status, and room settings. Moderator permission rules and wire escaping
stay in the library. Room methods named `request_*` write a request and expose its reply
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

## Public account metadata and resource URLs

A session can apply the account's saved font and name colors by assigning the
returned `MessageStyle` to `SessionOptions::message_style`. The library escapes
plain text, places name-color tags before font tags, and preserves intentional
leading font markup. A stored background uses `MessageStyle::background_enabled`
and the session's `set_background_mode`; the server controls the actual saved
background image/color and entitlement.

PM `request_block_list`, `block_account`, and `unblock_account` write the
corresponding commands and expose block-list and unblocked events. A user's
offline `connect` response cannot establish whether that user has blocked
the authenticated account. Moderator logs are available through
`RoomHandle::request_moderator_actions` and `RoomEvent::ModeratorActions`, subject
to the room's permission mask.

`premium_expiration(account)` reads the reported expiration from public premium
metadata, preferring a date supplied by `/isprem` and falling back to the
`<d>` timestamp in the account's public mini-profile. This keeps category-only
premium responses separate from the availability of expiration history.

`premium_status(account)` and `message_style(account)` are independent async HTTP
reads. They need no room, PM login, credentials, or environment configuration.
Public reads share a connection pool and at most 16 concurrent requests. Each
request has a ten-second deadline including capacity waiting and body reads,
at most three redirects, and a 1 MiB response limit. Cancelling a read releases
its capacity. No room command queue or PM reply family is used.

```no_run
use chatango::client::{
    message_style, premium_status, profile_resources, uploaded_image_urls,
    ClientError, PremiumStatus, UploadedImageUrls,
};

async fn inspect_account(account: &str) -> Result<(), ClientError> {
    let (premium, saved_style) = tokio::try_join!(
        premium_status(account),
        message_style(account),
    )?;

    if premium.status == PremiumStatus::GiftRecipient {
        // Chatango reports active gifted premium. Expiration may still be absent.
    }
    let _known_active_state = premium.status.is_active(); // Option<bool>
    let _expiration_unix_seconds = premium.expires_at;

    // This explicitly chooses Chatango defaults when no saved file is available.
    // Reading preferences never changes formatting on outgoing sends.
    let _style = saved_style.unwrap_or_default();
    let _resources = profile_resources(account)?; // Pure URL construction.
    Ok(())
}

let images = uploaded_image_urls("bot", "23")?;
assert_eq!(UploadedImageUrls::from_url(&images.thumbnail_url), Some(images));
# Ok::<(), ClientError>(())
```

`PremiumInfo` retains the server category and optional whole Unix-second expiry.
Payer (`200`) and gift recipient (`210`) are active. Never-premium (`100`) and
expired payer/gift recipient (`101`/`111`) are inactive. Unavailable (`0`) and
unknown codes have an unknown active state. `status.code()` preserves the numeric
value. Missing or zero expiry is `None`; it does not mean lifetime premium. Socket
events use the same value in `RoomEvent::Premium(info)` and `PmEvent::Premium(info)`.

`message_style` returns `None` for HTTP 404 or the content service's JPEG
placeholder, including an HTTP 200 JPEG at a `.json` URL. Valid JSON is merged
over Chatango's defaults with known field types checked and additional fields
retained. Malformed JSON, HTML errors, other HTTP errors and network failures stay
errors. The library never silently applies these settings to a room or PM send.

`profile_resources` builds canonical mini-profile, full-image, thumbnail,
message-style, background and stylesheet URLs. It normalizes the caller's handle
and applies Chatango's special sharding rule. Full images use `fp.chatango.com`;
other profile resources use `ust.chatango.com`. URLs describe locations, not a
guarantee that a resource exists or is enabled.

`uploaded_image_urls` uses the separate upload path and retains decimal image IDs
exactly. `UploadedImageUrls::from_url` accepts canonical thumbnail or full-size
upload URLs and returns the HTTPS pair. It rejects other hosts, credentials,
nondefault ports, query strings, fragments and mismatched account initials.

`MessageBackground::recording_revision` retains the positive `hasrec` value, with
missing or zero represented by `None`. Its stored units are not assumed, so it is
not automatically converted to a date or recording-enabled flag.
`MessageBackground::video_url()` returns the historical AV recording link when
`is_video` is set. `recording_url` constructs the original Flash client path
on `m1.chatango.com` independently of the flag. These are legacy HTTP links;
the library does not download the recording or verify its availability.

### Migrating from 0.1 to 0.2

Replace `Premium { expires_at }` event matches with `Premium(info)`, then read
`info.status` and `info.expires_at`. Replace `MessageBackground::has_recording`
with `recording_revision`; the old boolean discarded timestamp metadata. Public
reads can now return `ClientError::ResponseTooLarge { limit }`.

The [optional capability assessment](https://github.com/yasridho/RusTango/blob/main/ROADMAP.md) records what remains separate
from these public reads and which protocol details still need verification.

To run the read-only live metadata check, provide a public account that has
profile and background metadata:

```sh
BOT_PROFILE_ACCOUNT=your_account cargo test --test live_metadata -- --ignored
```

This test reads the account from the process environment and needs no password.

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
[the example configuration](https://github.com/yasridho/RusTango/blob/main/.env.example). The executable reads `.env` from its
working directory. Tests prefer `.env` beside this crate's manifest and otherwise
use the parent workspace's `.env`. No particular checkout name is required.

Network-dependent account tests are ignored by default. They use explicitly
configured test credentials; the room test sends a message. Do not log credentials,
raw authenticated frames, or sensitive sender evidence.
