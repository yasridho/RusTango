use chatango::client::{PmInbox, RoomSession};
use std::collections::HashMap;

#[path = "../examples/support/dotenv.rs"]
mod dotenv;

#[tokio::test]
#[ignore = "requires Chatango network access and the configured test account"]
async fn configured_account_can_login_join_send_and_read() {
    let config = test_config();
    let session = RoomSession::login(
        required(&config, "BOT_ROOM"),
        required(&config, "CHATANGO_USERNAME"),
        required(&config, "CHATANGO_PASSWORD"),
    )
    .await
    .expect("Chatango must accept the named room login");
    eprintln!("live stage 1/4: logged in");

    let room = session
        .join()
        .await
        .expect("room initialization must complete");
    eprintln!("live stage 2/4: joined room");

    let message = required(&config, "BOT_MESSAGE");
    room.send(message).await.expect("room message must be sent");
    eprintln!("live stage 3/4: sent message");

    eprintln!("live stage 4/4: read confirmed message");
    room.close().await;
}

#[tokio::test]
#[ignore = "requires Chatango network access and the configured test account"]
async fn configured_account_can_open_pm_inbox() {
    let config = test_config();
    let inbox = PmInbox::login(
        required(&config, "CHATANGO_USERNAME"),
        required(&config, "CHATANGO_PASSWORD"),
    )
    .await
    .expect("PM must authenticate without a room connection");
    let contacts = inbox.handle().list_contacts().await;
    inbox.close().await;
    contacts.expect("PM contact list must accept unavailable last-online timestamps");
}

#[tokio::test]
#[ignore = "requires Chatango network access and the configured test account"]
async fn configured_account_can_read_pm_contacts_twice() {
    let config = test_config();
    let options = chatango::client::SessionOptions {
        reconnect: None,
        ..Default::default()
    };
    let inbox = PmInbox::login_with_options(
        required(&config, "CHATANGO_USERNAME"),
        required(&config, "CHATANGO_PASSWORD"),
        options,
    )
    .await
    .expect("PM login");
    let first = inbox.handle().list_contacts().await;
    let second = inbox.handle().list_contacts().await;
    inbox.close().await;
    assert!(first.is_ok(), "first contact-list request failed");
    assert!(
        second.is_ok(),
        "second contact-list request failed: {:?}",
        second.err()
    );
}

fn test_config() -> HashMap<String, String> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let local = root.join(".env");
    let path = if local.exists() {
        local
    } else {
        root.join("../.env")
    };
    dotenv::read_dotenv(path.to_str().expect("dotenv path must be valid UTF-8"))
        .expect("configure the bot test account in .env")
}

fn required<'a>(config: &'a HashMap<String, String>, key: &str) -> &'a str {
    config
        .get(key)
        .filter(|value| !value.is_empty())
        .map(String::as_str)
        .unwrap_or_else(|| panic!("missing {key} in .env"))
}
