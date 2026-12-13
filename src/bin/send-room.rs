use chatango::client::{send_room_message, ClientError};
use std::collections::HashMap;
#[path = "../../examples/support/dotenv.rs"]
mod dotenv;
use dotenv::read_dotenv;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let values = match read_dotenv(".env") {
        Ok(values) => values,
        Err(()) => fail("could not read .env"),
    };
    let username = required(&values, "CHATANGO_USERNAME");
    let password = required(&values, "CHATANGO_PASSWORD");
    let room = required(&values, "BOT_ROOM");
    let message = required(&values, "BOT_MESSAGE");

    match send_room_message(room, username, password, message).await {
        Ok(_) => println!("room message delivered"),
        Err(error) => fail(&error_name(error)),
    }
}

fn required<'a>(values: &'a HashMap<String, String>, key: &str) -> &'a str {
    values
        .get(key)
        .filter(|value| !value.is_empty())
        .map(String::as_str)
        .unwrap_or_else(|| fail(key))
}

fn error_name(error: ClientError) -> String {
    match error {
        ClientError::Room(chatango::room::SendError::RoutingDigestUnavailable) => {
            "room routing digest could not be computed".into()
        }
        ClientError::Room(_) => "invalid room or message".into(),
        ClientError::Tls => "secure randomness was unavailable for the room message ID".into(),
        ClientError::Transport {
            stage,
            code,
            message,
        } => format!("{stage} failed (transport code {code}: {message})"),
        ClientError::Protocol => "unexpected room protocol response".into(),
        ClientError::LoginDenied => "room login was denied".into(),
        ClientError::DeliveryDenied => "room send was refused".into(),
        ClientError::DeliveryRejected(reason) => {
            format!("room message was rejected: {reason:?}")
        }
        ClientError::RateLimited(delay) => {
            format!("room send was rate limited for {} seconds", delay.as_secs())
        }
        ClientError::MissingDeliveryAcknowledgement => {
            "message delivery was not acknowledged".into()
        }
        ClientError::SessionReplaced => "Chatango session was replaced".into(),
        ClientError::InvalidModeratorPermissions { missing } => format!(
            "invalid moderator permission mask; missing required bits {}",
            missing.bits()
        ),
        ClientError::InvalidCredentials => {
            "credentials contain an unsupported protocol delimiter".into()
        }
        ClientError::Io => "room connection failed".into(),
        ClientError::Timeout => "room operation timed out before submission".into(),
        ClientError::DeliveryUnknown => "room delivery is unknown; message was not resent".into(),
        ClientError::Disconnected | ClientError::Closed => "room connection ended".into(),
        ClientError::EventBufferOverflow => "room event consumer fell behind".into(),
        ClientError::QueueFull => "room command queue is full".into(),
        ClientError::InvalidSessionOptions => "invalid session options".into(),
        ClientError::ResponseTooLarge { limit } => format!("response exceeds {limit} bytes"),
    }
}

fn fail(message: &str) -> ! {
    eprintln!("room send failed: {message}");
    std::process::exit(1)
}
