//! Read-only history and announcement frames traced in the development widget.
//!
//! See reference/chatango/dev24/README.md for the named first-party handlers.

use super::{ClientError, RoomEvent};
use std::time::Duration;

/// The first-party output window requests twenty older messages per batch.
pub(super) const HISTORY_BATCH_SIZE: u32 = 20;

/// An announcement is room-owned content, separate from a participant message.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomAnnouncement {
    pub flags: u32,
    pub group_name: String,
    /// Chatango markup, preserved without discarding colons or decoding twice.
    pub markup: String,
}

/// Stored announcement configuration returned by `getannouncement`.
#[derive(Clone, PartialEq, Eq)]
pub struct AnnouncementSettings {
    pub announcement: RoomAnnouncement,
    pub message_count_delay: u32,
    /// The wire value is seconds; the widget converts it to minutes for its UI.
    pub interval: Duration,
}

pub(super) fn parse_content_event(
    command: &str,
    fields: &str,
) -> Result<Option<RoomEvent>, ClientError> {
    let event = match command {
        "gotmore" => RoomEvent::HistoryBatchComplete {
            request_id: number(fields.split(':').next().unwrap_or(""))?,
        },
        "nomore" => RoomEvent::HistoryExhausted,
        "climited" => {
            // The widget only interprets this as a history limit for get_more.
            let mut parts = fields.split(':');
            let retry_at = parts.next().ok_or(ClientError::Protocol)?;
            if parts.next() != Some("get_more") {
                return Ok(None);
            }
            let _batch_size = parts.next().ok_or(ClientError::Protocol)?;
            let request_id = parts.next().ok_or(ClientError::Protocol)?;
            RoomEvent::HistoryRequestLimited {
                request_id: number(request_id)?,
                retry_at_millis: number(retry_at)?,
            }
        }
        "annc" => {
            // GroupAnnouncementData ignores content after the first CRLF.
            let fields = fields.split("\r\n").next().unwrap_or("");
            let mut parts = fields.splitn(3, ':');
            RoomEvent::Announcement(RoomAnnouncement {
                flags: number(parts.next().ok_or(ClientError::Protocol)?)?,
                group_name: parts.next().ok_or(ClientError::Protocol)?.to_owned(),
                markup: parts.next().ok_or(ClientError::Protocol)?.to_owned(),
            })
        }
        "getannc" if fields.split(':').next() == Some("none") => {
            RoomEvent::AnnouncementSettings(None)
        }
        "getannc" => {
            let mut parts = fields.splitn(5, ':');
            let flags = number(parts.next().ok_or(ClientError::Protocol)?)?;
            let group_name = parts.next().ok_or(ClientError::Protocol)?.to_owned();
            let message_count_delay = number(parts.next().ok_or(ClientError::Protocol)?)?;
            let interval = Duration::from_secs(number(parts.next().ok_or(ClientError::Protocol)?)?);
            let markup = parts.next().ok_or(ClientError::Protocol)?.to_owned();
            RoomEvent::AnnouncementSettings(Some(AnnouncementSettings {
                announcement: RoomAnnouncement {
                    flags,
                    group_name,
                    markup,
                },
                message_count_delay,
                interval,
            }))
        }
        _ => return Ok(None),
    };
    Ok(Some(event))
}

fn number<T: std::str::FromStr>(field: &str) -> Result<T, ClientError> {
    field.parse().map_err(|_| ClientError::Protocol)
}
