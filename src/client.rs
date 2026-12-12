//! Asynchronous Chatango room and private-message sessions.
//!
//! Each session owns its socket reader, keepalives and pending operations. Clone a
//! command handle and retain one ordered event receiver. Room sends wait for a
//! permanently identified server echo; PM sends return only a submission result.
mod protocol;
mod session;

pub use protocol::{
    language_pack, message_background, user_profile, AccountLookup, AnnouncementSettings,
    BanRecord, ClientError, DeliveryRejection, LanguagePack, MessageBackground, ModerationTarget,
    ModeratorOperation, ModeratorPermission, ModeratorPermissions, ParticipantChangeKind,
    PmContact, PmContactState, PmEvent, Presence, PresenceState, ProfileLocation, RoomAccessMode,
    RoomAnnouncement, RoomConnection, RoomEvent, RoomMetadata, RoomModerator, RoomObservation,
    RoomParticipant, RoomRole, RoomSettings, UserProfile, WidgetLanguage,
};
pub use session::{
    send_room_message, ConnectionStatus, Delivery, JoinedRoom, PmHandle, PmInbox, PmSubmission,
    ReconnectOptions, RoomHandle, RoomSession, RoomState, SessionEvents, SessionOptions,
};
