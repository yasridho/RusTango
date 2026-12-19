use std::collections::BTreeMap;

/// One owner-configurable moderator capability from Chatango's room protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum ModeratorPermission {
    EditModerators = 2,
    EditBadgeVisibility = 4,
    EditBannedContent = 8,
    EditChatRestrictions = 16,
    EditRoom = 32,
    SeeUserCounter = 64,
    SeeModeratorChannel = 128,
    SeeModeratorActions = 256,
    EditAutoModeration = 512,
    EditAnnouncement = 1_024,
    BypassSendingLimitations = 8_192,
    SeeIps = 16_384,
    CloseRoom = 32_768,
    CanBroadcast = 65_536,
    DisplayStaffBadge = 262_144,
    UnbanAll = 1_048_576,
}

impl ModeratorPermission {
    pub const ALL: [Self; 16] = [
        Self::EditModerators,
        Self::EditBadgeVisibility,
        Self::EditBannedContent,
        Self::EditChatRestrictions,
        Self::EditRoom,
        Self::SeeUserCounter,
        Self::SeeModeratorChannel,
        Self::SeeModeratorActions,
        Self::EditAutoModeration,
        Self::EditAnnouncement,
        Self::BypassSendingLimitations,
        Self::SeeIps,
        Self::CloseRoom,
        Self::CanBroadcast,
        Self::DisplayStaffBadge,
        Self::UnbanAll,
    ];

    pub const fn bit(self) -> u32 {
        self as u32
    }

    /// Permissions that make a moderator an administrator in the first-party UI.
    pub const fn is_administrator_only(self) -> bool {
        matches!(
            self,
            Self::EditModerators
                | Self::EditBadgeVisibility
                | Self::EditChatRestrictions
                | Self::EditRoom
                | Self::EditAnnouncement
                | Self::CloseRoom
        )
    }
}

/// Chatango's complete bit mask for one room moderator.
///
/// Unknown and server-maintained bits are retained when this value is read, so
/// callers can toggle one permission and write the mask back without erasing
/// badge state maintained by Chatango.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ModeratorPermissions(u32);

impl ModeratorPermissions {
    const MOD_ICON_VISIBLE: u32 = 131_072;
    const STAFF_ICON_VISIBLE: u32 = 524_288;
    const ADMINISTRATOR_BITS: u32 = ModeratorPermission::EditModerators.bit()
        | ModeratorPermission::EditBadgeVisibility.bit()
        | ModeratorPermission::EditChatRestrictions.bit()
        | ModeratorPermission::EditRoom.bit()
        | ModeratorPermission::EditAnnouncement.bit()
        | ModeratorPermission::CloseRoom.bit();
    const OWNER_WRITABLE_BITS: u32 = ModeratorPermission::EditModerators.bit()
        | ModeratorPermission::EditBadgeVisibility.bit()
        | ModeratorPermission::EditBannedContent.bit()
        | ModeratorPermission::EditChatRestrictions.bit()
        | ModeratorPermission::EditRoom.bit()
        | ModeratorPermission::SeeUserCounter.bit()
        | ModeratorPermission::SeeModeratorChannel.bit()
        | ModeratorPermission::SeeModeratorActions.bit()
        | ModeratorPermission::EditAutoModeration.bit()
        | ModeratorPermission::EditAnnouncement.bit()
        | ModeratorPermission::BypassSendingLimitations.bit()
        | ModeratorPermission::SeeIps.bit()
        | ModeratorPermission::CloseRoom.bit()
        | ModeratorPermission::CanBroadcast.bit()
        | ModeratorPermission::DisplayStaffBadge.bit()
        | ModeratorPermission::UnbanAll.bit();
    const WRITE_BACK_BITS: u32 =
        Self::OWNER_WRITABLE_BITS | Self::MOD_ICON_VISIBLE | Self::STAFF_ICON_VISIBLE;

    /// Permissions selected by the first-party UI when granting `EditModerators`.
    /// Existing server masks can omit some of these permissions.
    ///
    /// The first-party moderator editor grants this complete bundle when the
    /// owner enables “Add and remove mods” and removes `EditModerators` when
    /// any member of the bundle is disabled.
    pub const EDIT_MODERATOR_DEPENDENCIES: Self = Self(
        ModeratorPermission::SeeModeratorChannel.bit()
            | ModeratorPermission::SeeModeratorActions.bit()
            | ModeratorPermission::SeeUserCounter.bit()
            | ModeratorPermission::EditBannedContent.bit()
            | ModeratorPermission::UnbanAll.bit()
            | ModeratorPermission::EditAutoModeration.bit()
            | ModeratorPermission::BypassSendingLimitations.bit()
            | ModeratorPermission::SeeIps.bit()
            | ModeratorPermission::CanBroadcast.bit()
            | ModeratorPermission::DisplayStaffBadge.bit(),
    );

    /// The defaults selected by Chatango's “Moderator” option.
    pub const MODERATOR_DEFAULT: Self = Self(
        ModeratorPermission::SeeModeratorChannel.bit()
            | ModeratorPermission::SeeModeratorActions.bit()
            | ModeratorPermission::SeeUserCounter.bit()
            | ModeratorPermission::SeeIps.bit()
            | ModeratorPermission::CanBroadcast.bit(),
    );

    /// The defaults selected by Chatango's “Administrator” option.
    /// `EditModerators` remains a separate, limited permission in Chatango's UI.
    pub const ADMINISTRATOR_DEFAULT: Self = Self(
        ModeratorPermission::SeeModeratorChannel.bit()
            | ModeratorPermission::SeeModeratorActions.bit()
            | ModeratorPermission::SeeUserCounter.bit()
            | ModeratorPermission::EditBadgeVisibility.bit()
            | ModeratorPermission::EditBannedContent.bit()
            | ModeratorPermission::EditChatRestrictions.bit()
            | ModeratorPermission::EditRoom.bit()
            | ModeratorPermission::UnbanAll.bit()
            | ModeratorPermission::EditAutoModeration.bit()
            | ModeratorPermission::EditAnnouncement.bit()
            | ModeratorPermission::BypassSendingLimitations.bit()
            | ModeratorPermission::SeeIps.bit()
            | ModeratorPermission::CanBroadcast.bit()
            | ModeratorPermission::DisplayStaffBadge.bit(),
    );

    pub const fn empty() -> Self {
        Self(0)
    }

    /// Retains all protocol bits, including server-maintained badge state.
    pub const fn from_bits_retain(bits: u32) -> Self {
        Self(bits)
    }

    pub const fn bits(self) -> u32 {
        self.0
    }

    pub const fn contains(self, permission: ModeratorPermission) -> bool {
        self.0 & permission.bit() != 0
    }

    /// Applies one owner-configurable permission using Chatango's first-party
    /// moderator-editor rules.
    ///
    /// Enabling `EditModerators` grants its required extended bundle. Removing
    /// any member of that bundle revokes `EditModerators`. Removing
    /// `EditModerators` itself deliberately retains the independent bundle
    /// permissions, including `UnbanAll`, just as Chatango's editor does.
    pub fn set(&mut self, permission: ModeratorPermission, enabled: bool) {
        if enabled {
            let newly_enabled = !self.contains(permission);
            self.0 |= permission.bit();
            if permission == ModeratorPermission::EditModerators && newly_enabled {
                self.0 |= Self::EDIT_MODERATOR_DEPENDENCIES.0;
            }
        } else {
            self.0 &= !permission.bit();
            if Self::EDIT_MODERATOR_DEPENDENCIES.contains(permission) {
                self.0 &= !ModeratorPermission::EditModerators.bit();
            }
        }
    }

    pub fn insert(&mut self, permission: ModeratorPermission) {
        self.set(permission, true);
    }

    pub fn remove(&mut self, permission: ModeratorPermission) {
        self.set(permission, false);
    }

    pub const fn is_administrator(self) -> bool {
        self.0 & Self::ADMINISTRATOR_BITS != 0
    }

    pub fn iter(self) -> impl Iterator<Item = ModeratorPermission> {
        ModeratorPermission::ALL
            .into_iter()
            .filter(move |permission| self.contains(*permission))
    }

    /// Returns the permissions missing from Chatango's required
    /// `EditModerators` bundle. An empty result means the mask is valid.
    pub const fn missing_edit_moderator_dependencies(self) -> Self {
        if self.contains(ModeratorPermission::EditModerators) {
            Self(Self::EDIT_MODERATOR_DEPENDENCIES.0 & !self.0)
        } else {
            Self::empty()
        }
    }

    /// Missing UI-bundle permissions introduced by an update. Existing
    /// server-supplied omissions are preserved rather than silently granted.
    pub const fn newly_missing_edit_moderator_dependencies(self, previous: Self) -> Self {
        Self(
            self.missing_edit_moderator_dependencies().0
                & !previous.missing_edit_moderator_dependencies().0,
        )
    }

    pub const fn has_valid_edit_moderator_dependencies(self) -> bool {
        self.missing_edit_moderator_dependencies().0 == 0
    }

    pub(crate) const fn can_write_back(self) -> bool {
        self.0 & !Self::WRITE_BACK_BITS == 0
    }
}

impl FromIterator<ModeratorPermission> for ModeratorPermissions {
    fn from_iter<T: IntoIterator<Item = ModeratorPermission>>(permissions: T) -> Self {
        let mut result = Self::empty();
        for permission in permissions {
            result.insert(permission);
        }
        result
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomModerator {
    pub account: String,
    pub permissions: ModeratorPermissions,
}

impl RoomModerator {
    pub fn is_administrator(&self) -> bool {
        self.permissions.is_administrator()
    }

    pub fn can_broadcast(&self) -> bool {
        self.permissions.contains(ModeratorPermission::CanBroadcast)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeratorOperation {
    Create,
    Update,
    Delete,
}

#[derive(Default)]
pub(crate) struct ModeratorState {
    pub(crate) records: BTreeMap<String, ModeratorPermissions>,
}

impl ModeratorState {
    pub(crate) fn parse(value: &str) -> Self {
        let mut records = BTreeMap::new();
        for entry in value.split([';', ':']).filter(|entry| !entry.is_empty()) {
            let (account, mask) = entry.split_once(',').unwrap_or((entry, "0"));
            if account.is_empty() {
                continue;
            }
            records.insert(
                account.to_lowercase(),
                ModeratorPermissions::from_bits_retain(mask.parse::<u32>().unwrap_or(0)),
            );
        }
        Self { records }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_current_widget_masks() {
        assert_eq!(ModeratorPermissions::MODERATOR_DEFAULT.bits(), 82_368);
        assert_eq!(
            ModeratorPermissions::ADMINISTRATOR_DEFAULT.bits(),
            1_402_876
        );
    }

    #[test]
    fn permission_sets_are_mutable_and_iterable() {
        let mut permissions = [
            ModeratorPermission::SeeIps,
            ModeratorPermission::CanBroadcast,
        ]
        .into_iter()
        .collect::<ModeratorPermissions>();
        permissions.insert(ModeratorPermission::EditRoom);
        permissions.remove(ModeratorPermission::SeeIps);

        assert!(permissions.is_administrator());
        assert_eq!(
            permissions.iter().collect::<Vec<_>>(),
            [
                ModeratorPermission::EditRoom,
                ModeratorPermission::CanBroadcast
            ]
        );
    }

    #[test]
    fn parsing_retains_protocol_and_badge_state_bits() {
        let state = ModeratorState::parse("Alice,196608;bob,16");
        let alice = state.records["alice"];
        assert!(alice.contains(ModeratorPermission::CanBroadcast));
        assert!(alice.can_write_back());
        assert_eq!(alice.bits(), 196_608);
    }

    #[test]
    fn edit_moderators_requires_chatangos_extended_permission_bundle() {
        let requested = ModeratorPermissions::from_bits_retain(
            ModeratorPermissions::MODERATOR_DEFAULT.bits()
                | ModeratorPermission::EditModerators.bit()
                | ModeratorPermission::EditBannedContent.bit()
                | ModeratorPermission::EditAutoModeration.bit()
                | ModeratorPermission::DisplayStaffBadge.bit(),
        );

        assert_eq!(
            requested
                .missing_edit_moderator_dependencies()
                .iter()
                .collect::<Vec<_>>(),
            [
                ModeratorPermission::BypassSendingLimitations,
                ModeratorPermission::UnbanAll,
            ]
        );
        assert!(!requested.has_valid_edit_moderator_dependencies());
        let mut complete = ModeratorPermissions::EDIT_MODERATOR_DEPENDENCIES;
        complete.insert(ModeratorPermission::EditModerators);
        assert!(complete.has_valid_edit_moderator_dependencies());
    }

    #[test]
    fn permission_mutations_follow_chatangos_edit_mods_toggle_rules() {
        let mut permissions = ModeratorPermissions::MODERATOR_DEFAULT;
        permissions.insert(ModeratorPermission::EditModerators);
        assert!(permissions.has_valid_edit_moderator_dependencies());
        assert!(permissions.contains(ModeratorPermission::UnbanAll));
        assert!(permissions.contains(ModeratorPermission::BypassSendingLimitations));

        permissions.remove(ModeratorPermission::UnbanAll);
        assert!(!permissions.contains(ModeratorPermission::UnbanAll));
        assert!(!permissions.contains(ModeratorPermission::EditModerators));

        permissions.insert(ModeratorPermission::EditModerators);
        permissions.remove(ModeratorPermission::EditModerators);
        assert!(!permissions.contains(ModeratorPermission::EditModerators));
        assert!(permissions.contains(ModeratorPermission::UnbanAll));
    }
}
