//! Bit layout of the `BIGINT` permission columns and the resolution rules.
//! Never renumber a shipped bit.
use bitflags::bitflags;
use serde::{Deserialize, Serialize};

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Permissions: i64 {
        const VIEW_CHANNEL     = 1 << 0;
        const SEND_MESSAGES    = 1 << 1;
        const READ_HISTORY     = 1 << 2;
        const MANAGE_MESSAGES  = 1 << 3;
        const MANAGE_CHANNELS  = 1 << 4;
        const MANAGE_ROLES     = 1 << 5;
        const MANAGE_SERVER    = 1 << 6;
        const KICK_MEMBERS     = 1 << 7;
        const BAN_MEMBERS      = 1 << 8;
        const CREATE_INVITE    = 1 << 9;
        const CONNECT_VOICE    = 1 << 10;
        const SPEAK            = 1 << 11;
        const STREAM_VIDEO     = 1 << 12;
        const MUTE_MEMBERS     = 1 << 13;
        const ADMINISTRATOR    = 1 << 14;
        const ATTACH_FILES     = 1 << 15;
        const ADD_REACTIONS    = 1 << 16;
        const MENTION_EVERYONE = 1 << 17;
    }
}

impl Permissions {
    /// Granted to `@everyone` in a new server.
    pub const EVERYONE_DEFAULT: Self = Self::VIEW_CHANNEL
        .union(Self::SEND_MESSAGES)
        .union(Self::READ_HISTORY)
        .union(Self::CREATE_INVITE)
        .union(Self::CONNECT_VOICE)
        .union(Self::SPEAK)
        .union(Self::STREAM_VIDEO)
        .union(Self::ATTACH_FILES)
        .union(Self::ADD_REACTIONS);

    /// What a participant of a direct message may do.
    pub const DIRECT_MESSAGE: Self = Self::EVERYONE_DEFAULT.difference(Self::CREATE_INVITE);

    /// Lost in a 1:1 DM when either side has blocked the other.
    pub const BLOCKABLE: Self = Self::SEND_MESSAGES
        .union(Self::ATTACH_FILES)
        .union(Self::ADD_REACTIONS)
        .union(Self::CONNECT_VOICE)
        .union(Self::SPEAK)
        .union(Self::STREAM_VIDEO);

    /// Server-wide powers that a channel overwrite must not carry.
    pub const SERVER_ONLY: Self = Self::ADMINISTRATOR
        .union(Self::MANAGE_SERVER)
        .union(Self::KICK_MEMBERS)
        .union(Self::BAN_MEMBERS);
}

#[derive(Debug, Clone, Copy)]
pub struct Overwrite {
    pub allow: Permissions,
    pub deny: Permissions,
}

impl Overwrite {
    fn apply(self, p: Permissions) -> Permissions {
        p.difference(self.deny).union(self.allow)
    }
}

/// Server-level permissions: `@everyone` plus every assigned role.
pub fn server_permissions(
    is_owner: bool,
    everyone: Permissions,
    roles: impl IntoIterator<Item = Permissions>,
) -> Permissions {
    let base = roles.into_iter().fold(everyone, Permissions::union);
    if is_owner || base.contains(Permissions::ADMINISTRATOR) {
        Permissions::all()
    } else {
        base
    }
}

/// Channel-level permissions. Order: `@everyone`, then all roles together, then the member.
pub fn channel_permissions(
    base: Permissions,
    everyone: Option<Overwrite>,
    roles: impl IntoIterator<Item = Overwrite>,
    member: Option<Overwrite>,
) -> Permissions {
    if base.contains(Permissions::ADMINISTRATOR) {
        return Permissions::all();
    }
    let mut p = everyone.map_or(base, |o| o.apply(base));
    let combined = roles.into_iter().fold(
        Overwrite { allow: Permissions::empty(), deny: Permissions::empty() },
        |a, o| Overwrite { allow: a.allow | o.allow, deny: a.deny | o.deny },
    );
    p = combined.apply(p);
    if let Some(o) = member {
        p = o.apply(p);
    }
    if p.contains(Permissions::VIEW_CHANNEL) { p } else { Permissions::empty() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Permissions as P;

    fn ow(allow: P, deny: P) -> Overwrite {
        Overwrite { allow, deny }
    }

    #[test]
    fn owner_and_admin_get_everything() {
        assert_eq!(server_permissions(true, P::empty(), []), P::all());
        assert_eq!(server_permissions(false, P::empty(), [P::ADMINISTRATOR]), P::all());
        let deny_all = Some(ow(P::empty(), P::all()));
        assert_eq!(channel_permissions(P::all(), deny_all, [], None), P::all());
    }

    #[test]
    fn role_allow_beats_role_deny_and_everyone_deny() {
        let p = channel_permissions(
            P::EVERYONE_DEFAULT,
            Some(ow(P::empty(), P::SEND_MESSAGES)),
            [ow(P::empty(), P::SEND_MESSAGES), ow(P::SEND_MESSAGES, P::empty())],
            None,
        );
        assert!(p.contains(P::SEND_MESSAGES));
    }

    #[test]
    fn member_overwrite_wins() {
        let p = channel_permissions(
            P::EVERYONE_DEFAULT,
            None,
            [ow(P::SEND_MESSAGES, P::empty())],
            Some(ow(P::empty(), P::SEND_MESSAGES)),
        );
        assert!(!p.contains(P::SEND_MESSAGES));
        assert!(p.contains(P::VIEW_CHANNEL));
    }

    #[test]
    fn hidden_channel_grants_nothing() {
        let hidden = Some(ow(P::empty(), P::VIEW_CHANNEL));
        assert_eq!(channel_permissions(P::EVERYONE_DEFAULT, hidden, [], None), P::empty());
    }
}
