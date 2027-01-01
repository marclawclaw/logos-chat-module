//! What an account sees and changes of a group: its name, its roles, who may
//! invite, and whether the account is still in it.
//!
//! libchat holds all of it. Each [`ChatSession`] has a copy for the read methods,
//! which [`refresh`] takes anew whenever libchat reports a change.

use logos_generic_chat::{
    AccountAddr, ChangeFailure, ConvoStatus, GroupChange, GroupMetadata, InvitePolicy, Role,
};

use crate::accounts::{self, ChatAccount, ConvoHandle, InUse};
use crate::actions::{check_can_send, check_open, non_empty, persist_chat, CoreError};
use crate::module::Client;
use crate::persistence::{ChatSession, ConversationKind};

/// What the account is in a conversation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Membership {
    /// In one that has no roles: a direct one, one kept for its history only, or a
    /// group of an older protocol.
    #[default]
    WithoutRole,
    In {
        role: Role,
        invite_policy: InvitePolicy,
    },
    Left,
    Removed,
}

impl Membership {
    /// The `own_role` of a conversation.
    pub(crate) fn role(self) -> &'static str {
        match self {
            Membership::In { role, .. } => role_str(role),
            _ => "",
        }
    }

    /// The `invite_policy` of a conversation.
    pub(crate) fn invite_policy(self) -> &'static str {
        match self {
            Membership::In { invite_policy, .. } => invite_policy_str(invite_policy),
            _ => "",
        }
    }

    /// Fails for an account that is out of the conversation.
    pub(crate) fn check_open(self) -> Result<(), CoreError> {
        match self {
            Membership::Left => Err(CoreError::Left),
            Membership::Removed => Err(CoreError::Removed),
            Membership::WithoutRole | Membership::In { .. } => Ok(()),
        }
    }
}

pub(crate) fn role_str(role: Role) -> &'static str {
    match role {
        Role::Admin => "admin",
        Role::Member => "member",
    }
}

pub(crate) fn parse_role(role: &str) -> Result<Role, CoreError> {
    match role {
        "admin" => Ok(Role::Admin),
        "member" => Ok(Role::Member),
        _ => Err(CoreError::BadArgument(format!(
            "a role is \"admin\" or \"member\", not {role:?}"
        ))),
    }
}

fn invite_policy_str(policy: InvitePolicy) -> &'static str {
    match policy {
        InvitePolicy::Everyone => "everyone",
        InvitePolicy::Admins => "admins",
    }
}

pub(crate) fn parse_invite_policy(policy: &str) -> Result<InvitePolicy, CoreError> {
    match policy {
        "everyone" => Ok(InvitePolicy::Everyone),
        "admins" => Ok(InvitePolicy::Admins),
        _ => Err(CoreError::BadArgument(format!(
            "an invite policy is \"everyone\" or \"admins\", not {policy:?}"
        ))),
    }
}

// ── The copy the read methods use ────────────────────────────────────────────

/// What libchat says of a group.
#[derive(Debug)]
pub(crate) struct Details {
    /// `None` for a group that carries none.
    metadata: Option<GroupMetadata>,
    membership: Membership,
}

impl Details {
    pub(crate) fn read(client: &Client, convo_id: &str) -> Self {
        let status = client.conversation_status(convo_id);
        let membership = if matches!(status, Ok(ConvoStatus::Closed)) {
            match client.has_left(convo_id) {
                Ok(true) => Membership::Left,
                _ => Membership::Removed,
            }
        } else if let Ok(roles) = client.group_roles(convo_id) {
            let is_admin = roles.admins.iter().any(|a| a.to_string() == client.addr());
            Membership::In {
                role: if is_admin { Role::Admin } else { Role::Member },
                invite_policy: roles.invite_policy,
            }
        } else {
            Membership::WithoutRole
        };
        let metadata = client.group_metadata(convo_id).ok();
        Self {
            metadata: metadata.map(|m| GroupMetadata::new(m.name, m.desc)),
            membership,
        }
    }

    /// Whether the account left the group or was removed from it.
    pub(crate) fn is_out(&self) -> bool {
        self.membership.check_open().is_err()
    }

    /// Takes these over into `session`, which is a group's. Returns whether any of
    /// it is news.
    pub(crate) fn apply(self, session: &mut ChatSession) -> bool {
        let of = |s: &ChatSession| (s.name.clone(), s.description.clone(), s.membership);
        let before = of(session);
        if let Some(metadata) = self.metadata {
            session.name = non_empty(&metadata.name);
            session.description = non_empty(&metadata.desc);
        }
        session.membership = self.membership;
        of(session) != before
    }
}

/// Brings the copy of the group `convo_id` up to date. Returns whether any of it
/// was news, never for a conversation that isn't a group this account holds.
pub(crate) fn refresh(account: &ChatAccount, convo_id: &str) -> bool {
    let refreshed = account.with_client(|client| {
        let details = Details::read(client, convo_id);
        // Under the client lock, so that no older reading comes after a newer one.
        account.with_display_mut(|d| {
            let Some(session) = d.state.chats.get_mut(convo_id) else {
                return Ok(false);
            };
            if session.kind != ConversationKind::Group || session.history_only {
                return Ok(false);
            }
            let is_news = details.apply(session);
            if is_news {
                persist_chat(d, convo_id)?;
            }
            Ok::<_, CoreError>(is_news)
        })
    });
    match refreshed.and_then(|refreshed| refreshed) {
        Ok(is_news) => is_news,
        // The copy has it all the same.
        Err(CoreError::Store(e)) => {
            tracing::error!("saving what a group is called failed: {e}");
            true
        }
        Err(e) => {
            tracing::warn!("reading a group's details: {e}");
            false
        }
    }
}

// ── Changing a group ─────────────────────────────────────────────────────────

/// The account `convo` names and its group's id. Fails for what isn't a group the
/// account is in.
fn open_group(convo: &ConvoHandle) -> Result<(InUse, &str), CoreError> {
    let account = accounts::find(convo.account.as_ref())?;
    check_open(&account, &convo.convo_id)?;
    let kind = account.with_display(|d| d.state.chats.get(&convo.convo_id).map(|s| s.kind));
    match kind {
        Some(ConversationKind::Group) => Ok((account, &convo.convo_id)),
        Some(ConversationKind::Direct) => Err(CoreError::NotAGroup),
        None => Err(CoreError::NotFound),
    }
}

/// Has libchat make `change` to the group, and reports that there is something new
/// to read of it.
fn change<E: Into<CoreError>>(
    convo: &ConvoHandle,
    change: impl FnOnce(&mut Client, &str) -> Result<(), E>,
) -> Result<(), CoreError> {
    let (account, convo_id) = open_group(convo)?;
    check_can_send()?;
    account
        .with_client(|client| change(client, convo_id))?
        .map_err(Into::into)?;
    crate::emit_conversation_updated(&account.handle(convo_id));
    Ok(())
}

/// Invite every installation the accounts at `peer_addresses` endorse into an
/// existing group conversation, in one commit. This installation commits the
/// add at once and sends the welcomes when it finalizes that commit, about two
/// minutes later, so the peers join some time after this returns. Until then a
/// further add from this installation fails, unless it names only current
/// members.
pub(crate) fn add_members(convo: &ConvoHandle, peer_addresses: &[&str]) -> Result<(), CoreError> {
    change(convo, |client, convo_id| {
        client.add_group_participants(convo_id, peer_addresses)
    })
}

/// Takes the accounts at `addresses` out of the group. Like an add it is a commit
/// that lands two minutes later, if no other one wins.
pub(crate) fn remove_members(convo: &ConvoHandle, addresses: &[&str]) -> Result<(), CoreError> {
    change(convo, |client, convo_id| {
        if addresses.contains(&client.addr()) {
            return Err(CoreError::RemovesSelf);
        }
        Ok(client.remove_group_participants(convo_id, addresses)?)
    })
}

/// These three are queued by libchat, which makes them again until the group holds
/// them, and reports how each ended.
pub(crate) fn set_metadata(convo: &ConvoHandle, name: &str, desc: &str) -> Result<(), CoreError> {
    change(convo, |client, convo_id| {
        client.set_group_metadata(convo_id, GroupMetadata::new(name, desc))
    })
}

pub(crate) fn set_role(convo: &ConvoHandle, address: &str, role: Role) -> Result<(), CoreError> {
    change(convo, |client, convo_id| {
        client.set_member_role(convo_id, address, role)
    })
}

pub(crate) fn set_invite_policy(
    convo: &ConvoHandle,
    policy: InvitePolicy,
) -> Result<(), CoreError> {
    change(convo, |client, convo_id| {
        client.set_invite_policy(convo_id, policy)
    })
}

/// Leaves the group for good. It is over here at once, and libchat goes on asking
/// the others to take the account out. Having left already is no error.
pub(crate) fn leave(convo: &ConvoHandle) -> Result<(), CoreError> {
    let (account, convo_id) = match open_group(convo) {
        Err(CoreError::Left) => return Ok(()),
        found => found?,
    };
    account.with_client(|client| client.leave_group(convo_id))??;
    tracing::info!("left the group {convo_id}");
    if refresh(&account, convo_id) {
        crate::emit_conversation_updated(&account.handle(convo_id));
    }
    Ok(())
}

/// The changes asked for here that the group doesn't hold yet. Like the other read
/// methods it has no error channel.
pub(crate) fn pending_changes(convo: &ConvoHandle) -> Vec<crate::GroupChange> {
    let Ok((account, convo_id)) = open_group(convo) else {
        return Vec::new();
    };
    let pending = account.with_client(|client| client.pending_group_changes(convo_id));
    match pending {
        Ok(Ok(changes)) => changes.into_iter().map(change_record).collect(),
        Ok(Err(e)) => {
            tracing::warn!("reading a group's pending changes failed: {e}");
            Vec::new()
        }
        Err(e) => {
            tracing::warn!("reading a group's pending changes: {e}");
            Vec::new()
        }
    }
}

fn change_record(change: GroupChange) -> crate::GroupChange {
    let (kind, _) = subject(&change);
    let mut record = crate::GroupChange {
        change: kind.to_owned(),
        name: None,
        description: None,
        address: None,
        role: None,
        invite_policy: None,
    };
    match change {
        GroupChange::Metadata(GroupMetadata { name, desc }) => {
            record.name = Some(name);
            record.description = Some(desc);
        }
        GroupChange::Role { account, role } => {
            record.address = Some(account.to_string());
            record.role = Some(role_str(role).to_owned());
        }
        GroupChange::InvitePolicy(policy) => {
            record.invite_policy = Some(invite_policy_str(policy).to_owned());
        }
    }
    record
}

/// A change's name in the contract, and the member it is about, empty for none.
fn subject(change: &GroupChange) -> (&'static str, String) {
    match change {
        GroupChange::Metadata(_) => ("metadata", String::new()),
        GroupChange::Role { account, .. } => ("role", account.to_string()),
        GroupChange::InvitePolicy(_) => ("invite_policy", String::new()),
    }
}

// ── What libchat reports (called from the event consumer) ────────────────────

/// Somebody changed the group, or a change asked for here is made.
pub(crate) fn record_changed(account: &ChatAccount, convo_id: &str) {
    refresh(account, convo_id);
    if is_listed(account, convo_id) {
        crate::emit_conversation_updated(&account.handle(convo_id));
    }
}

/// A change asked for here won't be made.
pub(crate) fn record_change_failed(
    account: &ChatAccount,
    convo_id: &str,
    change: &GroupChange,
    reason: &ChangeFailure,
) {
    let (change, address) = subject(change);
    tracing::warn!("a change of {change} in {convo_id} was not made: {reason}");
    if is_listed(account, convo_id) {
        let handle = account.handle(convo_id);
        crate::emit_group_change_failed(&handle, change, &address, &reason.to_string());
    }
}

const INVITE_LOST: &str = "by now only an admin can invite people to this group";

/// The accounts an invite sent here was for are not added.
pub(crate) fn record_invite_lost(account: &ChatAccount, convo_id: &str, invited: &[AccountAddr]) {
    tracing::warn!("an invite to {convo_id} was given up: only an admin may invite by now");
    if is_listed(account, convo_id) {
        let handle = account.handle(convo_id);
        for address in invited {
            crate::emit_group_change_failed(&handle, "invite", &address.to_string(), INVITE_LOST);
        }
    }
}

/// Whether the conversation is one callers see: neither unknown nor deleted.
pub(crate) fn is_listed(account: &ChatAccount, convo_id: &str) -> bool {
    account.with_display(|d| d.state.chats.contains_key(convo_id))
}
