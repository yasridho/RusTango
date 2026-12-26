//! Socket-local conversation setup, cleanup and activity reporting.

use super::*;

pub(super) enum PmJob {
    Lookup,
    Send(String),
}

impl PendingPmRequest {
    pub(super) fn is_relay(&self) -> bool {
        matches!(self.job, Some(PmJob::Send(_)))
    }
}

// Block-list replies don't identify a conversation. Only one outgoing relay
// can be in the opening phase on a socket. Other users' lookups still progress.
pub(super) struct OpeningChat {
    account: String,
    pub(super) pending: PendingPmRequest,
    awaiting_track: bool,
    blocked: Option<bool>,
    // After msg is on the wire we can receive a negative notice, never an ACK.
    pub(super) close_at: Option<Instant>,
}

#[derive(Default)]
pub(super) struct ConversationState {
    pub(super) opening: Option<OpeningChat>,
    recent: VecDeque<String>,
    automatic: bool,
    idle: bool,
    idle_at: Option<Instant>,
}

impl ConversationState {
    pub(super) fn enable(&mut self) {
        self.automatic = true;
        self.set_idle(false);
    }

    pub(super) fn set_idle(&mut self, idle: bool) {
        self.idle = idle;
        self.idle_at = (self.automatic && !idle).then(|| Instant::now() + Duration::from_secs(60));
    }

    pub(super) fn next_idle(&self, busy: bool) -> Option<Instant> {
        if busy || self.opening.is_some() {
            return None;
        }
        self.idle_at
    }

    pub(super) async fn activity(
        &mut self,
        inbox: &mut protocol::PmInbox,
    ) -> Result<(), ClientError> {
        if self.automatic {
            if self.idle {
                inbox.set_idle(false).await?;
            }
            self.set_idle(false);
        }
        Ok(())
    }

    // On a setup timeout or local shutdown the socket can still accept writes.
    // Bound the entire cleanup pass, regardless of how many lookups are active.
    pub(super) async fn release_jobs(
        &self,
        inbox: &mut protocol::PmInbox,
        active: &HashMap<PmRequest, PendingPmRequest>,
        wait: Duration,
    ) {
        let _ = timeout(wait, async {
            if let Some(chat) = &self.opening {
                inbox.disconnect_chat(&chat.account).await?;
            }
            for pending in active.values() {
                if let (Some(_), PmRequest::Lookup(account)) = (&pending.job, &pending.request) {
                    inbox.disconnect_chat(account).await?;
                }
            }
            Ok::<_, ClientError>(())
        })
        .await;
    }

    pub(super) fn reset(&mut self, error: &ClientError) {
        if let Some(chat) = self.opening.take() {
            let failure = if chat.close_at.is_some() {
                ClientError::DeliveryUnknown
            } else {
                error.clone()
            };
            let _ = chat.pending.response.send(Err(failure));
        }
        self.recent.clear();
        self.set_idle(false);
    }

    pub(super) fn owns(&self, account: &str) -> bool {
        self.opening
            .as_ref()
            .is_some_and(|chat| chat.account == account)
    }

    pub(super) fn busy(&self, pending: &PendingPmRequest) -> bool {
        pending.is_relay() && self.opening.is_some()
            || matches!(&pending.request, PmRequest::Lookup(name) if self.owns(name))
    }

    pub(super) async fn disconnect(
        &mut self,
        inbox: &mut protocol::PmInbox,
        account: &str,
    ) -> Result<(), ClientError> {
        self.recent.retain(|name| name != account);
        inbox.disconnect_chat(account).await
    }

    pub(super) async fn connected(
        &mut self,
        inbox: &mut protocol::PmInbox,
        pending: PendingPmRequest,
        value: PmReply,
    ) -> Result<(), ClientError> {
        let PmRequest::Lookup(account) = &pending.request else {
            return Err(ClientError::Protocol);
        };
        let registered = matches!(&value, PmReply::Lookup(AccountLookup::Registered(_)));
        let deadline = pending.deadline;
        if !pending.is_relay() || !registered || pending.response.is_closed() {
            let result = if pending.is_relay() {
                Err(ClientError::DeliveryDenied)
            } else {
                Ok(value)
            };
            let closed = timeout_at(deadline, self.disconnect(inbox, account))
                .await
                .unwrap_or(Err(ClientError::Timeout));
            let _ = pending.response.send(result);
            return closed;
        }
        let account = account.clone();
        let awaiting_track = !self.recent.contains(&account);
        self.opening = Some(OpeningChat {
            account: account.clone(),
            pending,
            awaiting_track,
            blocked: None,
            close_at: None,
        });
        timeout_at(deadline, async {
            if awaiting_track {
                inbox.track_chat(&account).await?;
            }
            inbox.request_block_list().await
        })
        .await
        .map_err(|_| ClientError::Timeout)?
    }

    pub(super) async fn observe(
        &mut self,
        event: &PmEvent,
        inbox: &mut protocol::PmInbox,
        capacity: usize,
    ) -> Result<(), ClientError> {
        let peer = match event {
            PmEvent::Message(crate::ChatEvent::LivePm(message)) => {
                self.activity(inbox).await?;
                Some(&message.sender)
            }
            PmEvent::Tracked(AccountLookup::Registered(presence)) => Some(&presence.account),
            _ => None,
        };
        if let Some(peer) = peer {
            if !self.recent.contains(peer) {
                if self.recent.len() >= capacity {
                    self.recent.pop_front();
                }
                self.recent.push_back(peer.clone());
            }
        }
        if let Some(chat) = self.opening.as_mut().filter(|chat| chat.close_at.is_none()) {
            match event {
                PmEvent::Tracked(lookup)
                    if chat.awaiting_track && chat.account == lookup.account() =>
                {
                    if !matches!(lookup, AccountLookup::Registered(_)) {
                        chat.blocked = Some(true);
                    }
                    chat.awaiting_track = false;
                    inbox.request_block_list().await?;
                }
                PmEvent::BlockList(blocked) if chat.blocked != Some(true) => {
                    chat.blocked = Some(
                        blocked
                            .iter()
                            .any(|name| name.eq_ignore_ascii_case(&chat.account)),
                    );
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn ready(&self) -> bool {
        self.opening.as_ref().is_some_and(|chat| {
            chat.close_at.is_none() && !chat.awaiting_track && chat.blocked.is_some()
        })
    }

    pub(super) async fn submit(
        &mut self,
        inbox: &mut protocol::PmInbox,
    ) -> Result<(), ClientError> {
        let Some(chat) = self.opening.take() else {
            return Ok(());
        };
        let pending = &chat.pending;
        let Some(PmJob::Send(text)) = &pending.job else {
            return Err(ClientError::Protocol);
        };
        let cancelled = pending.response.is_closed();
        let result = if cancelled || Instant::now() >= pending.deadline {
            Err(ClientError::Timeout)
        } else if chat.blocked != Some(false) {
            Err(ClientError::DeliveryDenied)
        } else {
            timeout_at(pending.deadline, inbox.send_message(&chat.account, text))
                .await
                .unwrap_or(Err(ClientError::Timeout))
        };
        if result.is_ok() {
            // The web client's send handler leaves the conversation open.
            // Poll the socket normally before performing the bot's own cleanup.
            let now = Instant::now();
            let wait =
                Duration::from_secs(1).min(pending.deadline.saturating_duration_since(now) / 2);
            self.opening = Some(OpeningChat {
                close_at: Some(now + wait),
                ..chat
            });
            return Ok(());
        }
        self.finish(inbox, chat, result).await
    }

    pub(super) async fn finish_written(
        &mut self,
        inbox: &mut protocol::PmInbox,
        result: Result<(), ClientError>,
    ) -> Result<(), ClientError> {
        if let Some(chat) = self.opening.take_if(|chat| chat.close_at.is_some()) {
            return self.finish(inbox, chat, result).await;
        }
        Ok(())
    }

    async fn finish(
        &mut self,
        inbox: &mut protocol::PmInbox,
        chat: OpeningChat,
        result: Result<(), ClientError>,
    ) -> Result<(), ClientError> {
        let pending = chat.pending;
        let cancelled = pending.response.is_closed();
        // A cleanup failure can require a new socket, but a successful write
        // is never replayed or converted into a retryable send.
        let write_error = result
            .as_ref()
            .err()
            .filter(|error| !cancelled && can_reconnect(error))
            .cloned();
        let cleanup = timeout_at(pending.deadline, self.disconnect(inbox, &chat.account))
            .await
            .unwrap_or(Err(ClientError::Timeout));
        let _ = pending.response.send(result.map(|_| PmReply::Submitted));
        write_error.map_or(cleanup, Err)
    }
}
