# Chatango

Chatango rooms and private messaging, as used by the library and its bot callers.

## Language

**Account**:
A registered Chatango identity that can participate in rooms and exchange private messages.

**Room**:
A named Chatango group conversation with its own participants, messages, settings, and moderation permissions.

**Room Session**:
An authenticated connection between an **Account** and one **Room**.
_Avoid_: Client, when referring specifically to one room connection.

**PM Session**:
An **Account**'s connection to Chatango private messaging, distinct from its **Room Sessions**.
_Avoid_: Room, when referring to private messaging.

**PM Conversation**:
A chat with one recipient inside a **PM Session**. Disconnecting a conversation releases that recipient while the **PM Session** continues.

**PM Reconnection**:
Restoration of the same **PM Session** after a temporary interruption. Rejected credentials or a competing login end the **PM Session**.

**Room Message Confirmation**:
Chatango's assignment of a permanent identifier to a message in a **Room**.
It confirms the server's message record, not that a participant has read the message.
_Avoid_: Read receipt.

**Room Delivery Unknown**:
The absence of a **Room Message Confirmation** for a submitted message.
It does not establish whether Chatango dropped the message or why confirmation is absent.
_Avoid_: Banned, rejected, when inferred only from a missing confirmation.

**PM Submission**:
A private message written through a **PM Session**, without a positive delivery acknowledgement from Chatango.
_Avoid_: Confirmed delivery, read receipt.

**Flood Warning**:
Chatango's warning that an **Account** is sending room messages too quickly.
_Avoid_: Ban, delivery confirmation.

**Flood Restriction**:
A temporary restriction on sending messages in a **Room**, with a duration or remaining time reported by Chatango.
_Avoid_: Permanent ban.

**Message Source**:
The original sender spelling, markup, and flags received with a room or private message, kept separately from its decoded text.
_Avoid_: Sanitized message, bot output.
