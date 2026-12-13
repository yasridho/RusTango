# Optional Chatango capabilities

The current library supports room/PM sessions, public mini profiles, room
metadata, message backgrounds, premium status, saved message styles, and resource
URL construction. Additional Chatango behavior belongs in explicit optional
modules when its contract is verified.

| Capability | Assessment | Required evidence before implementation |
| --- | --- | --- |
| Richer profiles | Mini profiles and stylesheet/image locations are covered. Additional `mod2.xml` content and full-profile text need separate readers. | Establish extra-module encoding and `t` semantics; verify full-profile POST authentication and empty/error responses. Do not interpret profile timestamps as user activity. |
| Members discovery (`/search`) | An optional authenticated discovery interface, separate from exact-account PM lookup. | Verify credential handling, filters, positional paging, `unsafe`/`overload` outcomes and presence enrichment against controlled production requests. |
| MessageCatcher (`i0`) | A separate session protocol, not part of each room's lifecycle or public HTTP reads. | Verify its version/login handshake and `msgcount`/`msg` behavior, authentication failure, cancellation and reconnect behavior. |
| Account/group provisioning | Explicit state-changing operations, with account-only partial success possible. | Verify authentication, response contracts and partial outcomes using an authorized isolated account; do not assume retries are safe. |
| Purchases and payments | Separate transaction integration; unrelated to fetching premium status. | Verify authorization, completion/partial-completion states and retry semantics. Account-sales validators are not generic account-existence checks. |

The contracts for `/iflag`, `/getprofile` and several historical service aliases
remain unresolved. Historical Flash assets do not require Flash execution in
this library. Development hosts are research inputs, not production fallbacks.

These are deliberate scope decisions, not implemented features. Public reads
remain credential-free, independent of room and PM command queues. Applications
own formatting choices, access policy, discovery preferences and persistence.
