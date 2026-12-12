# Security

This pre-1.0 client uses authenticated TLS for room WebSockets and HTTPS. The
legacy PM WebSocket uses the platform TLS implementation with certificate and
hostname verification enabled. On Linux, keep the system OpenSSL installation
patched as well as the Rust dependencies.

Run `cargo audit` and `cargo deny check advisories sources` from this repository
to check the complete locked dependency inventory. A successful dependency scan
does not establish that the source is free of vulnerabilities. Snyk Rust source
analysis requires separate Rust language support in the account; inspect the
reported coverage instead of relying on an empty findings list.

Keep credentials out of source, logs, authenticated protocol captures and bug
reports. Applications own access control, content policy and safe rendering of
untrusted messages. `source.markup` is untrusted Chatango input; do not insert it
directly into an application's HTML. The text send APIs escape markup, while
`send_markup` intentionally accepts caller-supplied Chatango formatting.

Use the repository's private vulnerability reporting feature when it is enabled.
If it is unavailable, open an issue asking for a private contact without sharing
exploit details or credentials.
