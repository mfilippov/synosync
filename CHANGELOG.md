# Changelog

Notable changes to synosync. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.3] - 2026-12-24

### Changed

- `limits.workers` accepts up to 8 connections (the default is still 3).

### Fixed

- After a large local delete, the uploads and removes of the vanished files now
  settle: their absence on the server is re-checked within minutes instead of once
  per (hours-long) queue pass, which could never confirm it. Removing a deleted
  directory no longer re-reads the whole queue each time.
- Queued uploads of files that were never uploaded and are now deleted locally are
  dropped in bulk: one listing per folder confirms nothing waits on the server, instead
  of four requests per file - a deleted subtree of a million files takes minutes.
- A folder deleted locally before its upload is no longer created on the server; its
  queued files are dropped with it in bulk.
- A long queue no longer hides new changes until it ends: every few minutes the client
  looks for local and remote changes and applies those independent of the queue first.
- Dropping a deleted never-uploaded folder asks the server about the topmost missing
  folder, not about every folder in it.
- The log reports how many vanished uploads were dropped per minute instead of one
  warning per file; sibling files share answers about their parent folders.
- A large upload no longer fails on every attempt with "no reply after the keep-alive
  limit": keep-alives the server sends while it is still receiving the file no longer
  count toward the limit, and after the file is sent the client waits for the server
  to process it (up to 30 minutes, by file size).
- The local scan no longer stats every file twice for its symlink check, only each
  directory: on a large Windows tree the walk is several times faster.
- The local scan reads files that need hashing in parallel (up to 8 at a time), so a
  first pass over many new files is several times faster.
- A local scan running longer than a minute logs its progress and why it re-reads
  files (untracked, changed size or mtime, or the periodic re-hash).
- `status` answers fast with a large backlog: it looks up only the failing operations
  instead of decoding the whole queue, and its unresolved-conflict count decodes only
  records that can be in conflict.
- A queue drain logs where its time goes once a minute: scheduling waits, each upload
  turn (probe, read, send, commit, ack) and the database's write costs.
- A mass delete no longer waits for two database commits per file: removes finishing
  together share one.
- Reading the event log after a mass upload or delete no longer commits to the database once
  per event, which took 11 s per 2000 events; the queue also pauses for a smaller share of
  the time while it drains.
- With `log_level` set to debug, the log reports once a minute how long the server takes
  per request type.
- A folder renamed on the server while its creation was still queued here no longer
  risks staying under its old name.

## [0.1.2] - 2026-12-17

### Fixed

- After an outage the daemon re-dials every connection that sat idle through it,
  instead of losing one sync pass to each; `synosync sync` retries a lost connection
  at once; a long re-dial logs progress every 15 minutes.

## [0.1.1] - 2026-11-25

### Security

- Built with Go 1.27.4 (fixes GO-2026-6859 in the standard library; synosync does not
  call the affected code) and current dependencies.

### Fixed

- `status` names an operation that failed and waits for its retry, with the reason,
  from its first failure, and shows a held change poll and failed polls instead of an
  ageing `last reply`; stuck entries always carry a reason line (#6).
- `status` no longer flags a failed poll right after a recovery, and the log carries
  the unclassified failure each "see synosync log" points to.
- A `go install` build spells its version as a release build does (`v0.1.0`, not
  `0.1.0`).

## [0.1.0] - 2026-10-17

First public release: a two-way Synology Drive sync client for Linux, macOS and
Windows, TLS only, in pure Go. Diverged changes are kept as `_Conflict` copies;
selective sync starts from the official client's defaults; a daemon with service
units; signed, attested release archives. See README.md.
