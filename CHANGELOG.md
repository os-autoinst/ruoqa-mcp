# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.4](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.7.3...v0.7.4) - 2026-12-30

### Other

- *(deps)* bump the cargo-minor-patch group with 3 updates
- *(deps)* bump the cargo-minor-patch group with 4 updates
- *(deps)* bump the cargo-minor-patch group with 4 updates
- *(deps)* update lockfile and fix cargo-deny failures
- *(deps)* bump rust from `8d0e82a` to `18f9769`

## [0.7.3](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.7.2...v0.7.3) - 2026-11-24

### Other

- *(deps)* bump ruoqa to 0.4.0

## [0.7.2](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.7.1...v0.7.2) - 2026-11-23

### Added

- *(get_job_log)* mark grep line numbers as relative to the tail
- let clone_job run a GitHub PR or branch's test code
- add clone_job to copy a job with changed settings

### Fixed

- bound the size of allow-listed argument values in the audit stream
- keep the audit outage accounting when the gap record cannot be stored
- restore the live audit file when reopening after rotation fails
- gate OTLP-only audit on the shared logs pipeline's health
- *(get_job_log_errors)* fall back to the tail when custom markers match nothing
- *(get_job_log_errors)* look for a stack trace only inside the die's own log entry
- *(get_job_log)* decode tails that start mid-character and keep short first lines
- *(get_job_log)* saturate tail and grep arithmetic and stop repeating context lines
- *(get_job_log)* reject out-of-range tail_lines, context_lines and max_matches
- keep get_step_needles replies under the result cap
- apply the result size cap to every tool reply, not just ok()
- *(otel)* report a panicked export task and count records it held
- *(otel)* bound Retry-After and let shutdown interrupt export backoff
- *(otel)* anchor the batch deadline to the first queued record
- *(otel)* keep endpoint credentials out of InvalidUrl errors
- *(otel)* reject OTEL_* sizes and durations that break the exporter
- skip ~/.env lines that std::env::set_var cannot take
- omit the LogRecord body when it is empty
- keep zero-valued attributes' AnyValue arm in OTLP
- stop decode_hex panicking on multi-byte traceparent input
- open an audit gap when the OTLP-only audit queue drops a record
- fold unregistered tool names into one metric series
- say which jobs clone_job's dry_run hides wholesale
- hide secret values in clone_job's dry_run reply
- refuse clone_job when clones reference missing assets
- *(deps)* update url to 2.5.9 for RUSTSEC-2026-0592

### Other

- make the audit argument-capture tests exercise what they claim
- describe argument size limits and audit gap recovery
- document get_job_log limits, line_base and the markers fallback
- *(deps)* bump the cargo-minor-patch group with 3 updates
- describe the get_step_needles size budget and candidate cap
- pin the Dockerfile base images by digest
- allow-list the Docker build context
- git-ignore the local secrets the README tells users to create
- document OTEL_* bounds and skipped ~/.env lines
- cover a multi-byte traceparent end to end
- report whether the OTLP queue accepted an enqueued record
- unknown tool names share one tool=unknown metric series
- note unknown tools fold into tool=unknown, fix error.kind name
- list missing_assets among the tool error kinds
- *(deny)* ignore RUSTSEC-2026-0543 chrono unmaintained notice

## [0.7.1](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.7.0...v0.7.1) - 2026-11-09

### Added

- *(tools)* add summary and name filter to list_job_groups

### Fixed

- *(deps)* update rmcp to 3.9.0 to clear RUSTSEC-2026-0462
- *(server)* refuse tool results over 8 MiB instead of dropping the connection

### Other

- describe list_job_groups summary/name and the result size cap

## [0.7.0](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.6.2...v0.7.0) - 2026-10-27

### Added

- *(tools)* add worker and worker-host reservation tools
- *(tools)* add min_restarts filter to list_jobs_overview

### Fixed

- *(deps)* update lockfile to clear cargo-deny advisories
- *(tools)* send the required product keys from get_iso_job_stats

### Other

- *(deps)* cargo update
- document the worker reservation tools
- document the job-stats keys, min_restarts and comment deletion rules
- *(tools)* describe who may delete a job comment
- stop publishing the container image to ghcr.io

## [0.6.2](https://github.com/os-autoinst/ruoqa-mcp/compare/v0.6.1...v0.6.2) - 2026-10-20

### Fixed

- *(deps)* update lockfile to clear cargo-deny advisories
- *(deps)* bump rustls to 0.23.46

### Other

- *(deps)* bump libc
- *(deps)* bump the cargo-minor-patch group across 1 directory with 6 updates
- *(deps)* bump base64 from 0.22.1 to 0.23.1
- *(deps)* bump the cargo-minor-patch group across 1 directory with 3 updates
- satisfy clippy assert_is_empty lint

## [0.6.1](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.6.0...v0.6.1) - 2026-09-29

### Added

- add get_step_needles for step screenshots and needle candidates

## [0.6.0](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.5.0...v0.6.0) - 2026-09-24

### Added

- surface os-autoinst stack traces in get_job_log_errors
- add OPENQA_USERNAME for personal-access-token (Bearer) auth
- add ancestors/descendants and list_workers params

### Fixed

- unwrap the {job:{...}} wrapper in details_logs
- replace deprecated rmcp::model::ServerInfo with ServerConfig

### Other

- document OPENQA_USERNAME, get_job/list_workers params, location
- document _FAIL_IF_NO_JOBS on trigger_isos' extra field
- delegate initialize to rmcp's negotiate_initialize
- *(deps)* [**breaking**] raise rmcp floor to 3.4, ruoqa floor to 0.3.2
- *(deps)* upgrade rmcp/ruoqa MCP core

## [0.5.0](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.4.0...v0.5.0) - 2026-08-30

### Added

- add a fail-closed gate for the audit stream
- export a metrics signal over OTLP/HTTP
- export a traces signal over OTLP/HTTP and correlate it with logs
- emit tracing diagnostics and bridge the audit stream over OTLP
- resolve OTEL_* env and export logs over OTLP/HTTP
- add a pure-std OTLP protobuf wire writer (otel::proto)
- add --transport, deprecate --http/--stdio
- add a JSONL audit stream for every tool call

### Fixed

- collapse nullable-union tool schemas for Gemini/Vertex compat
- clear clippy warnings surfaced by CI's floating toolchain

### Other

- realign the README with the audit-stream and tool registry
- document the audit stream and OTLP export, add examples and container wiring
- *(deps)* [**breaking**] bump ruoqa to 0.3.0
- *(deps)* refresh the lockfile

## [0.4.0](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.3.2...v0.4.0) - 2026-08-19

### Added

- [**breaking**] require a server argument on every tool, add list_servers (gh#3)
- parse OPENQA_SERVER as a list and add ServerRegistry (gh#3)
- add get_job_log_errors, a tiered failure digest over a job's logs

### Fixed

- exclude the --timeout <n> CLI-flag form from the noise marker
- stop timeout marker false-positives, catch worker-level verdicts
- report the artefact total, not the tail window, in unsupported_media

### Other

- note list_job_logs covers logs and ulogs only, not assets

## [0.3.2](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.3.1...v0.3.2) - 2026-08-18

### Added

- add job-log-artifact tools (list_job_logs, list_job_log_members, get_job_log)

### Other

- fix cargo-deny warnings and update dependencies
- bump h2 to 0.4.16, fixing RUSTSEC-2026-0258

## [0.3.1](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.3.0...v0.3.1) - 2026-08-16

### Added

- add container image for HTTP-transport deployment

## [0.3.0](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.2.0...v0.3.0) - 2026-08-15

### Added

- [**breaking**] delegate restart_jobs to openQA's bulk endpoint
- [**breaking**] bound amplifying arguments and the whole-call duration
- [**breaking**] authenticate HTTP callers with scoped bearer tokens

### Fixed

- [**breaking**] classify upstream failures as tool-level errors instead of -32603
- [**breaking**] require the documented jobs shape under summary=true
- [**breaking**] reject trigger_isos extra keys that collide with reserved fields
- fix!(config): reject non-finite or out-of-range duration env vars
- percent-encode cancel_scheduled_product's name into one path segment
- [**breaking**] reject cancel_jobs calls with no filters

### Other

- correct tool count from 40 to 39
- add a routing matrix over all 39 tools
- warn that OPENQA_VERIFY=false disables TLS certificate checks
- release v0.1.3

## [0.2.0](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.1.2...v0.2.0) - 2026-08-11

### Added

- [**breaking**] adopt ruoqa 0.2.0

### Other

- *(deps)* refresh the lockfile
- add project logo and GitHub social preview header

## [0.1.2](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.1.1...v0.1.2) - 2026-08-04

### Added

- *(cli)* add --version/-V flag

### Other

- stop tracking plans/ directory

## [0.1.1](https://github.com/mimi1vx/ruoqa-mcp/compare/v0.1.0...v0.1.1) - 2026-08-04

### Other

- automate crates.io releases with release-plz + Trusted Publishing
