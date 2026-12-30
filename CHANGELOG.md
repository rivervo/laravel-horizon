# Changelog

All notable changes to this package are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## Unreleased

## 0.6.0 — 2026-12-30

- Requires laravel-rust 0.7 (`laravel-rust = "0.7"`). There is no release of this crate for laravel-rust 0.6; it moves straight from laravel-rust 0.5 to 0.7. Horizon keeps everything in Redis and uses none of the APIs 0.6 and 0.7 changed (the new plural rules for default table names, `isolated_for`, `RelationAggregate`, the new config fields, `token_can` and `two_factor` on `Authenticatable`, `App::asset_url`), so its code doesn't change. Applications follow the [laravel-rust upgrade guide](https://github.com/laravel/rust-framework/blob/v0.7.0/docs/upgrade.md).
- Dependencies: tokio 1.55.1 (lockfile).

## 0.5.0 — 2026-12-24

- Requires laravel-rust 0.5 (`laravel-rust = "0.5"`). Horizon keeps everything in Redis and uses none of the APIs 0.5 changed (job dispatch returning `Option`, the removed `retry_on_lost_connection`, the new `locale` fields on `config::app::App`), so its code doesn't change. Applications follow the [laravel-rust upgrade guide](https://github.com/laravel/rust-framework/blob/v0.5.0/docs/upgrade.md).
- Dependencies: libc 0.2.192 (#9), tokio 1.55.0, thiserror 2.0.24, uuid 1.30.0 (lockfile).

## 0.4.0 — 2026-12-17

- Requires laravel-rust 0.4 (`laravel-rust = "0.4"`). Horizon keeps everything in Redis and uses none of the APIs 0.4 changed, so its code doesn't change. Thanks @MElkmeshi (#8). Applications follow the [laravel-rust upgrade guide](https://github.com/laravel/rust-framework/blob/v0.4.0/docs/upgrade.md).
- Dependencies: tokio 1.54.2, indexmap 2.15, rand 0.10.5 (lockfile).

## 0.3.0 — 2026-12-09

- Requires laravel-rust 0.3 (`laravel-rust = "0.3"`; unified database API without sqlx, CSRF mismatches answered with 403). Horizon keeps everything in Redis and uses no database or CSRF API, so its own code doesn't change.
- Support laravel-rust 0.3, thanks @MElkmeshi, #4: the README's `Horizon::auth()` example builds `Auth` through its public `FromRequestParts` extractor, since laravel-rust 0.3 made `Auth::of` crate-private.

## 0.2.0 — 2026-12-04

- Requires laravel-rust 0.2 (`laravel-rust = "0.2"`). The crate declares no migrations, so nothing else changes for it; see laravel-rust's upgrade guide for the application side (`migrations!` at module level, sticky connections by default).
- Allow laravel-rust 0.2, thanks @MElkmeshi, #3.
- `waits` is checked, thanks @MElkmeshi, #2: once a minute, the master supervisor dispatches the new `laravel_horizon::events::LongWaitDetected` event (`connection`, `queue`, `seconds`) for each queue whose wait is over its threshold, 60 seconds by default and never when it's 0, as PHP's `MonitorWaitTimes`. A Redis lock (`monitor:time-to-clear`, 60 seconds) lets one machine check at a time. The mail, Slack and SMS notifications aren't ported yet; listen for the event instead.
- Dependencies: `rand` 0.9 -> 0.10 (#1).

## 0.1.3 — 2026-12-02

- The dashboard works under a Content Security Policy with nonces: when the request has a CSP nonce (`laravel::view::csp_nonce()`, which laravel-csp sets), its `<style>` and `<script>` tags carry `nonce="..."`, as PHP's `$nonceAttribute`, and so does the Bunny Fonts stylesheet `<link>`, as Laravel's Vite helper does for stylesheets. Without a nonce, the page is unchanged.
- Added `laravel_horizon::csp_nonce(nonce)`, PHP's `Horizon::cspNonce()`: it sets the nonce for the current request.
- The `auth(..)` callback is kept in the application's container instead of a process-wide `OnceLock`, so a second application in the same process (such as parallel tests) uses its own callback, not the first one's.
- The provider's `tags(..)` taggers and `spawn_workers_with(..)` spawner, and the names given to `silence_jobs`, are kept per application (in its configuration) instead of in process-wide statics. Before, every application in a process added its taggers to one shared list, and only the first spawner counted.
- `silence_jobs` called inside an application silences the names for that application only. Called outside any application, such as in a provider's `register`, it can't reach one, so those names still apply to every application in the process, as before. Added `silence_jobs_in(app.config(), names)` for a provider's `register`, which silences them for its own application only. `silenced_job_names` returns the current application's names and those silenced outside any application.

## 0.1.2 — 2026-12-02

- Added: `silence_jobs` and `silenced_job_names`, a process-wide list of silenced job names that Horizon checks alongside `silenced`. Packages use it to silence their own jobs whatever the order of the providers, as PHP packages push to `horizon.silenced` in their `boot`.

## 0.1.1 — 2026-12-02

- Fixed: `POST /horizon/api/monitoring` read the tag from the body only. It now also reads it from the query string, as PHP's `$request->tag` does.

## 0.1.0 — 2026-12-02

First release: a port of laravel/horizon 5.52.0 with its dashboard, configuration, master supervisor with balanced worker processes, job and failed job lists, tags and monitoring, metrics and snapshots, and the `horizon`, `horizon:status`, `horizon:pause`, `horizon:continue`, `horizon:terminate`, `horizon:clear`, `horizon:snapshot`, `horizon:list` and `horizon:clear-metrics` commands.
