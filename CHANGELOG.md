# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `[policy] trusted_provider_hosts` in `providers.toml` (default empty, dev and production): exact DNS names a tenant may register as a provider although they resolve to a private or CGNAT address, over https on the default port only. Every other SSRF rule stays, at registration and at connect time. A tenant's registration of the platform's inference-router emits no strata-ingest cost event, because the router already meters the call.
- Crawl and sitemap jobs with a `source_id` delete the documents of pages that are gone from strata themselves, in a last step `retract` that runs once every page's job has ended; the parent stays `running` until then. A run that would remove more than `STRATA_INGEST_MAX_REMOVAL_PERCENT` (default 25) of the pages it knows is held (`meta.held`) unless it is sent with `accept_removals`.
- A page a run does not find and does not claim (another crawl's, a url job's, one delivered before this version) is asked for directly, at most once in 7 days, when it was last read without a credential: 404 or 410 removes it, anything else keeps it. After a change of URL, filters or depth the old pages therefore stay while they answer; `meta.kept` counts them.
- A crawl or sitemap with a `source_id` whose pages all completed without a document fails with `no_documents`.
- `auth.marker`: a text that signed-in pages contain; a page without it is refused.
- Source events, off unless `STRATA_INGEST_SOURCE_EVENTS=true`: `POST /api/sources/{id}/events`, signed with a key of the source (`/api/sources/{id}/event-keys`), names pages that changed or went; only those are read, ahead of any backlog. A signed event's tenant is checked before the event is recorded: a tenant in `STRATA_INGEST_API_TOKENS` (static token, no licence) is allowed; every other tenant needs an active licence for an app in `STRATA_INGEST_LICENSE_APP_KEYS`, looked up by tenant id at the licences service (`STRATA_INGEST_LICENSE_ACTIVE_URL`) with this service's own service-account credential (`STRATA_INGEST_LICENSE_TOKEN_URL`, `_CLIENT_ID`, `_CLIENT_SECRET`). No active licence is 401 `unauthorized`; a lookup failure or an unconfigured lookup for a non-static tenant is 503 `licence_unavailable` (fail closed); active and negative answers are cached at most 60 s, bounded, keyed by tenant. Without the lookup, only static-token tenants can send events.
- `GET` and `POST /api/ingest/jobs/{id}/removals`: the pages the newest crawl or sitemap of a source held or kept, and the approval to remove some of them by name.
- Sitemaps of a source that come with a strong `ETag` are asked for with `If-None-Match`; a 304 answer uses the copy kept from the last full read, at most 7 days old.

### Changed
- A job's `store_id` may be a router, because strata splits a full leaf under the same id. For a strata that takes documents at a leaf only (its stores show no `managed`), the request is still answered `422 invalid_target`.
- Upgrading needs every old replica stopped before the first new one starts (strategy `Recreate`): an old one cannot claim steps while a `retract` step waits. From this version on, steps of an unknown kind are left alone.
- After migration `0013` an image without it no longer starts (`migration 13 was previously applied but is missing`), so going back needs a restored database. An old replica that leaves unknown steps alone may run on beside the new ones, but would fail the jobs of source events: switch these on only after the update. The migration waits at most 5 s for each table lock and is tried again during startup.
- The parent's `document_ids` hold the documents of all known pages its children did not deliver, after every run.

### Fixed
- A PDF with exactly one page and no text layer (a one-page scan) is sent to OCR instead of being refused with `empty_conversion`. A single page that stays blank now fails with `empty_bundle`, as longer blank PDFs already did.
- A run that read a page earlier than another one no longer replaces the newer text when it delivers later. The document gets the run all the same, so `except_run` does not delete it, and an older run no longer takes a document from a newer one. For runs that overlap `except_run` is still not safe (README).
- The database pool grows with `WORKERS`: with 16 or more, workers that were delivering could wait for each other's connections.
- Two overlapping runs of a source no longer remove a page the other one delivered or found.
- A page that could not be opened, or a nested sitemap that was refused, no longer counts as a complete walk, after which the pages behind it were taken for gone.
- A login, maintenance or error page served with status 200 no longer replaces the page's document.
- Two crawl or sitemap jobs with different filters under one `source_id` no longer erase each other's pages.

## [0.1.0] - 2026-11-14

First public release.
