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
- Source events: `POST /api/sources/{id}/events`, signed with a key of the source (`/api/sources/{id}/event-keys`), names pages that changed or went; only those are read, ahead of any backlog.
- Sitemaps of a source are asked for with `If-None-Match` / `If-Modified-Since`; a 304 answer uses the copy kept from the last run.

### Changed
- Upgrading needs every old replica stopped before the first new one starts (strategy `Recreate`): an old one cannot claim steps while a `retract` step waits. From this version on, steps of an unknown kind are left alone.
- The parent's `document_ids` hold the documents of all known pages its children did not deliver, after every run.

### Fixed
- A run that read a page earlier than another one no longer replaces the newer text when it delivers later.
- Two overlapping runs of a source no longer remove a page the other one delivered or found.
- A page that could not be opened, or a nested sitemap that was refused, no longer counts as a complete walk, after which the pages behind it were taken for gone.
- A login, maintenance or error page served with status 200 no longer replaces the page's document.
- Two crawl or sitemap jobs with different filters under one `source_id` no longer erase each other's pages.

## [0.1.0] - 2026-11-14

First public release.
