# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `[policy] trusted_provider_hosts` in `providers.toml` (default empty, dev and production): exact DNS names a tenant may register as a provider although they resolve to a private or CGNAT address, over https on the default port only. Every other SSRF rule stays, at registration and at connect time. A tenant's registration of the platform's inference-router emits no strata-ingest cost event, because the router already meters the call.
- Crawl and sitemap jobs with a `source_id` delete the documents of pages that are gone from strata themselves, in a last step `retract` that runs once every page's job has ended; the parent stays `running` until then. A run that would remove more than `STRATA_INGEST_MAX_REMOVAL_PERCENT` (default 25) of the pages it knows is held (`meta.held`) unless it is sent with `accept_removals`.
- A page that no crawl or sitemap of its source claims (delivered before this version, or found only by one that has not run for 100 days) is asked for directly: 404 or 410 removes it, anything else keeps it. `meta.kept` counts the pages a run left in place that way or because another crawl or sitemap finds them.
- `auth.marker`: a text that signed-in pages contain; a page without it is refused.

### Changed
- Upgrading needs every old replica stopped before the first new one starts (strategy `Recreate`): an old one cannot claim steps while a `retract` step waits. From this version on, steps of an unknown kind are left alone.
- The parent's `document_ids` hold the documents of all known pages its children did not deliver, after every run.

### Fixed
- Two overlapping runs of a source no longer remove a page the other one delivered or found.
- A page that could not be opened, or a nested sitemap that was refused, no longer counts as a complete walk, after which the pages behind it were taken for gone.
- A login, maintenance or error page served with status 200 no longer replaces the page's document.
- Two crawl or sitemap jobs with different filters under one `source_id` no longer erase each other's pages.

## [0.1.0] - 2026-11-14

First public release.
