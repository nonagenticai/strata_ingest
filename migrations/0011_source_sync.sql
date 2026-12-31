-- What each source's pages looked like when they were last delivered, so the next sync can tell
-- an unchanged page from a changed one, and a page that is gone from one it did not reach.
CREATE TABLE source_items (
  tenant      uuid        NOT NULL,
  store_id    uuid        NOT NULL,
  source_id   text        NOT NULL,
  -- the page's final URL: strata's `item_key`
  item_key    text        NOT NULL,
  document_id uuid        NOT NULL,
  -- the URL the page was asked for by (a sitemap's <loc>, a link)
  url         text        NOT NULL,
  -- title and content as scraped (`db::source_items::fingerprint`) and the job options used
  fingerprint text        NOT NULL,
  options     jsonb       NOT NULL,
  -- the sitemap's <lastmod>, as written
  lastmod     text,
  title       text,
  -- the job holding the page's bundle and figures; NULL once that job is deleted
  job_id      uuid        REFERENCES ingest_jobs (id) ON DELETE SET NULL,
  -- when the content was last read from the origin
  fetched_at  timestamptz NOT NULL,
  -- when the page was last part of a sync
  seen_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, item_key),
  CONSTRAINT source_items_tenant_not_nil
    CHECK (tenant <> '00000000-0000-0000-0000-000000000000'::uuid)
);
CREATE INDEX source_items_url ON source_items (tenant, store_id, source_id, url);
CREATE INDEX source_items_job ON source_items (job_id) WHERE job_id IS NOT NULL;

-- The credential of a run that reads a site behind a login: sealed (AES-256-GCM), sent only to
-- `origin`, removed when the run has ended.
CREATE TABLE source_credentials (
  job_id     uuid  PRIMARY KEY REFERENCES ingest_jobs (id) ON DELETE CASCADE,
  origin     text  NOT NULL,
  header     text  NOT NULL,
  ciphertext bytea NOT NULL,
  nonce      bytea NOT NULL
);
