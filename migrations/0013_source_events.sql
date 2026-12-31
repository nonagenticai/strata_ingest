-- The foreign key and the new column below lock tables that are in use. Waiting for such a lock
-- blocks everyone behind it, so give up soon: startup tries again (`db::migrate_with_retry`).
SET LOCAL lock_timeout = '5s';

-- Events: an origin says which pages of a source changed or went, signed with a key of that source.
CREATE TABLE source_event_keys (
  id         uuid        PRIMARY KEY,
  tenant     uuid        NOT NULL,
  store_id   uuid        NOT NULL,
  source_id  text        NOT NULL,
  -- the signing secret (AES-256-GCM, bound to tenant and key id)
  ciphertext bytea       NOT NULL,
  nonce      bytea       NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT source_event_keys_tenant_not_nil
    CHECK (tenant <> '00000000-0000-0000-0000-000000000000'::uuid)
);
CREATE INDEX source_event_keys_source ON source_event_keys (tenant, store_id, source_id);

-- The events accepted lately, so that one sent again starts nothing.
CREATE TABLE source_events (
  tenant      uuid        NOT NULL,
  store_id    uuid        NOT NULL,
  source_id   text        NOT NULL,
  event_id    text        NOT NULL,
  -- sha256 of the pages it named
  digest      bytea       NOT NULL,
  -- the key that signed it; that key may be gone
  key_id      uuid        NOT NULL,
  -- how many pages it asks for: the rate limit of a source counts them
  pages       integer     NOT NULL,
  -- NULL once the job is deleted
  job_id      uuid        REFERENCES ingest_jobs (id) ON DELETE SET NULL,
  -- pages it was allowed to remove, counted together with those of other recent events
  removals    integer     NOT NULL DEFAULT 0,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, event_id)
);
CREATE INDEX source_events_job ON source_events (job_id) WHERE job_id IS NOT NULL;
CREATE INDEX source_events_received ON source_events (received_at);

-- When an event saw that a page is gone, whether or not the source has it: a run that read it before
-- that moment and delivers it afterwards must not bring it back.
CREATE TABLE source_removals (
  tenant      uuid        NOT NULL,
  store_id    uuid        NOT NULL,
  source_id   text        NOT NULL,
  item_key    text        NOT NULL,
  -- whether it was asked for with a credential: that says nothing to a reader without one, nor the
  -- other way round
  signed_in   boolean     NOT NULL,
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (tenant, store_id, source_id, item_key, signed_in)
);
CREATE INDEX source_removals_observed ON source_removals (observed_at);

-- A page that only events delivered so far. Until a crawl or sitemap finds it, it does not count in
-- the total that a large removal is measured against.
ALTER TABLE source_items ADD COLUMN by_event boolean NOT NULL DEFAULT false;

-- The sync run the page's document carries, and when that run started: a slower, older run must not
-- take the document away from it. NULL: delivered before this migration, or never by a run.
ALTER TABLE source_items ADD COLUMN source_run text, ADD COLUMN run_at timestamptz;

-- A sitemap as last read, used again while its server answers 304 Not Modified.
CREATE TABLE source_sitemaps (
  tenant     uuid        NOT NULL,
  store_id   uuid        NOT NULL,
  source_id  text        NOT NULL,
  url        text        NOT NULL,
  -- the address that answered, after redirects: the ETag is of that one
  final_url  text        NOT NULL,
  etag       text        NOT NULL,
  body       bytea       NOT NULL,
  -- when it was last read in full
  read_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, url)
);
