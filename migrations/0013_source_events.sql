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
  -- NULL once the job is deleted
  job_id      uuid        REFERENCES ingest_jobs (id) ON DELETE SET NULL,
  -- pages it was allowed to remove, counted together with those of other recent events
  removals    integer     NOT NULL DEFAULT 0,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, event_id)
);
CREATE INDEX source_events_job ON source_events (job_id) WHERE job_id IS NOT NULL;

-- When a removed page was seen to be gone: a run that read it before that moment and delivers it
-- afterwards must not bring it back.
CREATE TABLE source_removals (
  tenant      uuid        NOT NULL,
  store_id    uuid        NOT NULL,
  source_id   text        NOT NULL,
  item_key    text        NOT NULL,
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (tenant, store_id, source_id, item_key)
);

-- A sitemap as last read, used again while its server answers 304 Not Modified.
CREATE TABLE source_sitemaps (
  tenant     uuid        NOT NULL,
  store_id   uuid        NOT NULL,
  source_id  text        NOT NULL,
  url        text        NOT NULL,
  -- the address that answered, after redirects: the validators are of that one
  final_url  text        NOT NULL,
  validators jsonb       NOT NULL,
  body       bytea       NOT NULL,
  used_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, url)
);
