-- Which crawls and sitemaps of a source find a page, and since when it is known. A page is absent
-- only when no walk that finds it is left.
ALTER TABLE source_items
  -- `pipeline::discover` walk ids; empty for a page delivered before this migration, until a walk
  -- finds it again, and for one that only url jobs delivered
  ADD COLUMN walks         text[]      NOT NULL DEFAULT '{}',
  ADD COLUMN first_seen_at timestamptz NOT NULL DEFAULT now(),
  -- when a run last asked for the page although it did not find it (`source_items::to_ask`)
  ADD COLUMN asked_at      timestamptz,
  -- whether the page was read with a credential when it was last delivered; NULL when not known
  ADD COLUMN signed_in     boolean;

-- A source that never had a credential was read without one.
UPDATE source_items i SET signed_in = false
WHERE NOT EXISTS (
  SELECT 1 FROM ingest_jobs j
  WHERE j.tenant = i.tenant AND j.store_id = i.store_id AND j.meta->>'source_id' = i.source_id
    AND j.source ? 'auth')
  -- the job that built the page is still there to tell
  AND i.job_id IS NOT NULL;
