-- Which crawls and sitemaps of a source find a page, and since when it is known. A page is absent
-- only when no walk that finds it is left.
ALTER TABLE source_items
  -- `pipeline::discover` walk ids; empty for a page delivered before this migration, until a walk
  -- finds it again
  ADD COLUMN walks         text[]      NOT NULL DEFAULT '{}',
  ADD COLUMN first_seen_at timestamptz NOT NULL DEFAULT now();
