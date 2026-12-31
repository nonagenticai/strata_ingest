-- Which crawls and sitemaps of a source find a page, and since when it is known. A page is absent
-- only when no walk that finds it is left.
ALTER TABLE source_items
  -- `pipeline::discover` walk ids; empty for a page delivered before this migration, until a walk
  -- finds it again
  ADD COLUMN walks         text[]      NOT NULL DEFAULT '{}',
  ADD COLUMN first_seen_at timestamptz NOT NULL DEFAULT now(),
  -- when a run last asked for the page although it did not find it (`source_items::unclaimed`)
  ADD COLUMN asked_at      timestamptz;

-- When each walk of a source last ran: one that has not for a long time claims no page any more.
CREATE TABLE source_walks (
  tenant      uuid        NOT NULL,
  store_id    uuid        NOT NULL,
  source_id   text        NOT NULL,
  walk        text        NOT NULL,
  last_run_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, store_id, source_id, walk),
  CONSTRAINT source_walks_tenant_not_nil
    CHECK (tenant <> '00000000-0000-0000-0000-000000000000'::uuid)
);
