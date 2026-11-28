-- SIS #3 — INDEX fix (the "after" for experiment 1).
--
-- ListImages is: "newest images for one owner, keyset-paginated, excluding
-- deleted", i.e.
--
--   WHERE owner_id = $1 AND status <> 3 AND (id < $cursor)
--   ORDER BY id DESC
--   LIMIT $n
--
-- A composite btree on (owner_id, id DESC) lets Postgres jump straight to the
-- owner's slice already in id-descending order, so it reads only LIMIT rows and
-- needs NO Sort node. id is time-sortable, so "ORDER BY id DESC" == newest-first
-- and doubles as the keyset cursor column.
--
-- status <> 3 is applied as an inexpensive filter on the few rows read. We make
-- it a PARTIAL index (WHERE status <> 3) so deleted rows never bloat the index
-- and the planner can skip them for free.

CREATE INDEX IF NOT EXISTS images_owner_id_idx
    ON images (owner_id, id DESC)
    WHERE status <> 3;

ANALYZE images;
