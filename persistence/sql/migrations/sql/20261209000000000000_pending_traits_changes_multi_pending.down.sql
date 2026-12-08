CREATE UNIQUE INDEX identity_pending_traits_changes_nid_identity_pending_idx
  ON identity_pending_traits_changes (nid, identity_id)
  WHERE status = 'pending';

ALTER TABLE identity_pending_traits_changes
    DROP COLUMN IF EXISTS "traits_patch";
