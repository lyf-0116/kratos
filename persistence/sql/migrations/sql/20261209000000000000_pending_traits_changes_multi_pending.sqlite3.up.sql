ALTER TABLE identity_pending_traits_changes
    ADD COLUMN "traits_patch" TEXT NULL;

DROP INDEX IF EXISTS identity_pending_traits_changes_nid_identity_pending_idx;
