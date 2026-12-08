ALTER TABLE identity_pending_traits_changes
    ADD COLUMN traits_patch JSON NULL;

DROP INDEX identity_pending_traits_changes_nid_identity_pending_idx ON identity_pending_traits_changes;

ALTER TABLE identity_pending_traits_changes
    DROP COLUMN pending_identity_key;
