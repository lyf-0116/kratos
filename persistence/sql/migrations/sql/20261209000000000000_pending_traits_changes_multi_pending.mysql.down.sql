ALTER TABLE identity_pending_traits_changes
    ADD COLUMN pending_identity_key CHAR(36) GENERATED ALWAYS AS (
        CASE WHEN status = 'pending' THEN identity_id ELSE NULL END
    ) VIRTUAL;

CREATE UNIQUE INDEX identity_pending_traits_changes_nid_identity_pending_idx
  ON identity_pending_traits_changes (nid, pending_identity_key);

ALTER TABLE identity_pending_traits_changes
    DROP COLUMN traits_patch;
