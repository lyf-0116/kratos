ALTER TABLE identity_pending_traits_changes
    ADD COLUMN "traits_patch" jsonb NULL;

-- Allow multiple concurrent pending traits changes per identity: every
-- settings submission creates its own pending change bound to its own
-- verification flow, and previously issued verification codes must keep
-- resolving to their own pending change.
DROP INDEX IF EXISTS identity_pending_traits_changes_nid_identity_pending_idx;
