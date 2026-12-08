// Copyright © 2026 Ory Corp
// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"time"

	"github.com/gofrs/uuid"
	"github.com/pkg/errors"

	"github.com/ory/x/region"
	"github.com/ory/x/sqlxx"
)

const (
	PendingTraitsChangeStatusPending   = "pending"
	PendingTraitsChangeStatusCompleted = "completed"
)

// PendingTraitsChange stores a deferred traits update that is waiting
// for the new address to be verified before being applied to the identity.
//
// swagger:ignore
type PendingTraitsChange struct {
	// ID is the unique identifier of this pending change.
	ID uuid.UUID `json:"id" db:"id"`

	// IdentityID is the identity this change belongs to.
	IdentityID uuid.UUID `json:"identity_id" db:"identity_id"`

	// IdentityRegion optionally carries the already-known region of the
	// identity the change belongs to, so persisters can use it without
	// re-reading the identity row. It is never persisted.
	IdentityRegion region.Region `json:"-" db:"-" faker:"-"`

	// NID is the network ID (multi-tenant discriminator).
	NID uuid.UUID `json:"-" db:"nid"`

	// NewAddressValue is the new address value being verified (e.g., "new@example.com").
	NewAddressValue string `json:"new_address_value" db:"new_address_value"`

	// NewAddressVia is the delivery channel for the new address ("email" or "sms").
	NewAddressVia string `json:"new_address_via" db:"new_address_via"`

	// OriginalTraitsHash is the SHA-256 hash of the identity's traits at the time
	// the pending change was created. Used to detect concurrent modifications.
	OriginalTraitsHash string `json:"original_traits_hash" db:"original_traits_hash"`

	// ProposedTraits is the full traits JSON snapshot to apply on successful verification.
	ProposedTraits json.RawMessage `json:"proposed_traits" db:"proposed_traits"`

	// TraitsPatch is a JSON merge patch (RFC 7386 style) capturing only the
	// traits delta between the identity's traits at creation time and the
	// proposed traits. At apply time it is merged onto the identity's
	// then-current traits, so unrelated trait changes made after the pending
	// change was created neither invalidate the pending change nor get
	// clobbered by it. NULL for rows written before this column existed;
	// those fall back to the strict full-snapshot apply.
	TraitsPatch sqlxx.NullJSONRawMessage `json:"-" db:"traits_patch" faker:"-"`

	// VerificationFlowID links this pending change to the verification flow that must complete.
	VerificationFlowID uuid.UUID `json:"verification_flow_id" db:"verification_flow_id"`

	// Status is the current state: "pending" or "completed".
	Status string `json:"status" db:"status"`

	// SessionID is the session that created this pending change. Used at apply
	// time to verify the session is still active and match it to the current NID.
	// Nullable: ON DELETE SET NULL in the schema — a NULL value means the
	// session was revoked or deleted and the pending change must be rejected.
	SessionID uuid.NullUUID `json:"session_id,omitempty" db:"session_id"`

	// OriginSettingsFlowID is the settings flow that produced this pending
	// change. Used at apply time to load the real flow for the
	// settings-post-persist webhook chain. Non-nullable in practice: the
	// FK is declared ON DELETE CASCADE, so a missing flow deletes the PTC.
	// A NULL value here means the FK was never set by a malformed writer
	// and the pending change must be rejected.
	OriginSettingsFlowID uuid.NullUUID `json:"origin_settings_flow_id,omitempty" db:"origin_settings_flow_id"`

	CreatedAt time.Time `json:"created_at" db:"created_at"`
	UpdatedAt time.Time `json:"updated_at" db:"updated_at"`
}

func (PendingTraitsChange) TableName() string {
	return "identity_pending_traits_changes"
}

func (p *PendingTraitsChange) ToPersistable() (*VerifiableAddress, bool) {
	return nil, false
}

func (p *PendingTraitsChange) Address() string {
	return p.NewAddressValue
}

func (p *PendingTraitsChange) DeliveryVia() string {
	return p.NewAddressVia
}

// HasTraitsPatch reports whether the pending change carries a traits patch.
// Rows written before the traits_patch column existed have NULL here, which
// the database driver surfaces as the JSON literal "null".
func (p *PendingTraitsChange) HasTraitsPatch() bool {
	return len(p.TraitsPatch) > 0 && string(p.TraitsPatch) != "null"
}

// HashTraits returns a hex-encoded SHA-256 hash of the JSON-compacted traits.
// Used to detect concurrent identity modifications between pending change
// creation and application.
func HashTraits(traits json.RawMessage) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, traits); err != nil {
		h := sha256.Sum256(traits)
		return hex.EncodeToString(h[:])
	}
	h := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(h[:])
}

// traitsNoChange is a sentinel returned by diffTraitsValue when two values are
// equal and the diff emits nothing for them.
var traitsNoChange = &struct{}{}

// DiffTraits computes a JSON merge patch (RFC 7386 style) that transforms
// original into proposed. Applying the result with ApplyTraitsPatch to the
// original document yields the proposed document.
func DiffTraits(original, proposed json.RawMessage) (json.RawMessage, error) {
	var o, p any
	if len(original) > 0 {
		if err := json.Unmarshal(original, &o); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	if len(proposed) > 0 {
		if err := json.Unmarshal(proposed, &p); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	d := diffTraitsValue(o, p)
	if d == traitsNoChange {
		d = map[string]any{}
	}
	out, err := json.Marshal(d)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return out, nil
}

func diffTraitsValue(original, proposed any) any {
	om, oOK := original.(map[string]any)
	pm, pOK := proposed.(map[string]any)
	if oOK && pOK {
		out := make(map[string]any, len(pm))
		for k, pv := range pm {
			if ov, exists := om[k]; exists {
				if d := diffTraitsValue(ov, pv); d != traitsNoChange {
					out[k] = d
				}
			} else {
				out[k] = pv
			}
		}
		for k := range om {
			if _, exists := pm[k]; !exists {
				out[k] = nil
			}
		}
		if len(out) == 0 {
			return traitsNoChange
		}
		return out
	}
	if reflect.DeepEqual(original, proposed) {
		return traitsNoChange
	}
	return proposed
}

// ApplyTraitsPatch merges a patch produced by DiffTraits onto the current
// traits document and returns the merged document.
func ApplyTraitsPatch(current, patch json.RawMessage) (json.RawMessage, error) {
	var c, p any
	if len(current) > 0 {
		if err := json.Unmarshal(current, &c); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	if len(patch) > 0 {
		if err := json.Unmarshal(patch, &p); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	out, err := json.Marshal(mergeTraitsPatch(c, p))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return out, nil
}

func mergeTraitsPatch(target, patch any) any {
	pm, ok := patch.(map[string]any)
	if !ok {
		return patch
	}
	tm, ok := target.(map[string]any)
	if !ok {
		tm = map[string]any{}
	}
	out := make(map[string]any, len(tm)+len(pm))
	for k, v := range tm {
		out[k] = v
	}
	for k, pv := range pm {
		if pv == nil {
			delete(out, k)
			continue
		}
		out[k] = mergeTraitsPatch(tm[k], pv)
	}
	return out
}

// PendingTraitsChangePersister handles CRUD for pending traits changes.
type PendingTraitsChangePersister interface {
	CreatePendingTraitsChange(ctx context.Context, p *PendingTraitsChange) error
	GetPendingTraitsChangeByVerificationFlow(ctx context.Context, flowID uuid.UUID) (*PendingTraitsChange, error)
	DeletePendingTraitsChangesByIdentity(ctx context.Context, identityID uuid.UUID) error
	UpdatePendingTraitsChange(ctx context.Context, p *PendingTraitsChange) error
}

// PendingTraitsChangePersistenceProvider provides access to the persister.
type PendingTraitsChangePersistenceProvider interface {
	PendingTraitsChangePersister() PendingTraitsChangePersister
}
