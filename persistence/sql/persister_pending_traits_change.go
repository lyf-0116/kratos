// Copyright © 2026 Ory Corp
// SPDX-License-Identifier: Apache-2.0

package sql

import (
	"context"
	"time"

	"github.com/gofrs/uuid"

	"github.com/ory/kratos/identity"
	"github.com/ory/kratos/persistence/sql/update"
	"github.com/ory/x/otelx"
	"github.com/ory/x/sqlcon"
)

var _ identity.PendingTraitsChangePersister = new(Persister)

func (p *Persister) CreatePendingTraitsChange(ctx context.Context, ptc *identity.PendingTraitsChange) (err error) {
	ctx, span := p.r.Tracer(ctx).Tracer().Start(ctx, "persistence.sql.CreatePendingTraitsChange")
	defer otelx.End(span, &err)

	ptc.ID = uuid.Must(uuid.NewV4())
	ptc.NID = p.NetworkID(ctx)
	ptc.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	ptc.UpdatedAt = ptc.CreatedAt

	// Multiple pending changes per identity are allowed: each settings
	// submission creates its own pending change bound to its own verification
	// flow, and previously issued verification codes must keep resolving to
	// their own pending change.
	return sqlcon.HandleError(p.GetConnection(ctx).Create(ptc))
}

func (p *Persister) GetPendingTraitsChangeByVerificationFlow(ctx context.Context, flowID uuid.UUID) (_ *identity.PendingTraitsChange, err error) {
	ctx, span := p.r.Tracer(ctx).Tracer().Start(ctx, "persistence.sql.GetPendingTraitsChangeByVerificationFlow")
	defer otelx.End(span, &err)

	var ptc identity.PendingTraitsChange
	if err := p.GetConnection(ctx).
		Where("nid = ? AND verification_flow_id = ? AND status = ?",
			p.NetworkID(ctx), flowID, identity.PendingTraitsChangeStatusPending).
		First(&ptc); err != nil {
		return nil, sqlcon.HandleError(err)
	}
	return &ptc, nil
}

func (p *Persister) DeletePendingTraitsChangesByIdentity(ctx context.Context, identityID uuid.UUID) (err error) {
	ctx, span := p.r.Tracer(ctx).Tracer().Start(ctx, "persistence.sql.DeletePendingTraitsChangesByIdentity")
	defer otelx.End(span, &err)

	return sqlcon.HandleError(
		p.GetConnection(ctx).RawQuery(
			"DELETE FROM identity_pending_traits_changes WHERE nid = ? AND identity_id = ? AND status = 'pending'",
			p.NetworkID(ctx),
			identityID,
		).Exec(),
	)
}

func (p *Persister) UpdatePendingTraitsChange(ctx context.Context, ptc *identity.PendingTraitsChange) (err error) {
	ctx, span := p.r.Tracer(ctx).Tracer().Start(ctx, "persistence.sql.UpdatePendingTraitsChange")
	defer otelx.End(span, &err)

	ptc.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	return update.Generic(ctx, p.GetConnection(ctx), p.r.Tracer(ctx).Tracer(), ptc)
}
