// Copyright © 2026 Ory Corp
// SPDX-License-Identifier: Apache-2.0

package identity_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ory/kratos/identity"
)

func TestDiffTraits(t *testing.T) {
	t.Run("case=empty diff for identical documents", func(t *testing.T) {
		patch, err := identity.DiffTraits(
			json.RawMessage(`{"email":"a@example.com","name":"x"}`),
			json.RawMessage(`{"email":"a@example.com","name":"x"}`),
		)
		require.NoError(t, err)
		assert.JSONEq(t, `{}`, string(patch))
	})

	t.Run("case=captures changed added and removed keys", func(t *testing.T) {
		patch, err := identity.DiffTraits(
			json.RawMessage(`{"email":"a@example.com","name":"x","gone":1}`),
			json.RawMessage(`{"email":"b@example.com","name":"x","fresh":true}`),
		)
		require.NoError(t, err)
		assert.JSONEq(t, `{"email":"b@example.com","gone":null,"fresh":true}`, string(patch))
	})

	t.Run("case=captures nested changes only", func(t *testing.T) {
		patch, err := identity.DiffTraits(
			json.RawMessage(`{"name":{"first":"a","last":"b"},"email":"x@example.com"}`),
			json.RawMessage(`{"name":{"first":"c","last":"b"},"email":"x@example.com"}`),
		)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":{"first":"c"}}`, string(patch))
	})
}

func TestApplyTraitsPatch(t *testing.T) {
	t.Run("case=round trip yields proposed document", func(t *testing.T) {
		original := json.RawMessage(`{"email":"a@example.com","name":{"first":"a","last":"b"}}`)
		proposed := json.RawMessage(`{"email":"b@example.com","name":{"first":"a","last":"c"}}`)

		patch, err := identity.DiffTraits(original, proposed)
		require.NoError(t, err)

		merged, err := identity.ApplyTraitsPatch(original, patch)
		require.NoError(t, err)
		assert.JSONEq(t, string(proposed), string(merged))
	})

	t.Run("case=preserves unrelated drift on current traits", func(t *testing.T) {
		patch := json.RawMessage(`{"email":"b@example.com"}`)
		current := json.RawMessage(`{"email":"a@example.com","nickname":"changed-later"}`)

		merged, err := identity.ApplyTraitsPatch(current, patch)
		require.NoError(t, err)
		assert.JSONEq(t, `{"email":"b@example.com","nickname":"changed-later"}`, string(merged))
	})

	t.Run("case=deletes keys nulled by the patch", func(t *testing.T) {
		patch := json.RawMessage(`{"gone":null}`)
		current := json.RawMessage(`{"gone":1,"kept":2}`)

		merged, err := identity.ApplyTraitsPatch(current, patch)
		require.NoError(t, err)
		assert.JSONEq(t, `{"kept":2}`, string(merged))
	})
}
