// Copyright (c) 2026 Agones Authors
//
// SPDX-License-Identifier: Apache-2.0
//

package virtcontainers

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMigrationVirtiofsdArgs(t *testing.T) {
	extra := []string{"--thread-pool-size=1"}

	var notReceiving *migrationReceive
	assert.Equal(t, extra, notReceiving.virtiofsdArgs(extra))

	m := &migrationReceive{}
	assert.Equal(t, []string{"--thread-pool-size=1", "--migration-on-error=guest-error"}, m.virtiofsdArgs(extra))
	assert.Equal(t, []string{"--thread-pool-size=1"}, extra, "the config's slice must not be modified")
	assert.Equal(t, []string{"--migration-on-error=guest-error"}, m.virtiofsdArgs(nil))
}
