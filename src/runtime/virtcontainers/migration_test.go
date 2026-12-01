// Copyright (c) 2026 Agones Authors
//
// SPDX-License-Identifier: Apache-2.0
//

package virtcontainers

import (
	"context"
	"testing"
	"time"

	"github.com/kata-containers/kata-containers/src/runtime/virtcontainers/pkg/agent/protocols/grpc"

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

// Requests the shim sends under its service lock must not wait for the VM: the last container's
// create needs that lock before the receive can start.
func TestMigrationReceiveStatsDontWait(t *testing.T) {
	k := &kataAgent{migration: &migrationReceive{done: make(chan struct{})}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := k.sendReq(ctx, &grpc.StatsContainerRequest{ContainerId: "c"})
	assert.ErrorIs(t, err, errMigrationNotReceived)
	assert.NoError(t, ctx.Err(), "stats waited for the receive")

	_, err = k.sendReq(ctx, &grpc.CheckRequest{})
	assert.NoError(t, err)
}
