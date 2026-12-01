// Copyright (c) 2026 Agones Authors
//
// SPDX-License-Identifier: Apache-2.0
//

package virtcontainers

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/kata-containers/kata-containers/src/runtime/pkg/device/config"
	"github.com/kata-containers/kata-containers/src/runtime/virtcontainers/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeVirtiofsdCH returns a cloudHypervisor whose virtiofsd is a script that runs until killed.
func fakeVirtiofsdCH(t *testing.T) *cloudHypervisor {
	dir := t.TempDir()
	script := filepath.Join(dir, "virtiofsd")
	require.NoError(t, os.WriteFile(script, []byte("#!/bin/sh\nexec sleep 60\n"), 0o755))
	shared := filepath.Join(dir, "shared")
	require.NoError(t, os.Mkdir(shared, 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "sb"), 0o755))

	clh := &cloudHypervisor{id: "sb", migrationOut: newMigrationSend()}
	clh.config.VMStorePath = dir
	clh.config.SharedFS = config.VirtioFS
	sock, err := clh.virtioFsSocketPath(clh.id)
	require.NoError(t, err)
	clh.virtiofsDaemon = &virtiofsd{path: script, sourcePath: shared, socketPath: sock}
	return clh
}

// killPid kills a fake virtiofsd; never pid 0, which would signal the test's process group.
func killPid(pid int) {
	if pid > 0 {
		syscall.Kill(pid, syscall.SIGKILL)
	}
}

func TestRestartVirtiofsDaemon(t *testing.T) {
	defer func(d time.Duration) { virtiofsdExitWait = d }(virtiofsdExitWait)
	virtiofsdExitWait = 100 * time.Millisecond
	// TestMain fakes process starts with the test's own PID; these need real processes.
	defer func(f func(*exec.Cmd) error) { utils.StartCmd = f }(utils.StartCmd)
	utils.StartCmd = func(c *exec.Cmd) error { return c.Start() }
	ctx := context.Background()

	t.Run("still running", func(t *testing.T) {
		// A send that failed before the snapshot: virtiofsd is still connected.
		clh := fakeVirtiofsdCH(t)
		require.NoError(t, clh.setupVirtiofsDaemon(ctx))
		pid := clh.state.VirtiofsDaemonPid
		defer killPid(pid)

		assert.NoError(t, clh.restartVirtiofsDaemon(ctx))
		assert.Equal(t, pid, clh.state.VirtiofsDaemonPid)
	})

	t.Run("exited", func(t *testing.T) {
		clh := fakeVirtiofsdCH(t)
		clh.migrationOut.set(sendSending)
		require.NoError(t, clh.setupVirtiofsDaemon(ctx))
		pid := clh.state.VirtiofsDaemonPid
		require.NoError(t, syscall.Kill(pid, syscall.SIGKILL))

		require.NoError(t, clh.restartVirtiofsDaemon(ctx))
		newPid := clh.state.VirtiofsDaemonPid
		defer killPid(newPid)
		assert.NotEqual(t, pid, newPid)
		sock, _ := clh.virtioFsSocketPath(clh.id)
		fi, err := os.Stat(sock)
		require.NoError(t, err)
		assert.Equal(t, os.ModeSocket, fi.Mode().Type())
		select {
		case <-clh.virtiofsdQuit:
			t.Fatal("the new virtiofsd's quit channel is already closed")
		default:
		}
	})

	t.Run("not virtiofsd", func(t *testing.T) {
		quit := make(chan struct{})
		close(quit)
		clh := &cloudHypervisor{virtiofsDaemon: &nydusd{}, virtiofsdQuit: quit}
		assert.Error(t, clh.restartVirtiofsDaemon(ctx))
	})

	t.Run("no shared filesystem", func(t *testing.T) {
		assert.NoError(t, (&cloudHypervisor{}).restartVirtiofsDaemon(ctx))
	})
}
