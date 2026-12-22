//go:build windows

package server

import (
	"os"
	"os/exec"
)

func setupProcess(cmd *exec.Cmd) {}

func exitCode(ps *os.ProcessState) int32 { return int32(ps.ExitCode()) }
