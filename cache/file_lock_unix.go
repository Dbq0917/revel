// Copyright (c) 2012-2016 The Revel Framework Authors, All rights reserved.
// Revel Framework source code and usage is governed by a MIT style
// license that can be found in the LICENSE file.

//go:build !windows
// +build !windows

package cache

import (
	"os"
	"syscall"
)

// lockFileExclusive acquires an advisory exclusive lock on f. flock locks are
// associated with the open file description and released automatically when
// the file is closed or the process exits (including after SIGKILL/power loss
// of the process).
func lockFileExclusive(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
}

func unlockFileExclusive(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
