package main

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// acquirePollerOwnership serializes every process that may write scheduler,
// incident, or metric-queue state under the same persistent data directory.
func acquirePollerOwnership(dataDir string) (*os.File, error) {
	if dataDir == "" {
		return nil, errors.New("persistent data directory is required for poller ownership")
	}
	dirInfo, err := os.Lstat(dataDir)
	if err != nil || !dirInfo.IsDir() || dirInfo.Mode()&os.ModeSymlink != 0 || dirInfo.Mode().Perm()&0077 != 0 {
		return nil, errors.New("persistent data directory is unavailable or not private")
	}
	dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
	if !ok || dirStat.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("persistent data directory has unexpected ownership")
	}
	path := filepath.Join(dataDir, ".poller.lock")
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, errors.New("poller ownership lock is unavailable or unsafe")
	}
	file := os.NewFile(uintptr(fd), ".poller.lock")
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil || st.Mode&syscall.S_IFMT != syscall.S_IFREG || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Mode&0777 != 0600 {
		_ = file.Close()
		return nil, errors.New("poller ownership lock is unavailable or unsafe")
	}
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, errors.New("another poller already owns the persistent data directory")
	}
	return file, nil
}
