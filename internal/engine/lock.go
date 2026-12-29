package engine

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

const lockFileName = "LOCK"

// ErrRunLocked is returned when another writer already holds the run's LOCK file.
var ErrRunLocked = errors.New("engine: run is locked by another writer")

type runLock struct {
	file *os.File
}

// acquireRunLock takes an exclusive non-blocking flock on <dir>/LOCK.
// The LOCK file is never deleted or renamed.
func acquireRunLock(dir string) (*runLock, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(dir, lockFileName)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		closeErr := f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrRunLocked
		}
		return nil, errors.Join(err, closeErr)
	}
	return &runLock{file: f}, nil
}

// Release unlocks and closes the LOCK file descriptor without removing the file.
func (l *runLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return errors.Join(unlockErr, closeErr)
	}
	return closeErr
}

// IsLocked probes whether another writer currently holds <dataDir>/runs/<runID>/LOCK
// without blocking or modifying/deleting the LOCK file.
func IsLocked(dataDir, runID string) (bool, error) {
	lockPath := filepath.Join(runDir(dataDir, runID), lockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		closeErr := f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return true, closeErr
		}
		return false, errors.Join(err, closeErr)
	}
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	return false, errors.Join(unlockErr, closeErr)
}
