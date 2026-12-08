package markdownstore

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func acquireMutationLock(path string, file *os.File) (*os.File, error) {
	for {
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
			file.Close()
			return nil, fmt.Errorf("lock canonical directory: %w", err)
		}
		fileInfo, err := file.Stat()
		if err != nil {
			file.Close()
			return nil, fmt.Errorf("stat open mutation lock: %w", err)
		}
		pathInfo, statErr := os.Stat(path)
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			file.Close()
			return nil, fmt.Errorf("stat mutation lock path: %w", statErr)
		}
		if statErr == nil && os.SameFile(fileInfo, pathInfo) {
			return file, nil
		}

		// A previous holder may have removed the file while this process waited.
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("close stale mutation lock: %w", err)
		}
		file, err = os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open mutation lock: %w", err)
		}
	}
}

func releaseMutationLock(path string, file *os.File) (err error) {
	defer func() {
		if unlockErr := syscall.Flock(int(file.Fd()), syscall.LOCK_UN); unlockErr != nil {
			err = errors.Join(err, fmt.Errorf("unlock canonical directory: %w", unlockErr))
		}
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close mutation lock: %w", closeErr))
		}
	}()

	fileInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat open mutation lock: %w", err)
	}
	pathInfo, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat mutation lock path: %w", err)
	}
	if !os.SameFile(fileInfo, pathInfo) {
		return fmt.Errorf("mutation lock changed while held")
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove mutation lock: %w", err)
	}
	return nil
}
