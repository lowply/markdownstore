package markdownstore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMutationLockCleanup(t *testing.T) {
	operationError := errors.New("operation failed")
	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "success"},
		{name: "operation error", err: operationError},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			lockPath := filepath.Join(directory, ".markdownstore.lock")
			err := (&Store{}).withDirectoryLock(directory, &sync.Mutex{}, func() error {
				if _, err := os.Stat(lockPath); err != nil {
					return fmt.Errorf("lock is not present during the operation: %w", err)
				}
				return test.err
			})
			if err != test.err {
				t.Fatalf("error = %v, want %v", err, test.err)
			}
			assertMutationLockAbsent(t, directory)
		})
	}

	t.Run("panic", func(t *testing.T) {
		directory := t.TempDir()
		func() {
			defer func() {
				if recovered := recover(); recovered != operationError {
					t.Fatalf("panic = %v, want %v", recovered, operationError)
				}
			}()
			_ = (&Store{}).withDirectoryLock(directory, &sync.Mutex{}, func() error {
				panic(operationError)
			})
		}()
		assertMutationLockAbsent(t, directory)
	})
}

func TestMutationLockRetriesUnlinkedFile(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement=%t", replace), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), ".markdownstore.lock")
			stale, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer stale.Close()
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if replace {
				if err := os.WriteFile(path, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			locked, err := acquireMutationLock(path, stale)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := releaseMutationLock(path, locked); err != nil {
					t.Error(err)
				}
			}()
			lockedInfo, err := locked.Stat()
			if err != nil {
				t.Fatal(err)
			}
			currentInfo, err := os.Stat(path)
			if err != nil || !os.SameFile(lockedInfo, currentInfo) {
				t.Fatalf("acquired an unlinked lock file: %v", err)
			}
		})
	}
}

func TestMutationLockPreservesReplacement(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, ".markdownstore.lock")
	operationError := errors.New("operation failed")
	err := (&Store{}).withDirectoryLock(directory, &sync.Mutex{}, func() error {
		if err := os.Remove(path); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte("replacement"), 0o600); err != nil {
			return err
		}
		return operationError
	})
	if !errors.Is(err, operationError) || !strings.Contains(err.Error(), "mutation lock changed while held") {
		t.Fatalf("error = %v, want operation and changed lock errors", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "replacement" {
		t.Fatalf("replacement = %q, error = %v", data, err)
	}
}

func TestMutationLockAcrossProcesses(t *testing.T) {
	const directoryEnv = "MARKDOWNSTORE_LOCK_TEST_DIR"
	const workers, rounds = 5, 12
	if directory := os.Getenv(directoryEnv); directory != "" {
		fmt.Fprintln(os.Stdout, "ready")
		if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
			t.Fatal(err)
		}
		for range rounds {
			err := (&Store{}).withDirectoryLock(directory, &sync.Mutex{}, func() error {
				marker := filepath.Join(directory, ".active")
				file, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
				if err != nil {
					return fmt.Errorf("overlapping critical sections: %w", err)
				}
				defer os.Remove(marker)
				if err := file.Close(); err != nil {
					return err
				}
				time.Sleep(2 * time.Millisecond)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		return
	}

	directory := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	type child struct {
		command *exec.Cmd
		input   io.WriteCloser
		output  *bufio.Reader
		stderr  *bytes.Buffer
	}
	children := make([]child, 0, workers)
	for range workers {
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMutationLockAcrossProcesses$", "-test.count=1")
		command.Env = append(os.Environ(), directoryEnv+"="+directory)
		input, err := command.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := command.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		stderr := &bytes.Buffer{}
		command.Stderr = stderr
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		output := bufio.NewReader(stdout)
		children = append(children, child{command, input, output, stderr})
		if line, err := output.ReadString('\n'); err != nil || line != "ready\n" {
			t.Fatalf("child readiness = %q, error = %v", line, err)
		}
	}
	for _, child := range children {
		if _, err := io.WriteString(child.input, "start\n"); err != nil {
			t.Error(err)
		}
		if err := child.input.Close(); err != nil {
			t.Error(err)
		}
	}
	for _, child := range children {
		output, readErr := io.ReadAll(child.output)
		if err := child.command.Wait(); err != nil || readErr != nil {
			t.Errorf("child: %v, read: %v, stdout: %s, stderr: %s", err, readErr, output, child.stderr)
		}
	}
	assertMutationLockAbsent(t, directory)
}

func assertMutationLockAbsent(t *testing.T, directory string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(directory, ".markdownstore.lock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mutation lock remains: %v", err)
	}
}
