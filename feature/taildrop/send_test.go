// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package taildrop

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"tailscale.com/tstest"
	"tailscale.com/tstime"
	"tailscale.com/util/must"
)

func TestPutFileSymlink(t *testing.T) {
	t.Parallel()

	for _, offset := range []int64{0, 2} {
		t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
			dir := t.TempDir()
			outside := filepath.Join(t.TempDir(), "outside")
			const original = "original"
			if err := os.WriteFile(outside, []byte(original), 0o600); err != nil {
				t.Fatal(err)
			}
			id := clientID("peer")
			if err := os.Symlink(outside, filepath.Join(dir, "file.txt"+id.partialSuffix())); err != nil {
				t.Skipf("cannot create symlinks: %v", err)
			}
			fops := must.Get(newFileOps(dir))
			mgr := managerOptions{Logf: t.Logf, fileOps: fops, DirectFileMode: true}.New()
			t.Cleanup(mgr.Shutdown)

			if _, err := mgr.PutFile(id, "file.txt", strings.NewReader("payload"), offset, 7); err == nil {
				t.Fatal("PutFile succeeded through a symlink outside the Taildrop root")
			}
			got, err := os.ReadFile(outside)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != original {
				t.Errorf("outside file contents = %q; want %q", got, original)
			}
		})
	}
}

func TestPutFile(t *testing.T) {
	const content = "hello, world"

	tests := []struct {
		name           string
		directFileMode bool
	}{
		{"DirectFileMode", true},
		{"NonDirectFileMode", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr := managerOptions{
				Logf:           t.Logf,
				Clock:          tstime.DefaultClock{},
				State:          nil,
				fileOps:        must.Get(newFileOps(dir)),
				DirectFileMode: tt.directFileMode,
				SendFileNotify: func() {},
			}.New()
			t.Cleanup(mgr.Shutdown)

			id := clientID("0")
			n, err := mgr.PutFile(id, "file.txt", strings.NewReader(content), 0, int64(len(content)))
			if err != nil {
				t.Fatalf("PutFile error: %v", err)
			}
			if n != int64(len(content)) {
				t.Errorf("wrote %d bytes; want %d", n, len(content))
			}

			path := filepath.Join(dir, "file.txt")

			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("ReadFile %q: %v", path, err)
			}
			if string(got) != content {
				t.Errorf("file contents = %q; want %q", string(got), content)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				if strings.Contains(entry.Name(), ".partial") {
					t.Errorf("unexpected partial file left behind: %s", entry.Name())
				}
			}
		})
	}
}

func TestPutFileTruncatesStalePartialAtOffsetZero(t *testing.T) {
	dir := t.TempDir()
	mgr := managerOptions{
		Logf:           t.Logf,
		fileOps:        must.Get(newFileOps(dir)),
		SendFileNotify: func() {},
	}.New()
	t.Cleanup(mgr.Shutdown)

	id := clientID("peer")
	r := io.MultiReader(strings.NewReader(strings.Repeat("A", 500)), iotest.ErrReader(io.ErrUnexpectedEOF))
	if _, err := mgr.PutFile(id, "doc.txt", r, 0, -1); err == nil {
		t.Fatal("first PutFile succeeded, want unexpected EOF")
	}

	n, err := mgr.PutFile(id, "doc.txt", strings.NewReader("short"), 0, 5)
	if err != nil {
		t.Fatalf("second PutFile error: %v", err)
	}
	if n != 5 {
		t.Fatalf("second PutFile length = %d, want 5", n)
	}
	got, err := os.ReadFile(filepath.Join(dir, "doc.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "short" {
		t.Fatalf("doc.txt contents = %q (len %d), want %q", got, len(got), "short")
	}
}

func TestPutFileProgressAndConcurrentConflict(t *testing.T) {
	dir := t.TempDir()
	var notified atomic.Int32
	mgr := managerOptions{
		Logf:           t.Logf,
		fileOps:        must.Get(newFileOps(dir)),
		SendFileNotify: func() { notified.Add(1) },
	}.New()
	t.Cleanup(mgr.Shutdown)

	id := clientID("peer")
	pr, pw := io.Pipe()
	type putResult struct {
		n   int64
		err error
	}
	done := make(chan putResult, 1)
	go func() {
		n, err := mgr.PutFile(id, "file.txt", pr, 0, 11)
		done <- putResult{n, err}
	}()

	if _, err := pw.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	var gotReceived int64
	for {
		files := mgr.IncomingFiles()
		if len(files) == 1 && files[0].Received == 5 {
			gotReceived = files[0].Received
			break
		}
		if len(files) == 1 {
			gotReceived = files[0].Received
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if gotReceived != 5 {
		t.Errorf("IncomingFiles Received = %d, want 5", gotReceived)
	}
	if notified.Load() < 1 {
		t.Errorf("SendFileNotify count = %d, want >= 1", notified.Load())
	}

	if _, err := mgr.PutFile(id, "file.txt", strings.NewReader("XX"), 2, 2); !errors.Is(err, ErrFileExists) {
		t.Errorf("concurrent PutFile err = %v, want ErrFileExists", err)
	}

	if _, err := pw.Write([]byte(" world")); err != nil {
		t.Fatal(err)
	}
	pw.Close()

	res := <-done
	if res.err != nil || res.n != 11 {
		t.Fatalf("first PutFile = (%d, %v), want (11, nil)", res.n, res.err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "file.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello world" {
		t.Fatalf("file.txt contents = %q, want %q", got, "hello world")
	}
}

func TestPutFileResumeCancelsDeleter(t *testing.T) {
	dir := t.TempDir()
	clock := tstest.NewClock(tstest.ClockOpts{Start: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)})
	mgr := managerOptions{
		Logf:           t.Logf,
		Clock:          tstime.DefaultClock{Clock: clock},
		fileOps:        must.Get(newFileOps(dir)),
		SendFileNotify: func() {},
	}.New()
	t.Cleanup(mgr.Shutdown)

	id := clientID("peer")
	r := io.MultiReader(strings.NewReader("hello"), iotest.ErrReader(io.ErrUnexpectedEOF))
	if _, err := mgr.PutFile(id, "resume.txt", r, 0, -1); err == nil {
		t.Fatal("initial PutFile succeeded, want error")
	}

	clock.Advance(deleteDelay - time.Second)
	pr, pw := io.Pipe()
	type putResult struct {
		n   int64
		err error
	}
	done := make(chan putResult, 1)
	go func() {
		n, err := mgr.PutFile(id, "resume.txt", pr, 5, 6)
		done <- putResult{n, err}
	}()

	// Wait until the resumed PutFile is registered before advancing past deleteDelay.
	deadline := time.Now().Add(2 * time.Second)
	for len(mgr.IncomingFiles()) == 0 {
		if time.Now().After(deadline) {
			pw.Close()
			t.Fatal("timed out waiting for resumed PutFile to start")
		}
		time.Sleep(time.Millisecond)
	}

	clock.Advance(2 * time.Second)
	time.Sleep(20 * time.Millisecond)

	if _, err := pw.Write([]byte(" world")); err != nil {
		t.Fatal(err)
	}
	pw.Close()

	res := <-done
	if res.err != nil || res.n != 11 {
		t.Fatalf("resumed PutFile = (%d, %v), want (11, nil)", res.n, res.err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "resume.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello world" {
		t.Fatalf("resume.txt contents = %q, want %q", got, "hello world")
	}
}
