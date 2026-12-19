// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package memnet

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestPipeHello(t *testing.T) {
	p := NewPipe("p1", 1<<16)
	msg := "Hello, World!"
	if n, err := p.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	} else if n != len(msg) {
		t.Errorf("p.Write(%q) n=%d, want %d", msg, n, len(msg))
	}
	b := make([]byte, len(msg))
	if n, err := p.Read(b); err != nil {
		t.Fatal(err)
	} else if n != len(b) {
		t.Errorf("p.Read(%q) n=%d, want %d", string(b[:n]), n, len(b))
	}
	if got := string(b); got != msg {
		t.Errorf("p.Read: %q, want %q", got, msg)
	}
}

func TestPipeTimeout(t *testing.T) {
	t.Run("write", func(t *testing.T) {
		p := NewPipe("p1", 1<<16)
		p.SetWriteDeadline(time.Now().Add(-1 * time.Second))
		n, err := p.Write([]byte{'h'})
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("missing write timeout got err: %v", err)
		}
		if n != 0 {
			t.Errorf("n=%d on timeout", n)
		}
	})
	t.Run("read", func(t *testing.T) {
		p := NewPipe("p1", 1<<16)
		p.Write([]byte{'h'})

		p.SetReadDeadline(time.Now().Add(-1 * time.Second))
		b := make([]byte, 1)
		n, err := p.Read(b)
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("missing read timeout got err: %v", err)
		}
		if n != 0 {
			t.Errorf("n=%d on timeout", n)
		}
	})
	t.Run("block-write", func(t *testing.T) {
		p := NewPipe("p1", 1<<16)
		p.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
		if err := p.Block(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Write([]byte{'h'}); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("want write timeout got: %v", err)
		}
	})
	t.Run("block-read", func(t *testing.T) {
		p := NewPipe("p1", 1<<16)
		p.Write([]byte{'h', 'i'})
		p.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
		b := make([]byte, 1)
		if err := p.Block(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Read(b); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("want read timeout got: %v", err)
		}
	})
}

func TestLimit(t *testing.T) {
	p := NewPipe("p1", 1)
	errCh := make(chan error)
	go func() {
		n, err := p.Write([]byte{'a', 'b', 'c'})
		if err != nil {
			errCh <- err
		} else if n != 3 {
			errCh <- fmt.Errorf("p.Write n=%d, want 3", n)
		} else {
			errCh <- nil
		}
	}()
	b := make([]byte, 3)

	if n, err := p.Read(b); err != nil {
		t.Fatal(err)
	} else if n != 1 {
		t.Errorf("Read(%q): n=%d want 1", string(b), n)
	}
	if n, err := p.Read(b); err != nil {
		t.Fatal(err)
	} else if n != 1 {
		t.Errorf("Read(%q): n=%d want 1", string(b), n)
	}
	if n, err := p.Read(b); err != nil {
		t.Fatal(err)
	} else if n != 1 {
		t.Errorf("Read(%q): n=%d want 1", string(b), n)
	}

	if err := <-errCh; err != nil {
		t.Error(err)
	}
}

// TestDeadlineAfterClose checks that setting a deadline on a closed pipe
// doesn't leave a timer goroutine behind. An http.Server can do that if it's
// closed between accepting a conn and starting its TLS handshake, which sets
// the handshake deadlines. synctest.Test fails if a goroutine started in its
// bubble is still blocked when it returns.
func TestDeadlineAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPipe("p1", 1<<16)
		p.Close()
		dl := time.Now().Add(time.Hour)
		if err := p.SetReadDeadline(dl); err != nil {
			t.Fatal(err)
		}
		if err := p.SetWriteDeadline(dl); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPipeReadZeroLenNoSpin(t *testing.T) {
	p := NewPipe("p1", 16)
	if _, err := p.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		n, err := p.Read(nil)
		ch <- result{n, err}
	}()
	select {
	case res := <-ch:
		if res.n != 0 || res.err != nil {
			t.Fatalf("Read(nil) on open pipe = (%d, %v), want (0, nil)", res.n, res.err)
		}
	case <-time.After(time.Second):
		p.Close()
		t.Fatal("Read(nil) hung/spun")
	}

	buf := make([]byte, 2)
	if n, err := p.Read(buf); err != nil || string(buf[:n]) != "hi" {
		t.Fatalf("Read after Read(nil) = (%q, %v), want (%q, nil)", string(buf[:n]), err, "hi")
	}

	p.Close()
	if n, err := p.Read(nil); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read(nil) on closed empty pipe = (%d, %v), want (0, io.EOF)", n, err)
	}
}

func TestPipeBlockAfterCloseDoesNotDeadlockRead(t *testing.T) {
	p := NewPipe("p1", 16)
	p.Close()
	if err := p.Block(); err == nil {
		t.Fatal("Block on closed pipe succeeded; want error")
	}
	if err := p.Unblock(); err == nil || !strings.Contains(err.Error(), ".Unblock:") {
		t.Fatalf("Unblock on closed pipe err = %v; want error containing .Unblock:", err)
	}
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		n, err := p.Read(make([]byte, 1))
		ch <- result{n, err}
	}()
	select {
	case res := <-ch:
		if res.n != 0 || !errors.Is(res.err, io.EOF) {
			t.Fatalf("Read after Close+Block = (%d, %v), want (0, io.EOF)", res.n, res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("Read after Close+Block deadlocked")
	}
}

func TestPipeConcurrentWritersNoLostWakeup(t *testing.T) {
	for i := range 30 {
		p := NewPipe("p1", 1)
		if _, err := p.Write([]byte{'0'}); err != nil {
			t.Fatal(err)
		}
		errCh := make(chan error, 2)
		go func() {
			_, err := p.Write([]byte{'1'})
			errCh <- err
		}()
		go func() {
			_, err := p.Write([]byte{'2'})
			errCh <- err
		}()
		time.Sleep(time.Millisecond)

		done := make(chan struct{})
		var got [3]byte
		var readErr error
		go func() {
			defer close(done)
			for j := range 3 {
				if _, err := p.Read(got[j : j+1]); err != nil {
					readErr = err
					return
				}
			}
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			p.Close()
			t.Fatalf("iter %d: deadlock: lost wakeup between writers and reader", i)
		}
		if readErr != nil {
			t.Fatalf("iter %d: Read err = %v", i, readErr)
		}
		for range 2 {
			if err := <-errCh; err != nil {
				t.Fatalf("iter %d: Write err = %v", i, err)
			}
		}
		seen := map[byte]bool{got[0]: true, got[1]: true, got[2]: true}
		if !seen['0'] || !seen['1'] || !seen['2'] {
			t.Fatalf("iter %d: got bytes %q, want permutation of 012", i, got[:])
		}
		p.Close()
	}
}
