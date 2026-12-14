package main

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
)

const (
	// singleInstanceAddr is the loopback endpoint the primary instance listens
	// on so a second launch can ask it to surface its window.
	singleInstanceAddr = "127.0.0.1:52341"
	singleInstanceCmd  = "SHOW"
)

// singleInstance owns the process-wide lock and the loopback IPC listener used
// to forward a second launch to the already-running primary instance.
type singleInstance struct {
	listener net.Listener
	release  func()
	once     sync.Once
}

// startSingleInstance acquires the OS mutex first, then binds the loopback IPC
// listener. It returns primary=false when another instance already owns the
// lock; in that case the caller should signal the existing instance and exit.
func startSingleInstance() (*singleInstance, bool) {
	releaseLock, alreadyRunning := acquireInstanceLock()
	if alreadyRunning {
		return nil, false
	}
	listener, err := net.Listen("tcp", singleInstanceAddr)
	if err != nil {
		// The lock is new but the IPC port is busy (e.g. a stale or unrelated
		// process). Treat it as another running instance to stay safe.
		if releaseLock != nil {
			releaseLock()
		}
		logging.Infof("desktop: single-instance IPC listen failed (%v); treating as duplicate", err)
		return nil, false
	}
	return &singleInstance{listener: listener, release: releaseLock}, true
}

// Serve starts accepting IPC connections in the background. onShow is invoked
// whenever a second launch sends the SHOW command.
func (s *singleInstance) Serve(onShow func()) {
	if s == nil || s.listener == nil {
		return
	}
	go func() {
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				return
			}
			go handleInstanceConn(conn, onShow)
		}
	}()
}

func handleInstanceConn(conn net.Conn, onShow func()) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil && line == "" {
		return
	}
	if strings.TrimSpace(line) == singleInstanceCmd {
		logging.Infof("desktop: received SHOW from a second launch")
		if onShow != nil {
			onShow()
		}
	}
}

// Release stops the IPC listener and frees the OS mutex. It is safe to call
// more than once.
func (s *singleInstance) Release() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		if s.listener != nil {
			_ = s.listener.Close()
		}
		if s.release != nil {
			s.release()
		}
	})
}

// notifyExistingInstance asks the primary instance to restore its window. It
// retries briefly so a launch that races the primary's listener startup still
// reaches it.
func notifyExistingInstance() error {
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		conn, err := net.DialTimeout("tcp", singleInstanceAddr, 500*time.Millisecond)
		if err == nil {
			_, werr := conn.Write([]byte(singleInstanceCmd + "\n"))
			_ = conn.Close()
			if werr == nil {
				return nil
			}
			lastErr = werr
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("could not reach existing instance")
	}
	return lastErr
}
