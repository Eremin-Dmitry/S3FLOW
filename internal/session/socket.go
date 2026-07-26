package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

type Snapshot struct {
	Job      jobs.Job           `json:"job"`
	PID      int                `json:"pid"`
	SentAt   time.Time          `json:"sent_at"`
	Adaptive *adaptive.Snapshot `json:"adaptive,omitempty"`
}

type Server struct {
	listener net.Listener
	path     string
	pid      int

	mu          sync.Mutex
	last        Snapshot
	hasLast     bool
	subscribers map[chan Snapshot]struct{}
	done        chan struct{}
	closeOnce   sync.Once
}

func Listen(path string, pid int) (*Server, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("session socket path must be absolute")
	}
	if pid <= 0 {
		return nil, errors.New("session server PID must be positive")
	}
	if err := removeStaleSocket(path); err != nil {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen on session socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("secure session socket: %w", err)
	}
	return &Server{
		listener:    listener,
		path:        path,
		pid:         pid,
		subscribers: make(map[chan Snapshot]struct{}),
		done:        make(chan struct{}),
	}, nil
}

func (s *Server) Serve(ctx context.Context) error {
	if ctx == nil {
		return errors.New("session server context is nil")
	}
	go func() {
		select {
		case <-ctx.Done():
			_ = s.listener.Close()
		case <-s.done:
		}
	}()
	for {
		connection, err := s.listener.Accept()
		if err != nil {
			if ctx.Err() != nil || s.closed() {
				return nil
			}
			return fmt.Errorf("accept session connection: %w", err)
		}
		go s.serveConnection(ctx, connection)
	}
}

func (s *Server) Publish(job jobs.Job) {
	snapshot := Snapshot{
		Job:    job,
		PID:    s.pid,
		SentAt: time.Now().UTC(),
	}
	s.mu.Lock()
	if s.last.Adaptive != nil {
		copy := *s.last.Adaptive
		snapshot.Adaptive = &copy
	}
	s.publishLocked(snapshot)
	s.mu.Unlock()
}

func (s *Server) PublishAdaptive(snapshot adaptive.Snapshot) {
	copy := snapshot
	s.mu.Lock()
	if !s.hasLast || string(s.last.Job.ID) != snapshot.TransferID {
		s.mu.Unlock()
		return
	}
	if s.last.Adaptive != nil &&
		observationCount(*s.last.Adaptive) > observationCount(snapshot) {
		s.mu.Unlock()
		return
	}
	updated := s.last
	updated.Adaptive = &copy
	updated.SentAt = time.Now().UTC()
	s.publishLocked(updated)
	s.mu.Unlock()
}

func (s *Server) publishLocked(snapshot Snapshot) {
	s.last = snapshot
	s.hasLast = true
	for subscriber := range s.subscribers {
		select {
		case subscriber <- snapshot:
		default:
			select {
			case <-subscriber:
			default:
			}
			subscriber <- snapshot
		}
	}
}

func (s *Server) Close() error {
	var result error
	s.closeOnce.Do(func() {
		close(s.done)
		result = errors.Join(s.listener.Close(), removeSocket(s.path))
	})
	return result
}

func (s *Server) serveConnection(ctx context.Context, connection net.Conn) {
	defer connection.Close()
	updates := make(chan Snapshot, 1)
	s.mu.Lock()
	if s.hasLast {
		updates <- s.last
	}
	s.subscribers[updates] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subscribers, updates)
		s.mu.Unlock()
	}()

	encoder := json.NewEncoder(connection)
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case snapshot := <-updates:
			if err := encoder.Encode(snapshot); err != nil {
				return
			}
			if snapshot.Job.Status.IsTerminal() || snapshot.Job.Status == jobs.StatusPaused {
				return
			}
		}
	}
}

func (s *Server) closed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func Watch(
	ctx context.Context,
	socketPath string,
	onSnapshot func(Snapshot) error,
) error {
	if ctx == nil {
		return errors.New("session watch context is nil")
	}
	if onSnapshot == nil {
		return errors.New("session snapshot callback is nil")
	}
	var dialer net.Dialer
	connection, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return fmt.Errorf("connect to session: %w", err)
	}
	defer connection.Close()
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	go func() {
		<-watchCtx.Done()
		_ = connection.Close()
	}()
	decoder := json.NewDecoder(connection)
	for {
		var snapshot Snapshot
		if err := decoder.Decode(&snapshot); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, os.ErrClosed) {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("read session snapshot: %w", err)
		}
		if err := onSnapshot(snapshot); err != nil {
			return err
		}
		if snapshot.Job.Status.IsTerminal() || snapshot.Job.Status == jobs.StatusPaused {
			return nil
		}
	}
}

func socketPath(directory string, jobID jobs.ID) string {
	sum := sha256.Sum256([]byte(directory + "\x00" + string(jobID)))
	return filepath.Join(
		os.TempDir(),
		"s3flow-"+hex.EncodeToString(sum[:12])+".sock",
	)
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect session socket: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return errors.New("session socket path exists and is not a socket")
	}
	connection, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
	if dialErr == nil {
		_ = connection.Close()
		return errors.New("session socket is already active")
	}
	return removeSocket(path)
}

func removeSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return errors.New("refusing to remove non-socket session path")
	}
	return os.Remove(path)
}
