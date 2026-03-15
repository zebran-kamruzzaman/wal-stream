package sink

import (
	"context"
	"encoding/json"
	"os"
	"sync"

	"github.com/zebran-kamruzzaman/wal-stream/internal/replication"
)

type File struct {
	f  *os.File
	mu sync.Mutex
}

func NewFile(path string) (*File, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	return &File{f: f}, nil
}

func (s *File) Send(_ context.Context, event replication.ChangeEvent) error {
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.f.Write(append(b, '\n'))
	return err
}

func (s *File) Close() error { return s.f.Close() }
