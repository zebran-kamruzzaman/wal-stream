package sink

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/zebran-kamruzzaman/wal-stream/internal/replication"
)

type Stdout struct{}

func NewStdout() *Stdout { return &Stdout{} }

func (s *Stdout) Send(_ context.Context, event replication.ChangeEvent) error {
	b, err := json.MarshalIndent(event, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

func (s *Stdout) Close() error { return nil }
