package sink

import (
	"context"
	"encoding/json"

	goredis "github.com/redis/go-redis/v9"
	"github.com/zebran-kamruzzaman/wal-stream/internal/replication"
)

type Redis struct {
	client  *goredis.Client
	channel string
}

func NewRedis(url, channel string) (*Redis, error) {
	opts, err := goredis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	return &Redis{
		client:  goredis.NewClient(opts),
		channel: channel,
	}, nil
}

func (s *Redis) Send(ctx context.Context, event replication.ChangeEvent) error {
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return s.client.Publish(ctx, s.channel, b).Err()
}

func (s *Redis) Close() error { return s.client.Close() }
