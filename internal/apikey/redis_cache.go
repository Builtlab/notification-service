package apikey

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

// Cache caches verified ServiceKey records by their SHA-256 key hash.
type Cache interface {
	Get(ctx context.Context, keyHash string) (ServiceKey, bool)
	Set(ctx context.Context, keyHash string, k ServiceKey, ttl time.Duration)
	Delete(ctx context.Context, keyHash string)
}

// RedisCache implements Cache backed by Redis so key updates and revocations propagate across all replicas.
type RedisCache struct {
	client *redis.Client
	prefix string
}

// NewRedisCache creates a Redis-backed API key cache.
func NewRedisCache(client *redis.Client, prefix string) *RedisCache {
	if prefix == "" {
		prefix = "ntf:apikey:"
	}
	return &RedisCache{
		client: client,
		prefix: prefix,
	}
}

func (c *RedisCache) Get(ctx context.Context, keyHash string) (ServiceKey, bool) {
	raw, err := c.client.Get(ctx, c.prefix+keyHash).Bytes()
	if err != nil {
		return ServiceKey{}, false
	}
	var k ServiceKey
	if err := json.Unmarshal(raw, &k); err != nil {
		return ServiceKey{}, false
	}
	k.KeyHash = keyHash
	return k, true
}

func (c *RedisCache) Set(ctx context.Context, keyHash string, k ServiceKey, ttl time.Duration) {
	raw, err := json.Marshal(k)
	if err != nil {
		return
	}
	_ = c.client.Set(ctx, c.prefix+keyHash, raw, ttl).Err()
}

func (c *RedisCache) Delete(ctx context.Context, keyHash string) {
	_ = c.client.Del(ctx, c.prefix+keyHash).Err()
}
