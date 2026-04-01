// Package store provides the underlying persistence and locking mechanisms
// for the echox middleware suite.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore is a Redis-backed implementation of the Store interface.
// It provides distributed caching and locking capabilities suitable for
// multi-instance production deployments.
type RedisStore struct {
	client *redis.Client
}

// RedisConfig holds configuration options for the Redis client.
type RedisConfig struct {
	// Addr is the Redis server address (e.g., "localhost:6379")
	Addr string
	// Password is the Redis server password (optional)
	Password string
	// DB is the Redis database number to use
	DB int
	// PoolSize is the maximum number of socket connections
	PoolSize int
	// MinIdleConns is the minimum number of idle connections
	MinIdleConns int
}

// NewRedisStore creates a new RedisStore with the given address.
// This is a convenience function for simple configurations.
func NewRedisStore(addr string) *RedisStore {
	return NewRedisStoreWithConfig(RedisConfig{
		Addr:         addr,
		PoolSize:     10,
		MinIdleConns: 5,
	})
}

// NewRedisStoreWithConfig creates a new RedisStore with custom configuration.
// Use this for production environments where you need fine-grained control
// over connection pooling and other Redis settings.
func NewRedisStoreWithConfig(cfg RedisConfig) *RedisStore {
	poolSize := cfg.PoolSize
	if poolSize == 0 {
		poolSize = 10
	}
	minIdleConns := cfg.MinIdleConns
	if minIdleConns == 0 {
		minIdleConns = 5
	}

	return &RedisStore{
		client: redis.NewClient(&redis.Options{
			Addr:         cfg.Addr,
			Password:     cfg.Password,
			DB:           cfg.DB,
			PoolSize:     poolSize,
			MinIdleConns: minIdleConns,
		}),
	}
}

// Get retrieves a cached Entry by its key from Redis.
// Returns ErrNotFound if the key does not exist or has expired.
func (r *RedisStore) Get(ctx context.Context, key string) (*Entry, error) {
	val, err := r.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	var e Entry
	if err := json.Unmarshal([]byte(val), &e); err != nil {
		return nil, err
	}
	return &e, nil
}

// Save persists an Entry into Redis with a specific time-to-live (TTL).
// The Entry is serialized as JSON before storage.
func (r *RedisStore) Save(ctx context.Context, key string, entry *Entry, ttl time.Duration) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, key, data, ttl).Err()
}

// Delete removes a specific entry from Redis immediately.
func (r *RedisStore) Delete(ctx context.Context, key string) error {
	return r.client.Del(ctx, key).Err()
}

// Lock attempts to acquire a distributed lock for a given key using SET NX PX pattern.
// This ensures atomicity: only one process can acquire the lock at a time.
// The lock automatically expires after the TTL to prevent deadlocks.
func (r *RedisStore) Lock(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	// Use lock: prefix to avoid collisions with cached data
	lockKey := "lock:" + key
	return r.client.SetNX(ctx, lockKey, "1", ttl).Result()
}

// Unlock releases the lock for the given key.
func (r *RedisStore) Unlock(ctx context.Context, key string) error {
	lockKey := "lock:" + key
	return r.client.Del(ctx, lockKey).Err()
}

// Close closes the Redis client connection.
// Call this when shutting down the application to release resources.
func (r *RedisStore) Close() error {
	return r.client.Close()
}

// Ping checks if the Redis connection is alive.
func (r *RedisStore) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}