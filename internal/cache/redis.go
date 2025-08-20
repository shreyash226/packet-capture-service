package cache

import (
	"context"
	"strconv"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/sirupsen/logrus"
)

type Client struct {
	rdb    *redis.Client
	logger *logrus.Logger
}

type Config struct {
	Addr     string
	Password string
	DB       int
}

func NewClient(config Config, logger *logrus.Logger) *Client {
	rdb := redis.NewClient(&redis.Options{
		Addr:     config.Addr,
		Password: config.Password,
		DB:       config.DB,
	})

	return &Client{
		rdb:    rdb,
		logger: logger,
	}
}

func (c *Client) Ping(ctx context.Context) error {
	_, err := c.rdb.Ping(ctx).Result()
	return err
}

func (c *Client) IncrementSessionCounter(ctx context.Context, sessionID string) (int, error) {
	key := "session:" + sessionID
	result, err := c.rdb.Incr(ctx, key).Result()
	if err != nil {
		c.logger.WithError(err).Error("Failed to increment session counter")
		return 0, err
	}

	// Set expiration for the key (5 minutes)
	c.rdb.Expire(ctx, key, 5*time.Minute)

	c.logger.WithFields(logrus.Fields{
		"session_id": sessionID,
		"count":      result,
	}).Debug("Session counter incremented")

	return int(result), nil
}

func (c *Client) DecrementSessionCounter(ctx context.Context, sessionID string) error {
	key := "session:" + sessionID
	result, err := c.rdb.Decr(ctx, key).Result()
	if err != nil {
		c.logger.WithError(err).Error("Failed to decrement session counter")
		return err
	}

	// If counter reaches 0 or below, delete the key
	if result <= 0 {
		c.rdb.Del(ctx, key)
	}

	c.logger.WithFields(logrus.Fields{
		"session_id": sessionID,
		"count":      result,
	}).Debug("Session counter decremented")

	return nil
}

func (c *Client) GetSessionCount(ctx context.Context, sessionID string) (int, error) {
	key := "session:" + sessionID
	result, err := c.rdb.Get(ctx, key).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	count, err := strconv.Atoi(result)
	if err != nil {
		return 0, err
	}

	return count, nil
}

func (c *Client) SetSessionTimer(ctx context.Context, sessionID string, duration time.Duration) error {
	key := "timer:" + sessionID
	err := c.rdb.Set(ctx, key, "active", duration).Err()
	if err != nil {
		c.logger.WithError(err).Error("Failed to set session timer")
	}
	return err
}

func (c *Client) DeleteSessionTimer(ctx context.Context, sessionID string) error {
	key := "timer:" + sessionID
	err := c.rdb.Del(ctx, key).Err()
	if err != nil {
		c.logger.WithError(err).Error("Failed to delete session timer")
	}
	return err
}

func (c *Client) Close() error {
	return c.rdb.Close()
}
