package kafka

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
)

type Client struct {
	producer sarama.SyncProducer
	consumer sarama.ConsumerGroup
	brokers  []string
	logger   *logrus.Logger
}

type Config struct {
	Brokers []string
	GroupID string
}

func NewClient(config Config, logger *logrus.Logger) (*Client, error) {
	saramaConfig := sarama.NewConfig()
	saramaConfig.Producer.RequiredAcks = sarama.WaitForAll
	saramaConfig.Producer.Retry.Max = 5
	saramaConfig.Producer.Return.Successes = true
	saramaConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	saramaConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
	saramaConfig.Consumer.Group.Session.Timeout = 10 * time.Second
	saramaConfig.Consumer.Group.Heartbeat.Interval = 3 * time.Second

	producer, err := sarama.NewSyncProducer(config.Brokers, saramaConfig)
	if err != nil {
		return nil, err
	}

	consumer, err := sarama.NewConsumerGroup(config.Brokers, config.GroupID, saramaConfig)
	if err != nil {
		producer.Close()
		return nil, err
	}

	return &Client{
		producer: producer,
		consumer: consumer,
		brokers:  config.Brokers,
		logger:   logger,
	}, nil
}

func (c *Client) Publish(topic string, message interface{}) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(data),
	}

	partition, offset, err := c.producer.SendMessage(msg)
	if err != nil {
		c.logger.WithError(err).Error("Failed to publish message")
		return err
	}

	c.logger.WithFields(logrus.Fields{
		"topic":     topic,
		"partition": partition,
		"offset":    offset,
	}).Debug("Message published successfully")

	return nil
}

type ConsumerHandler struct {
	MessageHandler func([]byte) error
	Logger         *logrus.Logger
}

func (h *ConsumerHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *ConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				return nil
			}

			err := h.MessageHandler(message.Value)
			if err != nil {
				h.Logger.WithError(err).Error("Failed to handle message")
				continue
			}

			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}

func (c *Client) Subscribe(ctx context.Context, topics []string, handler func([]byte) error) error {
	consumerHandler := &ConsumerHandler{
		MessageHandler: handler,
		Logger:         c.logger,
	}

	for {
		err := c.consumer.Consume(ctx, topics, consumerHandler)
		if err != nil {
			c.logger.WithError(err).Error("Error from consumer")
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (c *Client) Close() error {
	if err := c.producer.Close(); err != nil {
		c.logger.WithError(err).Error("Failed to close producer")
		return err
	}

	if err := c.consumer.Close(); err != nil {
		c.logger.WithError(err).Error("Failed to close consumer")
		return err
	}

	return nil
}

func ParseBrokers(brokers string) []string {
	return strings.Split(brokers, ",")
}
