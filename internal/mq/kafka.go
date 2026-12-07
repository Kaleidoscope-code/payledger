package mq

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type Message struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

type Publisher interface {
	Publish(ctx context.Context, msg Message) error
	Close() error
}

type HandlerFunc func(ctx context.Context, msg Message) error
type DeadLetterFunc func(ctx context.Context, msg Message, lastErr error) error

type Consumer interface {
	Run(ctx context.Context, handler HandlerFunc) error
	Close() error
}

type KafkaPublisher struct {
	writer *kafka.Writer
}

func NewKafkaPublisher(brokers []string) *KafkaPublisher {
	return &KafkaPublisher{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchTimeout:           20 * time.Millisecond,
			WriteTimeout:           5 * time.Second,
		},
	}
}

func (p *KafkaPublisher) Publish(ctx context.Context, msg Message) error {
	headers := make([]kafka.Header, 0, len(msg.Headers))
	for k, v := range msg.Headers {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Topic:   msg.Topic,
		Key:     []byte(msg.Key),
		Value:   msg.Value,
		Headers: headers,
		Time:    time.Now().UTC(),
	})
}

func (p *KafkaPublisher) Close() error {
	return p.writer.Close()
}

// KafkaConsumer guarantees strictly contiguous partition offset progression:
// when a message handler fails, it retries THE SAME message in-place before ever fetching the next offset,
// and only commits if processing succeeds or the message is durably saved to the dead-letter sink.
type KafkaConsumer struct {
	reader     *kafka.Reader
	log        *slog.Logger
	maxRetries int
	retryBase  time.Duration
	dlqFn      DeadLetterFunc
}

func NewKafkaConsumer(brokers []string, topic, groupID string, log *slog.Logger, dlqFn DeadLetterFunc) *KafkaConsumer {
	return &KafkaConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: 0, // explicit manual commit only
		}),
		log:        log,
		maxRetries: 5,
		retryBase:  150 * time.Millisecond,
		dlqFn:      dlqFn,
	}
}

func (c *KafkaConsumer) Run(ctx context.Context, handler HandlerFunc) error {
	for {
		km, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			c.log.Error("kafka fetch message failed", "err", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		headers := make(map[string]string, len(km.Headers))
		for _, h := range km.Headers {
			headers[h.Key] = string(h.Value)
		}
		m := Message{
			Topic:   km.Topic,
			Key:     string(km.Key),
			Value:   km.Value,
			Headers: headers,
		}

		// Retry the SAME message in-place so the partition offset NEVER skips a failed message.
		if !processWithInPlaceRetry(ctx, m, handler, c.dlqFn, c.maxRetries, c.retryBase, c.log) {
			// Context canceled or DLQ persistence itself failed: do NOT commit offset!
			return ctx.Err()
		}

		if err := c.reader.CommitMessages(ctx, km); err != nil {
			c.log.Error("kafka commit failed", "topic", km.Topic, "offset", km.Offset, "err", err)
		}
	}
}

func (c *KafkaConsumer) Close() error {
	return c.reader.Close()
}

// processWithInPlaceRetry returns true iff it is safe to advance the partition offset.
func processWithInPlaceRetry(
	ctx context.Context,
	msg Message,
	handler HandlerFunc,
	dlqFn DeadLetterFunc,
	maxRetries int,
	retryBase time.Duration,
	log *slog.Logger,
) bool {
	if maxRetries <= 0 {
		maxRetries = 3
	}
	if retryBase <= 0 {
		retryBase = 20 * time.Millisecond
	}

	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		if err := handler(ctx, msg); err == nil {
			return true
		} else {
			lastErr = err
			if log != nil {
				log.Warn("consumer handler failed, retrying same partition message in-place",
					"topic", msg.Topic, "key", msg.Key, "attempt", attempt, "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(time.Duration(attempt) * retryBase):
		}
	}

	if dlqFn != nil {
		if err := dlqFn(ctx, msg, lastErr); err == nil {
			return true
		} else if log != nil {
			log.Error("durable DLQ write failed, withholding offset commit", "key", msg.Key, "err", err)
		}
	}
	return false
}

// InMemoryBus emulates a single ordered partition with the exact same in-place retry semantics.
type InMemoryBus struct {
	mu         sync.RWMutex
	ch         chan Message
	closed     bool
	maxRetries int
	retryBase  time.Duration
	dlqFn      DeadLetterFunc
}

func NewInMemoryBus(buffer int, dlqFn DeadLetterFunc) *InMemoryBus {
	if buffer <= 0 {
		buffer = 256
	}
	return &InMemoryBus{
		ch:         make(chan Message, buffer),
		maxRetries: 5,
		retryBase:  15 * time.Millisecond,
		dlqFn:      dlqFn,
	}
}

func (b *InMemoryBus) Publish(ctx context.Context, msg Message) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return errors.New("in-memory bus closed")
	}
	select {
	case b.ch <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *InMemoryBus) Run(ctx context.Context, handler HandlerFunc) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-b.ch:
			if !ok {
				return nil
			}
			if !processWithInPlaceRetry(ctx, msg, handler, b.dlqFn, b.maxRetries, b.retryBase, nil) {
				return ctx.Err()
			}
		}
	}
}

func (b *InMemoryBus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.ch)
	}
	return nil
}
