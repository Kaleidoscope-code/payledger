package mq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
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

// EnsureTopic explicitly creates the Kafka topic (if absent) and waits until every partition has an elected leader.
// Calling this before kafka.NewReader prevents segmentio/kafka-go from joining a consumer group with 0 partitions
// during cold-start auto-topic-creation races on Kafka 3.x/4.0 KRaft brokers.
func EnsureTopic(ctx context.Context, brokers []string, topic string, numPartitions, replicationFactor int) error {
	if len(brokers) == 0 || topic == "" {
		return nil
	}
	if numPartitions <= 0 {
		numPartitions = 3
	}
	if replicationFactor <= 0 {
		replicationFactor = 1
	}

	client := &kafka.Client{
		Addr:    kafka.TCP(brokers...),
		Timeout: 5 * time.Second,
	}

	createReq := &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{{
			Topic:             topic,
			NumPartitions:     numPartitions,
			ReplicationFactor: replicationFactor,
		}},
	}
	resp, err := client.CreateTopics(ctx, createReq)
	if err == nil && resp != nil {
		if topicErr := resp.Errors[topic]; topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
			if errors.Is(topicErr, kafka.NotController) {
				if meta, mErr := client.Metadata(ctx, &kafka.MetadataRequest{}); mErr == nil && meta.Controller.Host != "" {
					createReq.Addr = kafka.TCP(net.JoinHostPort(meta.Controller.Host, strconv.Itoa(meta.Controller.Port)))
					resp, err = client.CreateTopics(ctx, createReq)
					if err == nil && resp != nil {
						topicErr = resp.Errors[topic]
					}
				}
			}
			if topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
				err = topicErr
			}
		}
	}
	if err != nil {
		return fmt.Errorf("ensure kafka topic %s: %w", topic, err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		meta, mErr := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
		if mErr == nil && meta != nil {
			for _, t := range meta.Topics {
				if t.Name == topic && t.Error == nil && len(t.Partitions) > 0 {
					ready := true
					for _, p := range t.Partitions {
						if p.Error != nil || p.Leader.ID < 0 {
							ready = false
							break
						}
					}
					if ready {
						return nil
					}
				}
			}
		}
		if time.Now().After(deadline) {
			if mErr != nil {
				return fmt.Errorf("wait kafka topic %s metadata: %w", topic, mErr)
			}
			return fmt.Errorf("wait kafka topic %s partitions ready: timed out", topic)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func NewKafkaConsumer(brokers []string, topic, groupID string, log *slog.Logger, dlqFn DeadLetterFunc) *KafkaConsumer {
	initCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	if err := EnsureTopic(initCtx, brokers, topic, 3, 1); err != nil && log != nil {
		log.Warn("kafka topic bootstrap warning (reader will keep watching partition changes)", "topic", topic, "err", err)
	}
	cancel()

	return &KafkaConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:                brokers,
			Topic:                  topic,
			GroupID:                groupID,
			MinBytes:               1,
			MaxBytes:               10e6,
			MaxWait:                250 * time.Millisecond,
			StartOffset:            kafka.FirstOffset,
			CommitInterval:         0, // explicit manual commit only
			WatchPartitionChanges:  true,
			PartitionWatchInterval: 2 * time.Second,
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
