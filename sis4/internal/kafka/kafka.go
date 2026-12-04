package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
	"github.com/ZSultanbek/highload-back/sis4/internal/resilience"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer struct {
	client  *kgo.Client
	topic   string
	timeout time.Duration
	cb      *resilience.CircuitBreaker
	metrics *metrics.Registry
}

func NewProducer(brokersCSV, topic string, timeout time.Duration, reg *metrics.Registry) (*Producer, error) {
	brokers := splitBrokers(brokersCSV)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no kafka brokers provided")
	}
	if timeout <= 0 {
		timeout = 300 * time.Millisecond
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(1<<20),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer init: %w", err)
	}

	cb := resilience.NewCircuitBreaker(resilience.CBConfig{
		Name:             "kafka",
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      5 * time.Second,
		HalfOpenMax:      2,
		OnStateChange: func(st resilience.CBState) {
			if reg != nil {
				reg.CBKafkaState.Store(int32(st))
			}
		},
	})

	return &Producer{
		client:  cl,
		topic:   topic,
		timeout: timeout,
		cb:      cb,
		metrics: reg,
	}, nil
}

func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

// Publish sends an ImageEvent partitioned by OwnerID so per-owner ordering is preserved.
func (p *Producer) Publish(ctx context.Context, ev model.ImageEvent) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("kafka producer not configured")
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	rec := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(ev.OwnerID),
		Value: payload,
	}

	err = p.cb.Execute(func() error {
		pctx, cancel := context.WithTimeout(ctx, p.timeout)
		defer cancel()
		if perr := p.client.ProduceSync(pctx, rec).FirstErr(); perr != nil {
			if p.metrics != nil {
				p.metrics.KafkaProduceErrors.Add(1)
			}
			return perr
		}
		if p.metrics != nil {
			p.metrics.KafkaProduced.Add(1)
		}
		return nil
	})
	if errors.Is(err, resilience.ErrCircuitOpen) {
		if p.metrics != nil {
			p.metrics.CBKafkaOpenRejects.Add(1)
		}
		return model.ErrCircuitOpen
	}
	return err
}

// PublishDLQ sends a permanently failed message to the dead-letter topic.
func (p *Producer) PublishDLQ(ctx context.Context, dlqTopic string, ev model.DLQEvent) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("kafka producer not configured")
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return p.client.ProduceSync(pctx, &kgo.Record{
		Topic: dlqTopic,
		Key:   []byte(ev.Original.ImageID),
		Value: payload,
	}).FirstErr()
}

func NewConsumer(brokersCSV, group, topic string) (*kgo.Client, error) {
	brokers := splitBrokers(brokersCSV)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no kafka brokers provided")
	}
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
}

func splitBrokers(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}
