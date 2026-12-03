// Package mq wraps RabbitMQ behind a small interface so the orchestrator does
// not depend on a specific broker.
package mq

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeName  = "payments"
	DLXName       = "payments.dlx"
	QueueName     = "notification.transfer"
	DLQName       = "notification.transfer.dlq"
	MaxDeliveries = 5
)

// Publisher publishes an already-serialised event and returns only after the
// broker has confirmed it.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, body []byte) error
}

// DeclareTopology is idempotent and is called by BOTH publisher and consumer,
// so start-up order of the services does not matter.
//
// The main queue is a QUORUM queue: only quorum queues support a delivery
// limit (x-delivery-limit). A message that is nacked with requeue=true more
// than MaxDeliveries times is dead-lettered to the DLQ. (The original
// "x-max-delivery-count" argument is not a RabbitMQ argument and was ignored.)
func DeclareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(DLXName, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(DLQName, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(DLQName, "", DLXName, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(ExchangeName, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	args := amqp.Table{
		"x-queue-type":           "quorum",
		"x-dead-letter-exchange": DLXName,
		"x-delivery-limit":       int32(MaxDeliveries),
	}
	if _, err := ch.QueueDeclare(QueueName, true, false, false, false, args); err != nil {
		return err
	}
	return ch.QueueBind(QueueName, "transfer.*", ExchangeName, false, nil)
}

// RabbitMQ is a Publisher that (re)connects lazily and uses publisher confirms.
type RabbitMQ struct {
	url  string
	mu   sync.Mutex
	conn *amqp.Connection
	ch   *amqp.Channel
}

// NewRabbitMQ does not dial. The orchestrator can start (and keep accepting
// transfers) while the broker is down; the outbox relay simply retries.
func NewRabbitMQ(url string) *RabbitMQ { return &RabbitMQ{url: url} }

func (r *RabbitMQ) channel() (*amqp.Channel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ch != nil && !r.ch.IsClosed() {
		return r.ch, nil
	}
	if r.conn != nil {
		_ = r.conn.Close()
	}
	conn, err := amqp.Dial(r.url)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}
	if err := DeclareTopology(ch); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq topology: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq confirm mode: %w", err)
	}
	r.conn, r.ch = conn, ch
	return ch, nil
}

func (r *RabbitMQ) Publish(ctx context.Context, routingKey string, body []byte) error {
	ch, err := r.channel()
	if err != nil {
		return err
	}
	dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, ExchangeName, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		return err
	}
	acked, err := dc.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return errors.New("broker nacked the publish")
	}
	return nil
}

// RunConsumer consumes until ctx is cancelled, reconnecting on failure.
// handler returning an error => Nack(requeue=true). RabbitMQ counts the
// redeliveries and dead-letters the message after MaxDeliveries.
func RunConsumer(ctx context.Context, url string, handler func(routingKey string, body []byte) error) {
	for ctx.Err() == nil {
		if err := consumeOnce(ctx, url, handler); err != nil {
			log.Printf("consumer: %v (reconnecting in 3s)", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func consumeOnce(ctx context.Context, url string, handler func(string, []byte) error) error {
	conn, err := amqp.Dial(url)
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := DeclareTopology(ch); err != nil {
		return err
	}
	if err := ch.Qos(10, 0, false); err != nil {
		return err
	}
	msgs, err := ch.Consume(QueueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-msgs:
			if !ok {
				return errors.New("delivery channel closed")
			}
			if err := handler(d.RoutingKey, d.Body); err != nil {
				log.Printf("handler error: %v - requeueing", err)
				_ = d.Nack(false, true)
			} else {
				_ = d.Ack(false)
			}
		}
	}
}
