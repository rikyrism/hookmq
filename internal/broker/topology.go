package broker

import amqp "github.com/rabbitmq/amqp091-go"

const (
	Exchange   = "webhooks"
	Queue      = "webhooks.deliveries"
	DLX        = "webhooks.dlx"
	DeadQueue  = "webhooks.dead"
	RoutingKey = "delivery"

	HeaderDeliveryTime = "x-opt-delivery-time"
)

var quorum = amqp.Table{"x-queue-type": "quorum"}

func DeclareTopology(ch *amqp.Channel) error {
	for _, ex := range []string{Exchange, DLX} {
		if err := ch.ExchangeDeclare(ex, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
			return err
		}
	}
	for q, ex := range map[string]string{Queue: Exchange, DeadQueue: DLX} {
		if _, err := ch.QueueDeclare(q, true, false, false, false, quorum); err != nil {
			return err
		}
		if err := ch.QueueBind(q, RoutingKey, ex, false, nil); err != nil {
			return err
		}
	}
	return nil
}
