package testenv

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
)

const RabbitImage = "rabbitmq:4.4-management"

type Rabbit struct {
	Container *rabbitmq.RabbitMQContainer
	AMQPURL   string
	MgmtURL   string
}

func StartRabbit(t *testing.T) *Rabbit {
	t.Helper()
	ctx := context.Background()
	c, err := rabbitmq.Run(ctx, RabbitImage,
		rabbitmq.WithAdminUsername("admin"),
		rabbitmq.WithAdminPassword("admin"),
	)
	if err != nil {
		t.Fatalf("start rabbitmq: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(c) })
	amqpURL, err := c.AmqpURL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgmt, err := c.HttpURL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return &Rabbit{Container: c, AMQPURL: amqpURL, MgmtURL: mgmt}
}

func (r *Rabbit) Mgmt(t *testing.T, method, path string, body string) []byte {
	t.Helper()
	req, err := http.NewRequest(method, r.MgmtURL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("admin", "admin")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, b)
	}
	return b
}

func (r *Rabbit) ApplyPolicies(t *testing.T) {
	r.Mgmt(t, "PUT", "/api/policies/%2F/webhooks-deliveries", `{"pattern":"^webhooks\\.deliveries$","apply-to":"quorum_queues","priority":10,
		"definition":{"dead-letter-exchange":"webhooks.dlx","dead-letter-strategy":"at-least-once","overflow":"reject-publish","max-length":1000000,"delivery-limit":20}}`)
	r.Mgmt(t, "PUT", "/api/policies/%2F/webhooks-dead", `{"pattern":"^webhooks\\.dead$","apply-to":"quorum_queues","priority":10,
		"definition":{"overflow":"reject-publish","max-length":1000000}}`)
}

func (r *Rabbit) QueueCount(t *testing.T, ch *amqp.Channel, q string) int {
	t.Helper()
	n, err := ch.QueuePurge(q, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func (r *Rabbit) CloseConnections(t *testing.T) {
	t.Helper()
	type conn struct {
		Name             string
		ClientProperties struct {
			ConnectionName string `json:"connection_name"`
		} `json:"client_properties"`
	}
	var conns []conn
	WaitFor(t, 15*time.Second, func() bool {
		conns = nil
		_ = json.Unmarshal(r.Mgmt(t, "GET", "/api/connections", ""), &conns)
		for _, c := range conns {
			if c.ClientProperties.ConnectionName == "hookmq-consumer" {
				return true
			}
		}
		return false
	})
	for _, c := range conns {
		if strings.HasPrefix(c.ClientProperties.ConnectionName, "hookmq-") {
			r.Mgmt(t, "DELETE", "/api/connections/"+url.PathEscape(c.Name), "")
		}
	}
}

func WaitFor(t *testing.T, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", within)
}
