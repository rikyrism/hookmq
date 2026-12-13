package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/oklog/ulid/v2"
	"github.com/pressly/goose/v3"

	"github.com/rikyrism/hookmq/migrations"
)

const (
	StatusPending   = "pending"
	StatusDelivered = "delivered"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"

	EndpointEnabled  = "enabled"
	EndpointDisabled = "disabled"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrNotReplayable = errors.New("delivery is not replayable")
)

type Endpoint struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	Secret     string    `json:"-"`
	EventTypes []string  `json:"event_types"`
	Status     string    `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
}

type Message struct {
	ID             string    `json:"id"`
	EventType      string    `json:"event_type"`
	Payload        []byte    `json:"-"`
	IdempotencyKey string    `json:"-"`
	CreatedAt      time.Time `json:"created_at"`
}

type Delivery struct {
	ID             string    `json:"id"`
	MessageID      string    `json:"message_id"`
	EndpointID     string    `json:"endpoint_id"`
	Status         string    `json:"status"`
	Attempts       int       `json:"attempts"`
	LastStatusCode *int      `json:"last_status_code,omitempty"`
	LastError      *string   `json:"last_error,omitempty"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type Attempt struct {
	DeliveryID string    `json:"-"`
	Attempt    int       `json:"attempt"`
	StatusCode *int      `json:"status_code,omitempty"`
	Error      *string   `json:"error,omitempty"`
	DurationMS int       `json:"duration_ms"`
	CreatedAt  time.Time `json:"created_at"`
}

type OutboxRow struct {
	ID         int64
	DeliveryID string
	Attempt    int
}

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func Migrate(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	goose.SetBaseFS(migrations.FS)
	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.Up(db, ".")
}

func NewID(prefix string) string {
	return prefix + "_" + ulid.MustNew(ulid.Now(), rand.Reader).String()
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) CreateEndpoint(ctx context.Context, url string, eventTypes []string, secret string) (Endpoint, error) {
	e := Endpoint{ID: NewID("ep"), URL: url, Secret: secret, EventTypes: eventTypes, Status: EndpointEnabled}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO endpoints (id, url, secret, event_types) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		e.ID, e.URL, e.Secret, e.EventTypes).Scan(&e.CreatedAt)
	return e, err
}

func (s *Store) GetEndpoint(ctx context.Context, id string) (Endpoint, error) {
	var e Endpoint
	err := s.pool.QueryRow(ctx,
		`SELECT id, url, secret, event_types, status, created_at FROM endpoints WHERE id = $1`, id).
		Scan(&e.ID, &e.URL, &e.Secret, &e.EventTypes, &e.Status, &e.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

func (s *Store) SetEndpointStatus(ctx context.Context, id, status string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE endpoints SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) CreateEvent(ctx context.Context, eventType string, payload []byte, idemKey string) (Message, []Delivery, bool, error) {
	for {
		msg, dels, created, err := s.createEvent(ctx, eventType, payload, idemKey)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			continue
		}
		return msg, dels, created, err
	}
}

func (s *Store) createEvent(ctx context.Context, eventType string, payload []byte, idemKey string) (Message, []Delivery, bool, error) {
	if m, err := s.messageByKey(ctx, idemKey); err == nil {
		dels, err := s.deliveriesByMessage(ctx, m.ID)
		return m, dels, false, err
	} else if !errors.Is(err, ErrNotFound) {
		return Message{}, nil, false, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Message{}, nil, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	m := Message{ID: NewID("msg"), EventType: eventType, Payload: payload, IdempotencyKey: idemKey}
	if err := tx.QueryRow(ctx,
		`INSERT INTO messages (id, event_type, payload, idempotency_key) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		m.ID, m.EventType, m.Payload, m.IdempotencyKey).Scan(&m.CreatedAt); err != nil {
		return Message{}, nil, false, err
	}

	rows, err := tx.Query(ctx,
		`SELECT id FROM endpoints WHERE status = 'enabled' AND $1 = ANY(event_types) ORDER BY id`, eventType)
	if err != nil {
		return Message{}, nil, false, err
	}
	endpointIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return Message{}, nil, false, err
	}

	dels := make([]Delivery, 0, len(endpointIDs))
	for _, epID := range endpointIDs {
		d := Delivery{ID: NewID("dlv"), MessageID: m.ID, EndpointID: epID, Status: StatusPending}
		if err := tx.QueryRow(ctx,
			`INSERT INTO deliveries (id, message_id, endpoint_id) VALUES ($1, $2, $3) RETURNING updated_at`,
			d.ID, d.MessageID, d.EndpointID).Scan(&d.UpdatedAt); err != nil {
			return Message{}, nil, false, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO outbox (delivery_id, attempt) VALUES ($1, 1)`, d.ID); err != nil {
			return Message{}, nil, false, err
		}
		dels = append(dels, d)
	}
	if err := tx.Commit(ctx); err != nil {
		return Message{}, nil, false, err
	}
	return m, dels, true, nil
}

func (s *Store) messageByKey(ctx context.Context, key string) (Message, error) {
	var m Message
	err := s.pool.QueryRow(ctx,
		`SELECT id, event_type, payload, idempotency_key, created_at FROM messages WHERE idempotency_key = $1`, key).
		Scan(&m.ID, &m.EventType, &m.Payload, &m.IdempotencyKey, &m.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

const deliveryCols = `id, message_id, endpoint_id, status, attempts, last_status_code, last_error, updated_at`

func scanDelivery(row pgx.CollectableRow) (Delivery, error) {
	var d Delivery
	err := row.Scan(&d.ID, &d.MessageID, &d.EndpointID, &d.Status, &d.Attempts, &d.LastStatusCode, &d.LastError, &d.UpdatedAt)
	return d, err
}

func (s *Store) deliveriesByMessage(ctx context.Context, messageID string) ([]Delivery, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+deliveryCols+` FROM deliveries WHERE message_id = $1 ORDER BY id`, messageID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanDelivery)
}

func (s *Store) GetDelivery(ctx context.Context, id string) (Delivery, []Attempt, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+deliveryCols+` FROM deliveries WHERE id = $1`, id)
	if err != nil {
		return Delivery{}, nil, err
	}
	d, err := pgx.CollectExactlyOneRow(rows, scanDelivery)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, nil, ErrNotFound
	}
	if err != nil {
		return d, nil, err
	}
	rows, err = s.pool.Query(ctx,
		`SELECT delivery_id, attempt, status_code, error, duration_ms, created_at FROM delivery_attempts WHERE delivery_id = $1 ORDER BY id`, id)
	if err != nil {
		return d, nil, err
	}
	attempts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Attempt, error) {
		var a Attempt
		err := r.Scan(&a.DeliveryID, &a.Attempt, &a.StatusCode, &a.Error, &a.DurationMS, &a.CreatedAt)
		return a, err
	})
	return d, attempts, err
}

func (s *Store) LoadDelivery(ctx context.Context, id string) (Delivery, Endpoint, Message, error) {
	var d Delivery
	var e Endpoint
	var m Message
	err := s.pool.QueryRow(ctx, `
		SELECT d.id, d.message_id, d.endpoint_id, d.status, d.attempts, d.last_status_code, d.last_error, d.updated_at,
		       e.id, e.url, e.secret, e.event_types, e.status, e.created_at,
		       m.id, m.event_type, m.payload, m.idempotency_key, m.created_at
		FROM deliveries d
		JOIN endpoints e ON e.id = d.endpoint_id
		JOIN messages m ON m.id = d.message_id
		WHERE d.id = $1`, id).Scan(
		&d.ID, &d.MessageID, &d.EndpointID, &d.Status, &d.Attempts, &d.LastStatusCode, &d.LastError, &d.UpdatedAt,
		&e.ID, &e.URL, &e.Secret, &e.EventTypes, &e.Status, &e.CreatedAt,
		&m.ID, &m.EventType, &m.Payload, &m.IdempotencyKey, &m.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, e, m, ErrNotFound
	}
	return d, e, m, err
}

func (s *Store) RecordAttempt(ctx context.Context, a Attempt) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms) VALUES ($1, $2, $3, $4, $5)`,
		a.DeliveryID, a.Attempt, a.StatusCode, a.Error, a.DurationMS)
	return err
}

func (s *Store) MarkDelivery(ctx context.Context, id, status string, attempts int, code *int, errMsg *string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status = $2, attempts = $3, last_status_code = $4, last_error = $5, updated_at = now() WHERE id = $1`,
		id, status, attempts, code, errMsg)
	return err
}

func (s *Store) ReplayDelivery(ctx context.Context, id string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var status string
	err = tx.QueryRow(ctx, `SELECT status FROM deliveries WHERE id = $1 FOR UPDATE`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if status != StatusFailed && status != StatusCancelled {
		return ErrNotReplayable
	}
	if _, err := tx.Exec(ctx, `UPDATE deliveries SET status = 'pending', attempts = 0, updated_at = now() WHERE id = $1`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (delivery_id, attempt) VALUES ($1, 1)`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) ClaimOutbox(ctx context.Context, limit int, fn func([]OutboxRow) ([]int64, error)) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx,
		`SELECT id, delivery_id, attempt FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	batch, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (OutboxRow, error) {
		var o OutboxRow
		err := r.Scan(&o.ID, &o.DeliveryID, &o.Attempt)
		return o, err
	})
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	done, fnErr := fn(batch)
	if len(done) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, done); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	if fnErr != nil {
		return len(batch), fmt.Errorf("publish batch: %w", fnErr)
	}
	return len(batch), nil
}

func (s *Store) OutboxStats(ctx context.Context) (int, time.Duration, error) {
	var n int
	var oldest *time.Time
	err := s.pool.QueryRow(ctx, `SELECT count(*), min(created_at) FROM outbox WHERE published_at IS NULL`).Scan(&n, &oldest)
	if err != nil || oldest == nil {
		return n, 0, err
	}
	return n, time.Since(*oldest), nil
}
