-- +goose Up
CREATE TABLE endpoints (
    id          text PRIMARY KEY,
    url         text NOT NULL,
    secret      text NOT NULL,
    event_types text[] NOT NULL,
    status      text NOT NULL DEFAULT 'enabled' CHECK (status IN ('enabled', 'disabled')),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE messages (
    id              text PRIMARY KEY,
    event_type      text NOT NULL,
    payload         json NOT NULL,
    idempotency_key text NOT NULL UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE deliveries (
    id               text PRIMARY KEY,
    message_id       text NOT NULL REFERENCES messages (id),
    endpoint_id      text NOT NULL REFERENCES endpoints (id),
    status           text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'failed', 'cancelled')),
    attempts         int NOT NULL DEFAULT 0,
    last_status_code int,
    last_error       text,
    updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX deliveries_message_id ON deliveries (message_id);

CREATE TABLE delivery_attempts (
    id          bigserial PRIMARY KEY,
    delivery_id text NOT NULL REFERENCES deliveries (id),
    attempt     int NOT NULL,
    status_code int,
    error       text,
    duration_ms int NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX delivery_attempts_delivery_id ON delivery_attempts (delivery_id);

CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    delivery_id  text NOT NULL REFERENCES deliveries (id),
    attempt      int NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox;
DROP TABLE delivery_attempts;
DROP TABLE deliveries;
DROP TABLE messages;
DROP TABLE endpoints;
