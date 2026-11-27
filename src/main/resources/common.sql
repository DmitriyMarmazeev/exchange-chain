CREATE TABLE IF NOT EXISTS outbox(id uuid PRIMARY KEY, payload text NOT NULL, seq bigserial UNIQUE);
CREATE TABLE IF NOT EXISTS inbox(id uuid PRIMARY KEY);
