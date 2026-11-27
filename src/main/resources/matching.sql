CREATE TABLE IF NOT EXISTS projection(id uuid PRIMARY KEY, version bigint NOT NULL, data text NOT NULL);
CREATE TABLE IF NOT EXISTS proposed(signature text PRIMARY KEY);
CREATE TABLE IF NOT EXISTS offered(lot uuid PRIMARY KEY,signature text NOT NULL);
