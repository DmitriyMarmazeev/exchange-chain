CREATE TABLE IF NOT EXISTS accounts(name text PRIMARY KEY, salt text NOT NULL, hash text NOT NULL);
