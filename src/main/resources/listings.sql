CREATE TABLE IF NOT EXISTS listing(id uuid PRIMARY KEY, owner_name text NOT NULL, item text NOT NULL, wants jsonb NOT NULL, version bigint NOT NULL, reserved uuid);
CREATE TABLE IF NOT EXISTS reservation(deal uuid PRIMARY KEY);
ALTER TABLE listing ADD COLUMN IF NOT EXISTS withdrawn boolean NOT NULL DEFAULT false;
