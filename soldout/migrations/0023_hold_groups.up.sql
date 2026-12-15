-- booking: исходный состав группы и ключ повтора сохраняются после освобождения hold.
CREATE TABLE hold_groups (
 id uuid PRIMARY KEY,
 event_id uuid NOT NULL,
 user_id uuid NOT NULL,
 sector_id uuid NOT NULL,
 idempotency_key text NOT NULL,
 expected_count integer NOT NULL CHECK (expected_count BETWEEN 1 AND 4),
 row_no integer NOT NULL,
 first_seat_no integer NOT NULL,
 UNIQUE (event_id, user_id, idempotency_key)
);
COMMENT ON TABLE hold_groups IS 'booking: исходный состав группы удержаний';
ALTER TABLE holds ADD COLUMN group_id uuid REFERENCES hold_groups(id),
 ADD COLUMN group_position integer,
 ADD CONSTRAINT holds_group_position_check CHECK (
  (group_id IS NULL AND group_position IS NULL) OR
  (group_id IS NOT NULL AND group_position IS NOT NULL AND group_position BETWEEN 1 AND 4)
 ),
 ADD CONSTRAINT holds_group_position_unique UNIQUE (group_id, group_position);
