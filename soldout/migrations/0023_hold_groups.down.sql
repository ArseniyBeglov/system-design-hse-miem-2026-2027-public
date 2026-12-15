-- booking: откат удаляет только связь с группой, обычные hold сохраняются.
ALTER TABLE holds DROP CONSTRAINT holds_group_position_unique,
 DROP CONSTRAINT holds_group_position_check, DROP COLUMN group_position, DROP COLUMN group_id;
DROP TABLE hold_groups;
