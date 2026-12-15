package pg

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
)

// LockUser использует отдельное пространство bigint advisory locks.
// Коллизия хеша лишь сериализует лишних пользователей.
func (q *queries) LockUser(ctx context.Context, eventID, userID uuid.UUID) error {
	_, err := q.db.Exec(ctx, "/* booking.lock_user */ SELECT pg_advisory_xact_lock(hashtextextended($1::text || ':' || $2::text, 0))", eventID, userID)
	if err != nil {
		return fmt.Errorf("booking/pg: lock user: %w", err)
	}
	return nil
}

func (q *queries) FindGroup(ctx context.Context, eventID, userID uuid.UUID, key string) (domain.Group, []domain.Hold, error) {
	var g domain.Group
	err := q.db.QueryRow(ctx, "/* booking.find_group */ SELECT id, event_id, user_id, sector_id, idempotency_key, expected_count, row_no, first_seat_no FROM hold_groups WHERE event_id=$1 AND user_id=$2 AND idempotency_key=$3", eventID, userID, key).
		Scan(&g.ID, &g.EventID, &g.UserID, &g.SectorID, &g.Key, &g.Count, &g.Row, &g.First)
	if errors.Is(err, pgx.ErrNoRows) {
		return g, nil, api.ErrGroupNotFound
	}
	if err != nil {
		return g, nil, fmt.Errorf("booking/pg: find group: %w", err)
	}
	rows, err := q.db.Query(ctx, "/* booking.group_holds */ SELECT "+holdCols+" FROM holds WHERE group_id=$1 ORDER BY group_position", g.ID)
	if err != nil {
		return g, nil, fmt.Errorf("booking/pg: group holds: %w", err)
	}
	defer rows.Close()
	var holds []domain.Hold
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			return g, nil, fmt.Errorf("booking/pg: scan group hold: %w", err)
		}
		holds = append(holds, h)
	}
	return g, holds, rows.Err()
}

func (q *queries) TakenSeats(ctx context.Context, eventID uuid.UUID, ids []int64) (map[int64]bool, error) {
	rows, err := q.db.Query(ctx, "/* booking.taken_seats */ SELECT seat_id FROM holds WHERE event_id=$1 AND seat_id=ANY($2) AND status IN ('active','confirmed')", eventID, ids)
	if err != nil {
		return nil, fmt.Errorf("booking/pg: taken seats: %w", err)
	}
	defer rows.Close()
	taken := make(map[int64]bool)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		taken[id] = true
	}
	return taken, rows.Err()
}

func (q *queries) InsertGroup(ctx context.Context, g domain.Group) error {
	_, err := q.db.Exec(ctx, "/* booking.insert_group */ INSERT INTO hold_groups (id,event_id,user_id,sector_id,idempotency_key,expected_count,row_no,first_seat_no) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)", g.ID, g.EventID, g.UserID, g.SectorID, g.Key, g.Count, g.Row, g.First)
	if err != nil {
		return fmt.Errorf("booking/pg: insert group: %w", err)
	}
	return nil
}

// LockSeats берет замки в порядке id, совпадающем с обычным hold.
// OFFSET 0 сохраняет сортировку подзапроса перед вызовом функции замка.
func (q *queries) LockSeats(ctx context.Context, eventID uuid.UUID, ids []int64) error {
	_, err := q.db.Exec(ctx, `/* booking.lock_seats */ SELECT pg_advisory_xact_lock(hashtext($1::text), id::int)
 FROM (SELECT unnest($2::bigint[]) AS id ORDER BY 1 OFFSET 0) ordered`, eventID, ids)
	if err != nil {
		return fmt.Errorf("booking/pg: lock seats: %w", err)
	}
	return nil
}

// InsertGroupHolds записывает весь отрезок одним запросом с порядком мест.
func (q *queries) InsertGroupHolds(ctx context.Context, holds []domain.Hold, groupID uuid.UUID) error {
	if len(holds) == 0 {
		return fmt.Errorf("booking/pg: пустая группа")
	}
	ids := make([]uuid.UUID, len(holds))
	seats := make([]int64, len(holds))
	for i, h := range holds {
		ids[i] = h.ID
		seats[i] = h.SeatID
	}
	h := holds[0]
	_, err := q.db.Exec(ctx, `/* booking.insert_group_holds */ INSERT INTO holds
 (id,event_id,seat_id,user_id,status,expires_at,created_at,group_id,group_position)
 SELECT u.id,$3,u.seat,$4,$5,$6,$7,$8,u.position::int
 FROM unnest($1::uuid[],$2::bigint[]) WITH ORDINALITY AS u(id,seat,position)`,
		ids, seats, h.EventID, h.UserID, h.Status, h.ExpiresAt, h.CreatedAt, groupID)
	if db.IsUniqueViolation(err, "holds_taken_uidx") || db.IsUniqueViolation(err, "uniq_active_hold") {
		return api.ErrSeatHeld
	}
	if err != nil {
		return fmt.Errorf("booking/pg: insert group holds: %w", err)
	}
	return nil
}
