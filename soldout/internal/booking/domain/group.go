package domain

import (
	"sort"

	"github.com/google/uuid"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
)

// Position задаёт геометрию места без зависимости от хранилища каталога.
type Position struct {
	ID          int64
	Row, Number int
}

// Group хранит ожидаемый состав даже после освобождения мест.
type Group struct {
	ID, EventID, UserID, SectorID uuid.UUID
	Key                           string
	Count, Row, First             int
}

// CanHoldGroup учитывает активные и подтверждённые места.
func CanHoldGroup(current, count int) bool {
	return count >= 1 && count <= api.MaxTicketsPerUser && current+count <= api.MaxTicketsPerUser
}

// FindSegment выбирает первый отрезок по ряду и номеру. exists сообщает о наличии
// отрезка в геометрии даже при полной занятости.
func FindSegment(positions []Position, taken map[int64]bool, count int) (segment []Position, exists bool) {
	if count < 1 || count > api.MaxTicketsPerUser {
		return nil, false
	}
	seats := append([]Position(nil), positions...)
	sort.Slice(seats, func(i, j int) bool {
		if seats[i].Row != seats[j].Row {
			return seats[i].Row < seats[j].Row
		}
		return seats[i].Number < seats[j].Number
	})
	for i := 0; i+count <= len(seats); i++ {
		valid, free := segmentAt(seats, i, count, taken)
		if !valid {
			continue
		}
		exists = true
		if free {
			return seats[i : i+count], true
		}
	}
	return nil, exists
}

func segmentAt(seats []Position, start, count int, taken map[int64]bool) (bool, bool) {
	free := true
	for j := 0; j < count; j++ {
		p := seats[start+j]
		if p.Row != seats[start].Row || p.Number != seats[start].Number+j {
			return false, false
		}
		if taken[p.ID] {
			free = false
		}
	}
	return true, free
}
