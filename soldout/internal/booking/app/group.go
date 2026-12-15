package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"
	queueapi "github.com/nikolaysavelev/soldout/internal/queue/api"
)

// CreateGroup удерживает непрерывный отрезок одной транзакцией.
func (s *Service) CreateGroup(ctx context.Context, in api.CreateGroupInput) (api.Group, bool, error) {
	if in.EventID == uuid.Nil || in.UserID == uuid.Nil || in.SectorID == uuid.Nil || in.Count < 1 || in.Count > api.MaxTicketsPerUser || len(in.IdempotencyKey) == 0 || len(in.IdempotencyKey) > 128 {
		return api.Group{}, false, fmt.Errorf("%w: нужны event_id, user_id, sector_id, count 1..4 и ключ до 128 байт", api.ErrValidation)
	}
	ev, err := s.catalog.GetEvent(ctx, in.EventID)
	if err != nil {
		return api.Group{}, false, err
	}
	if ev.SalesState != catalogapi.SalesOpen {
		return api.Group{}, false, api.ErrSalesClosed
	}
	if err := s.queue.Validate(ctx, in.AdmissionToken, in.EventID, in.UserID); err != nil {
		if errors.Is(err, queueapi.ErrAdmissionInvalid) {
			return api.Group{}, false, api.ErrAdmissionRequired
		}
		return api.Group{}, false, err
	}
	geo, err := s.catalog.GetSectorGeometry(ctx, in.SectorID)
	if err != nil {
		return api.Group{}, false, err
	}
	if geo.VenueID != ev.VenueID || geo.Kind != catalogapi.SectorSeated {
		return api.Group{}, false, api.ErrInvalidSector
	}
	positions := make([]domain.Position, 0, len(geo.Seats))
	ids := make([]int64, 0, len(geo.Seats))
	for _, seat := range geo.Seats {
		positions = append(positions, domain.Position{ID: seat.ID, Row: seat.RowNo, Number: seat.SeatNo})
		ids = append(ids, seat.ID)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for attempt := 0; attempt < 3; attempt++ {
		var result api.Group
		var created bool
		err = s.store.InTx(ctx, func(tx Tx) error {
			if err := tx.LockUser(ctx, in.EventID, in.UserID); err != nil {
				return err
			}
			g, holds, err := tx.FindGroup(ctx, in.EventID, in.UserID, in.IdempotencyKey)
			if err == nil {
				if g.SectorID != in.SectorID || g.Count != in.Count {
					return api.ErrIdempotencyConflict
				}
				result = api.Group{ID: g.ID, Holds: make([]api.Hold, 0, len(holds))}
				for _, h := range holds {
					result.Holds = append(result.Holds, h.ToAPI())
				}
				return nil
			}
			if !errors.Is(err, api.ErrGroupNotFound) {
				return err
			}
			current, err := tx.CountUserHolds(ctx, in.EventID, in.UserID)
			if err != nil {
				return err
			}
			if !domain.CanHoldGroup(current, in.Count) {
				return api.ErrHoldLimit
			}
			taken, err := tx.TakenSeats(ctx, in.EventID, ids)
			if err != nil {
				return err
			}
			segment, exists := domain.FindSegment(positions, taken, in.Count)
			if !exists {
				return api.ErrNoSegment
			}
			if len(segment) == 0 {
				return api.ErrSeatsUnavailable
			}
			lockIDs := make([]int64, 0, len(segment))
			for _, p := range segment {
				lockIDs = append(lockIDs, p.ID)
			}
			sort.Slice(lockIDs, func(i, j int) bool { return lockIDs[i] < lockIDs[j] })
			if err := tx.LockSeats(ctx, in.EventID, lockIDs); err != nil {
				return err
			}
			g = domain.Group{ID: uuid.New(), EventID: in.EventID, UserID: in.UserID, SectorID: in.SectorID, Key: in.IdempotencyKey, Count: in.Count, Row: segment[0].Row, First: segment[0].Number}
			if err := tx.InsertGroup(ctx, g); err != nil {
				return err
			}
			now := s.now()
			result = api.Group{ID: g.ID, Holds: make([]api.Hold, 0, len(segment))}
			newHolds := make([]domain.Hold, 0, len(segment))
			for _, p := range segment {
				h := domain.NewHold(in.EventID, p.ID, in.UserID, now, s.opts.HoldTTL)
				newHolds = append(newHolds, h)
				result.Holds = append(result.Holds, h.ToAPI())
			}
			if err := tx.InsertGroupHolds(ctx, newHolds, g.ID); err != nil {
				return err
			}
			created = true
			return nil
		})
		if errors.Is(err, api.ErrSeatHeld) {
			continue
		}
		if err != nil {
			return api.Group{}, false, err
		}
		if created {
			for _, h := range result.Holds {
				s.publishSeat(ctx, h.EventID, h.SeatID, api.SeatStateHeld, h.ID)
			}
		}
		return result, created, nil
	}
	return api.Group{}, false, api.ErrSeatsUnavailable
}
