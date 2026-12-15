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
	geo, err := s.validateGroup(ctx, in)
	if err != nil {
		return api.Group{}, false, err
	}
	positions, ids := groupPositions(geo.Seats)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for attempt := 0; attempt < 3; attempt++ {
		result, created, err := s.tryGroup(ctx, in, positions, ids)
		if errors.Is(err, api.ErrSeatHeld) {
			continue
		}
		if err != nil {
			return api.Group{}, false, err
		}
		if created {
			s.publishGroup(ctx, result)
		}
		return result, created, nil
	}
	return api.Group{}, false, api.ErrSeatsUnavailable
}

func (s *Service) validateGroup(ctx context.Context, in api.CreateGroupInput) (catalogapi.SectorGeometry, error) {
	if in.EventID == uuid.Nil || in.UserID == uuid.Nil || in.SectorID == uuid.Nil || in.Count < 1 || in.Count > api.MaxTicketsPerUser || len(in.IdempotencyKey) == 0 || len(in.IdempotencyKey) > 128 {
		return catalogapi.SectorGeometry{}, fmt.Errorf("%w: нужны event_id, user_id, sector_id, count 1..4 и ключ до 128 байт", api.ErrValidation)
	}
	ev, err := s.catalog.GetEvent(ctx, in.EventID)
	if err != nil {
		return catalogapi.SectorGeometry{}, err
	}
	if ev.SalesState != catalogapi.SalesOpen {
		return catalogapi.SectorGeometry{}, api.ErrSalesClosed
	}
	if err := s.queue.Validate(ctx, in.AdmissionToken, in.EventID, in.UserID); err != nil {
		if errors.Is(err, queueapi.ErrAdmissionInvalid) {
			return catalogapi.SectorGeometry{}, api.ErrAdmissionRequired
		}
		return catalogapi.SectorGeometry{}, err
	}
	geo, err := s.catalog.GetSectorGeometry(ctx, in.SectorID)
	if err != nil {
		return catalogapi.SectorGeometry{}, err
	}
	if geo.VenueID != ev.VenueID || geo.Kind != catalogapi.SectorSeated {
		return catalogapi.SectorGeometry{}, api.ErrInvalidSector
	}
	return geo, nil
}

func groupPositions(seats []catalogapi.Seat) ([]domain.Position, []int64) {
	positions := make([]domain.Position, 0, len(seats))
	ids := make([]int64, 0, len(seats))
	for _, seat := range seats {
		positions = append(positions, domain.Position{ID: seat.ID, Row: seat.RowNo, Number: seat.SeatNo})
		ids = append(ids, seat.ID)
	}
	return positions, ids
}

func (s *Service) tryGroup(ctx context.Context, in api.CreateGroupInput, positions []domain.Position, ids []int64) (api.Group, bool, error) {
	var result api.Group
	var created bool
	err := s.store.InTx(ctx, func(tx Tx) error {
		var err error
		result, created, err = s.groupInTx(ctx, tx, in, positions, ids)
		return err
	})
	return result, created, err
}

func (s *Service) groupInTx(ctx context.Context, tx Tx, in api.CreateGroupInput, positions []domain.Position, ids []int64) (api.Group, bool, error) {
	if err := tx.LockUser(ctx, in.EventID, in.UserID); err != nil {
		return api.Group{}, false, err
	}
	if result, found, err := replayGroup(ctx, tx, in); found || err != nil {
		return result, false, err
	}
	segment, err := selectGroupSegment(ctx, tx, in, positions, ids)
	if err != nil {
		return api.Group{}, false, err
	}
	result, err := s.persistGroup(ctx, tx, in, segment)
	return result, err == nil, err
}

func replayGroup(ctx context.Context, tx Tx, in api.CreateGroupInput) (api.Group, bool, error) {
	g, holds, err := tx.FindGroup(ctx, in.EventID, in.UserID, in.IdempotencyKey)
	if errors.Is(err, api.ErrGroupNotFound) {
		return api.Group{}, false, nil
	}
	if err != nil {
		return api.Group{}, false, err
	}
	if g.SectorID != in.SectorID || g.Count != in.Count {
		return api.Group{}, true, api.ErrIdempotencyConflict
	}
	result := api.Group{ID: g.ID, Holds: make([]api.Hold, 0, len(holds))}
	for _, h := range holds {
		result.Holds = append(result.Holds, h.ToAPI())
	}
	return result, true, nil
}

func selectGroupSegment(ctx context.Context, tx Tx, in api.CreateGroupInput, positions []domain.Position, ids []int64) ([]domain.Position, error) {
	current, err := tx.CountUserHolds(ctx, in.EventID, in.UserID)
	if err != nil {
		return nil, err
	}
	if !domain.CanHoldGroup(current, in.Count) {
		return nil, api.ErrHoldLimit
	}
	taken, err := tx.TakenSeats(ctx, in.EventID, ids)
	if err != nil {
		return nil, err
	}
	segment, exists := domain.FindSegment(positions, taken, in.Count)
	if !exists {
		return nil, api.ErrNoSegment
	}
	if len(segment) == 0 {
		return nil, api.ErrSeatsUnavailable
	}
	return segment, nil
}

func (s *Service) persistGroup(ctx context.Context, tx Tx, in api.CreateGroupInput, segment []domain.Position) (api.Group, error) {
	lockIDs := make([]int64, 0, len(segment))
	for _, p := range segment {
		lockIDs = append(lockIDs, p.ID)
	}
	sort.Slice(lockIDs, func(i, j int) bool { return lockIDs[i] < lockIDs[j] })
	if err := tx.LockSeats(ctx, in.EventID, lockIDs); err != nil {
		return api.Group{}, err
	}
	g := domain.Group{ID: uuid.New(), EventID: in.EventID, UserID: in.UserID, SectorID: in.SectorID, Key: in.IdempotencyKey, Count: in.Count, Row: segment[0].Row, First: segment[0].Number}
	if err := tx.InsertGroup(ctx, g); err != nil {
		return api.Group{}, err
	}
	now := s.now()
	holds := make([]domain.Hold, 0, len(segment))
	result := api.Group{ID: g.ID, Holds: make([]api.Hold, 0, len(segment))}
	for _, p := range segment {
		h := domain.NewHold(in.EventID, p.ID, in.UserID, now, s.opts.HoldTTL)
		holds = append(holds, h)
		result.Holds = append(result.Holds, h.ToAPI())
	}
	if err := tx.InsertGroupHolds(ctx, holds, g.ID); err != nil {
		return api.Group{}, err
	}
	return result, nil
}

func (s *Service) publishGroup(ctx context.Context, g api.Group) {
	for _, h := range g.Holds {
		s.publishSeat(ctx, h.EventID, h.SeatID, api.SeatStateHeld, h.ID)
	}
}
