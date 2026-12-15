package pg_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	bookingpg "github.com/nikolaysavelev/soldout/internal/booking/adapters/pg"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/app"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
)

// testOriginalLimitRace воспроизводит порядок операций CreateHold из lesson-5.
// Барьер ставится после чтения счётчика в обеих реальных транзакциях.
func testOriginalLimitRace(t *testing.T, ctx context.Context, pool *db.Pool, svc *app.Service, eventID uuid.UUID) {
	t.Helper()
	user := uuid.New()
	for seat := int64(900); seat < 903; seat++ {
		if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, UserID: user, SeatID: seat, AdmissionToken: "ok"}); err != nil {
			t.Fatalf("подготовка лимита: %v", err)
		}
	}
	ready := make(chan legacyRead, 2)
	start := make(chan struct{})
	done := make(chan error, 2)
	store := bookingpg.New(pool)
	for _, seat := range []int64{903, 904} {
		go func(seat int64) {
			done <- legacyHold(ctx, store, eventID, user, seat, ready, start)
		}(seat)
	}
	reads := []legacyRead{<-ready, <-ready}
	close(start)
	for _, read := range reads {
		if read.err != nil || read.count != 3 {
			t.Errorf("исходное чтение: count=%d err=%v", read.count, read.err)
		}
	}
	for range reads {
		if err := <-done; err != nil {
			t.Errorf("исходная запись: %v", err)
		}
	}
	var count int
	err := pool.QueryRow(ctx, "/* test.legacy_limit */ SELECT count(*) FROM holds WHERE event_id=$1 AND user_id=$2 AND status IN ('active','confirmed')", eventID, user).Scan(&count)
	if err != nil || count != 5 {
		t.Fatalf("ожидалось воспроизведение исходного лимита 5, count=%d err=%v", count, err)
	}
	t.Logf("lesson-5: оба чтения 3, итог %d при лимите 4", count)
}

type legacyRead struct {
	count int
	err   error
}

func legacyHold(ctx context.Context, store *bookingpg.Store, eventID, user uuid.UUID, seat int64, ready chan<- legacyRead, start <-chan struct{}) error {
	reported := false
	err := store.InTx(ctx, func(tx app.Tx) error {
		reported = true
		if err := tx.LockSeat(ctx, eventID, seat); err != nil {
			ready <- legacyRead{err: err}
			return err
		}
		count, err := tx.CountUserHolds(ctx, eventID, user)
		ready <- legacyRead{count: count, err: err}
		if err != nil {
			return err
		}
		select {
		case <-start:
		case <-ctx.Done():
			return ctx.Err()
		}
		if !domain.CanHoldMore(count) {
			return fmt.Errorf("лимит: %d", count)
		}
		sold, err := tx.SeatSold(ctx, eventID, seat)
		if err != nil || sold {
			return fmt.Errorf("место продано или недоступно: %v", err)
		}
		return tx.InsertHold(ctx, domain.NewHold(eventID, seat, user, time.Now(), time.Minute))
	})
	if !reported {
		ready <- legacyRead{err: err}
	}
	return err
}
