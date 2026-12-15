package pg_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	bookingpg "github.com/nikolaysavelev/soldout/internal/booking/adapters/pg"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/app"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	catalogpg "github.com/nikolaysavelev/soldout/internal/catalog/adapters/pg"
	catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"
	catalogapp "github.com/nikolaysavelev/soldout/internal/catalog/app"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
	queueapi "github.com/nikolaysavelev/soldout/internal/queue/api"
)

// Интеграционный тест: два (и более) конкурентных hold на одно место → ровно один успех (I1).
// Требует Docker; пропускается с -short.
func TestConcurrentHolds_ExactlyOneWins(t *testing.T) {
	if testing.Short() {
		t.Skip("интеграционный тест: нужен Docker (пропуск с -short)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	pgc, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("soldout"), tcpostgres.WithUsername("soldout"), tcpostgres.WithPassword("soldout"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("postgres container: %v", err)
	}
	t.Cleanup(func() { _ = pgc.Terminate(context.Background()) })

	url, err := pgc.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, url, slog.Default()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	pool, err := db.NewPool(ctx, url, db.PoolOptions{MaxConns: 50}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := db.Seed(ctx, pool, 3000, nil); err != nil {
		t.Fatalf("seed: %v", err)
	}

	eventID := uuid.MustParse("10000000-0000-4000-8000-000000000001")
	venueID := uuid.MustParse("20000000-0000-4000-8000-000000000001")
	svc := app.New(bookingpg.New(pool), fakeCatalog{eventID: eventID, venueID: venueID}, fakeQueue{}, fakePayment{}, fakeTickets{},
		app.Options{HoldTTL: time.Minute, TicketPriceMinor: 100}, slog.Default())

	const workers = 20
	var wg sync.WaitGroup
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: 1, UserID: uuid.New(), AdmissionToken: "ok"})
			results <- err
		}()
	}
	wg.Wait()
	close(results)

	var ok, held int
	for err := range results {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, api.ErrSeatHeld):
			held++
		default:
			t.Errorf("неожиданная ошибка: %v", err)
		}
	}
	if ok != 1 || held != workers-1 {
		t.Fatalf("ожидался ровно один успех и %d конфликтов, получено ok=%d held=%d", workers-1, ok, held)
	}

	// Лимит 4: пятый hold того же пользователя на другое место → ErrHoldLimit.
	user := uuid.New()
	for seat := int64(10); seat < 14; seat++ {
		if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: seat, UserID: user, AdmissionToken: "ok"}); err != nil {
			t.Fatalf("hold %d: %v", seat, err)
		}
	}
	if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: 14, UserID: user, AdmissionToken: "ok"}); !errors.Is(err, api.ErrHoldLimit) {
		t.Fatalf("пятый hold должен упереться в лимит, получено %v", err)
	}

	// Освобождаем один hold → лимит снова позволяет; полный цикл order → pay → sold, повтор pay идемпотентен.
	orders0, err := bookingpg.New(pool).ListUserOrders(ctx, user)
	if err != nil || len(orders0) != 0 {
		t.Fatalf("у пользователя не должно быть заказов: %v %d", err, len(orders0))
	}
	first, err := svc.SeatStates(ctx, eventID)
	if err != nil {
		t.Fatal(err)
	}
	if first[10] != api.SeatStateHeld {
		t.Fatalf("место 10 должно быть held: %v", first[10])
	}
	var holdID uuid.UUID
	// находим id hold на место 13 через прямой запрос
	if err := pool.QueryRow(ctx, "/* test */ SELECT id FROM holds WHERE seat_id = 13 AND status = 'active'").Scan(&holdID); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReleaseHold(ctx, holdID); err != nil {
		t.Fatalf("release: %v", err)
	}
	h, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: 100, UserID: user, AdmissionToken: "ok"})
	if err != nil {
		t.Fatalf("hold после освобождения: %v", err)
	}
	order, created, err := svc.CreateOrder(ctx, api.CreateOrderInput{HoldIDs: []uuid.UUID{h.ID}, UserID: user, IdempotencyKey: "k-1"})
	if err != nil || !created || order.Status != api.OrderPending || order.AmountMinor != 100 {
		t.Fatalf("create order: %+v created=%v err=%v", order, created, err)
	}
	if again, created2, err := svc.CreateOrder(ctx, api.CreateOrderInput{HoldIDs: []uuid.UUID{h.ID}, UserID: user, IdempotencyKey: "k-1"}); err != nil || created2 || again.ID != order.ID {
		t.Fatalf("повтор с тем же Idempotency-Key должен вернуть тот же заказ: %+v created=%v err=%v", again, created2, err)
	}
	if _, _, err := svc.CreateOrder(ctx, api.CreateOrderInput{HoldIDs: []uuid.UUID{h.ID}, UserID: user, IdempotencyKey: "k-2"}); !errors.Is(err, api.ErrHoldAlreadyOrdered) {
		t.Fatalf("hold в двух заказах запрещён: %v", err)
	}
	paid, err := svc.PayOrder(ctx, api.PayOrderInput{OrderID: order.ID})
	if err != nil || paid.Status != api.OrderPaid {
		t.Fatalf("pay: %+v %v", paid, err)
	}
	if again, err := svc.PayOrder(ctx, api.PayOrderInput{OrderID: order.ID}); err != nil || again.Status != api.OrderPaid {
		t.Fatalf("повторный pay должен быть идемпотентен: %+v %v", again, err)
	}
	states, err := svc.SeatStates(ctx, eventID)
	if err != nil || states[100] != api.SeatStateSold {
		t.Fatalf("место 100 должно быть sold: %v %v", states[100], err)
	}
	if n, err := svc.SoldCount(ctx, eventID); err != nil || n != 1 {
		t.Fatalf("SoldCount = %d, %v; ожидалось 1", n, err)
	}
	if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: 100, UserID: uuid.New(), AdmissionToken: "ok"}); !errors.Is(err, api.ErrSeatSold) {
		t.Fatalf("проданное место нельзя удержать: %v", err)
	}
	testOriginalLimitRace(t, ctx, pool, svc, eventID)
	testGroupFlows(t, ctx, pool, eventID)
	testGroupCompetition(t, ctx, pool)
	// Отсутствие токена допуска → ErrAdmissionRequired.
	if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, SeatID: 101, UserID: uuid.New()}); !errors.Is(err, api.ErrAdmissionRequired) {
		t.Fatalf("без токена ожидался ErrAdmissionRequired: %v", err)
	}
}

type fakeCatalog struct{ eventID, venueID uuid.UUID }

func (f fakeCatalog) ListEvents(context.Context) ([]catalogapi.Event, error) { return nil, nil }
func (f fakeCatalog) GetEvent(_ context.Context, id uuid.UUID) (catalogapi.Event, error) {
	if id != f.eventID {
		return catalogapi.Event{}, catalogapi.ErrEventNotFound
	}
	return catalogapi.Event{ID: id, VenueID: f.venueID, SalesState: catalogapi.SalesOpen}, nil
}
func (f fakeCatalog) GetSeat(_ context.Context, seatID int64) (catalogapi.Seat, error) {
	return catalogapi.Seat{ID: seatID, VenueID: f.venueID}, nil
}
func (f fakeCatalog) SeatMap(context.Context, uuid.UUID) (catalogapi.SeatMap, error) {
	return catalogapi.SeatMap{}, nil
}
func (f fakeCatalog) SectorSeatMap(context.Context, uuid.UUID, uuid.UUID) (catalogapi.SectorSeatMapResult, error) {
	return catalogapi.SectorSeatMapResult{}, nil
}
func (f fakeCatalog) CreateEvent(context.Context, catalogapi.CreateEventInput) (catalogapi.Event, error) {
	return catalogapi.Event{}, nil
}
func (f fakeCatalog) OpenSales(context.Context, uuid.UUID) (catalogapi.Event, error) {
	return catalogapi.Event{}, nil
}

type fakeQueue struct{}

func (fakeQueue) Join(context.Context, uuid.UUID, uuid.UUID) (queueapi.Admission, error) {
	return queueapi.Admission{Token: "ok"}, nil
}
func (fakeQueue) Validate(_ context.Context, token string, _, _ uuid.UUID) error {
	if token != "ok" {
		return queueapi.ErrAdmissionInvalid
	}
	return nil
}

type fakePayment struct{}

func (fakePayment) Charge(context.Context, api.ChargeRequest) (api.ChargeResult, error) {
	return api.ChargeResult{Succeeded: true, PSPRef: "test"}, nil
}

type fakeTickets struct{}

func (fakeTickets) Issue(context.Context, api.IssueRequest) error { return nil }

func (f fakeCatalog) GetSectorGeometry(context.Context, uuid.UUID) (catalogapi.SectorGeometry, error) {
	return catalogapi.SectorGeometry{}, nil
}

func testGroupFlows(t *testing.T, ctx context.Context, pool *db.Pool, eventID uuid.UUID) {
	t.Helper()
	catalog := catalogapp.New(catalogpg.New(pool), nil, catalogapp.Options{}, nil, slog.Default())
	store := bookingpg.New(pool)
	svc := app.New(store, catalog, fakeQueue{}, fakePayment{}, fakeTickets{}, app.Options{HoldTTL: time.Minute, TicketPriceMinor: 100}, slog.Default())
	sector := uuid.MustParse("30000000-0000-4000-8000-0000000003e9")
	user := uuid.New()
	in := api.CreateGroupInput{EventID: eventID, UserID: user, SectorID: sector, Count: 4, AdmissionToken: "ok", IdempotencyKey: "group-key"}
	const workers = 8
	var wg sync.WaitGroup
	type result struct {
		g       api.Group
		created bool
		err     error
	}
	ch := make(chan result, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); g, c, e := svc.CreateGroup(ctx, in); ch <- result{g, c, e} }()
	}
	wg.Wait()
	close(ch)
	var group api.Group
	created := 0
	for r := range ch {
		if r.err != nil {
			t.Fatalf("повтор группы: %v", r.err)
		}
		if group.ID == uuid.Nil {
			group = r.g
		}
		if r.g.ID != group.ID || len(r.g.Holds) != 4 {
			t.Fatalf("неверный повтор: %+v", r.g)
		}
		if r.created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("создано %d групп", created)
	}
	testGroupCheckout(t, ctx, pool, svc, store, group, in)
}

func testGroupCheckout(t *testing.T, ctx context.Context, pool *db.Pool, svc *app.Service, store *bookingpg.Store, group api.Group, in api.CreateGroupInput) {
	t.Helper()
	eventID, user, sector := in.EventID, in.UserID, in.SectorID
	changed := in
	changed.Count = 3
	if _, _, err := svc.CreateGroup(ctx, changed); !errors.Is(err, api.ErrIdempotencyConflict) {
		t.Fatalf("конфликт ключа: %v", err)
	}
	if _, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, UserID: user, SeatID: 200, AdmissionToken: "ok"}); !errors.Is(err, api.ErrHoldLimit) {
		t.Fatalf("общий лимит: %v", err)
	}
	ids := make([]uuid.UUID, 0, 4)
	for _, h := range group.Holds {
		ids = append(ids, h.ID)
	}
	o, _, err := svc.CreateOrder(ctx, api.CreateOrderInput{UserID: user, HoldIDs: ids, IdempotencyKey: "group-order"})
	if err != nil {
		t.Fatal(err)
	}
	paid, err := svc.PayOrder(ctx, api.PayOrderInput{OrderID: o.ID})
	if err != nil || paid.Status != api.OrderPaid || len(paid.SeatIDs) != 4 {
		t.Fatalf("оплата группы: %+v %v", paid, err)
	}
	if err := store.InTx(ctx, func(tx app.Tx) error {
		g := domain.Group{ID: uuid.New(), EventID: eventID, UserID: uuid.New(), SectorID: sector, Key: "rollback", Count: 2, Row: 1, First: 1}
		if err := tx.InsertGroup(ctx, g); err != nil {
			return err
		}
		h := domain.NewHold(eventID, group.Holds[0].SeatID, g.UserID, time.Now(), time.Minute)
		return tx.InsertGroupHolds(ctx, []domain.Hold{h}, g.ID)
	}); !errors.Is(err, api.ErrSeatHeld) {
		t.Fatalf("ожидался откат при занятом месте: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, "/* test.rollback */ SELECT count(*) FROM hold_groups WHERE idempotency_key='rollback'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("неполный откат: %d %v", n, err)
	}

	testMixedLimit(t, ctx, pool, svc, eventID, sector)
}

func testMixedLimit(t *testing.T, ctx context.Context, pool *db.Pool, svc *app.Service, eventID, sector uuid.UUID) {
	t.Helper()
	var wg sync.WaitGroup
	// Группа и обычное удержание конкурируют за лимит одного пользователя.
	mixedUser := uuid.New()
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				_, _, err := svc.CreateGroup(ctx, api.CreateGroupInput{EventID: eventID, UserID: mixedUser, SectorID: sector, Count: 2, AdmissionToken: "ok", IdempotencyKey: uuid.NewString()})
				errs <- err
			} else {
				_, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: eventID, UserID: mixedUser, SeatID: int64(200 + i), AdmissionToken: "ok"})
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, api.ErrHoldLimit) && !errors.Is(err, api.ErrSeatsUnavailable) {
			t.Errorf("гонка: %v", err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "/* test.mixed */ SELECT count(*) FROM holds WHERE event_id=$1 AND user_id=$2 AND status IN ('active','confirmed')", eventID, mixedUser).Scan(&count); err != nil || count > 4 || count == 0 {
		t.Fatalf("лимит после гонки: %d %v", count, err)
	}
}

func testGroupCompetition(t *testing.T, ctx context.Context, pool *db.Pool) {
	t.Helper()
	catalog := catalogapp.New(catalogpg.New(pool), nil, catalogapp.Options{}, nil, slog.Default())
	svc := app.New(bookingpg.New(pool), catalog, fakeQueue{}, fakePayment{}, fakeTickets{}, app.Options{HoldTTL: time.Minute}, slog.Default())
	event := uuid.MustParse("10000000-0000-4000-8000-000000000002")
	sector := uuid.MustParse("30000000-0000-4000-8000-0000000007d1")
	in := api.CreateGroupInput{EventID: event, UserID: uuid.New(), SectorID: sector, Count: 4, AdmissionToken: "ok", IdempotencyKey: "test"}
	bad := in
	bad.SectorID = uuid.MustParse("30000000-0000-4000-8000-0000000007d2")
	if _, _, err := svc.CreateGroup(ctx, bad); !errors.Is(err, api.ErrInvalidSector) {
		t.Fatalf("standing: %v", err)
	}
	bad.SectorID = uuid.MustParse("30000000-0000-4000-8000-0000000003e9")
	if _, _, err := svc.CreateGroup(ctx, bad); !errors.Is(err, api.ErrInvalidSector) {
		t.Fatalf("чужая площадка: %v", err)
	}
	bad = in
	bad.AdmissionToken = ""
	if _, _, err := svc.CreateGroup(ctx, bad); !errors.Is(err, api.ErrAdmissionRequired) {
		t.Fatalf("допуск: %v", err)
	}
	testCompetingRequests(t, ctx, pool, svc, in)
}

type competingOutcome struct {
	group, success bool
	err            error
}

func competingRequest(ctx context.Context, svc *app.Service, in api.CreateGroupInput, i int) competingOutcome {
	if i%4 == 0 {
		_, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: in.EventID, UserID: uuid.New(), SeatID: 3001, AdmissionToken: "ok"})
		return competingOutcome{false, err == nil, err}
	}
	in.UserID = uuid.New()
	in.IdempotencyKey = uuid.NewString()
	g, _, err := svc.CreateGroup(ctx, in)
	if err == nil && len(g.Holds) != 4 {
		return competingOutcome{true, false, errors.New("неполная группа")}
	}
	return competingOutcome{true, err == nil, err}
}

func testCompetingRequests(t *testing.T, ctx context.Context, pool *db.Pool, svc *app.Service, in api.CreateGroupInput) {
	t.Helper()
	var wg sync.WaitGroup
	results := make(chan competingOutcome, 16)
	start := make(chan struct{})
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); <-start; results <- competingRequest(ctx, svc, in, i) }(i)
	}
	close(start)
	wg.Wait()
	close(results)
	checkCompetingResults(t, results)
	var duplicate int
	err := pool.QueryRow(ctx, "/* test.group_race */ SELECT count(*) FROM (SELECT seat_id FROM holds WHERE event_id=$1 AND status IN ('active','confirmed') GROUP BY seat_id HAVING count(*)>1) d", in.EventID).Scan(&duplicate)
	if err != nil || duplicate != 0 {
		t.Fatalf("дубли мест: %d %v", duplicate, err)
	}
}

func checkCompetingResults(t *testing.T, results <-chan competingOutcome) {
	t.Helper()
	groups, ordinary := 0, 0
	for r := range results {
		if r.success {
			if r.group {
				groups++
			} else {
				ordinary++
			}
			continue
		}
		if !errors.Is(r.err, api.ErrSeatHeld) && !errors.Is(r.err, api.ErrSeatsUnavailable) {
			t.Errorf("гонка мест: %v", r.err)
		}
	}
	if groups == 0 || ordinary > 1 {
		t.Fatalf("группы=%d обычные=%d", groups, ordinary)
	}
}
