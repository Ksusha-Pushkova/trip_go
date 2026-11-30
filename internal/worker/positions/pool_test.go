package positions

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
)

type fakeStaleTripFinder struct {
	tripIDs []uuid.UUID
}

func (f *fakeStaleTripFinder) GetStaleTrips(
	_ context.Context,
	_ time.Duration,
) ([]uuid.UUID, error) {
	return f.tripIDs, nil
}

func (f *fakeStaleTripFinder) GetDriverID(
	_ context.Context,
	_ uuid.UUID,
) (uuid.UUID, error) {
	return uuid.New(), nil
}

type fakePushGateway struct {
	calls int
}

func (f *fakePushGateway) SendPositionRequest(
	_ context.Context,
	_, _ uuid.UUID,
) error {
	f.calls++
	return nil
}

type failOncePushGateway struct {
	mu    sync.Mutex
	calls int
}

func (g *failOncePushGateway) SendPositionRequest(
	_ context.Context,
	_, _ uuid.UUID,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.calls++

	if g.calls == 1 {
		return errors.New("push service unavailable")
	}

	return nil
}

func (g *failOncePushGateway) Calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.calls
}

func TestCancelledTaskIsNotProcessed(t *testing.T) {
	tripID := uuid.New()
	gateway := &fakePushGateway{}

	finder := &fakeStaleTripFinder{
		tripIDs: []uuid.UUID{tripID},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		gateway,
		nil,
		logger,
		time.Second,
		time.Minute,
		1,
		10,
		time.Second,
	)

	pool.scanTick(context.Background())

	task := <-pool.queue

	pool.CancelInQueue(tripID)

	pool.processTask(task)

	if gateway.calls != 0 {
		t.Errorf("expected no gateway calls, got %d", gateway.calls)
	}

	if _, exists := pool.inQueue[tripID]; exists {
		t.Error("cancelled task should not remain in queue map")
	}
}

func TestScanTickDoesNotEnqueueDuplicateTrips(t *testing.T) {
	tripID := uuid.New()

	finder := &fakeStaleTripFinder{
		tripIDs: []uuid.UUID{tripID},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		&fakePushGateway{},
		nil,
		logger,
		time.Second,
		time.Minute,
		1,
		10,
		time.Second,
	)

	ctx := context.Background()

	pool.scanTick(ctx)

	if got := len(pool.queue); got != 1 {
		t.Fatalf("expected queue length 1 after first scan, got %d", got)
	}

	pool.scanTick(ctx)

	if got := len(pool.queue); got != 1 {
		t.Errorf("expected queue length 1 after second scan, got %d", got)
	}

	if got := len(pool.inQueue); got != 1 {
		t.Errorf("expected 1 trip in inQueue, got %d", got)
	}

	if _, exists := pool.inQueue[tripID]; !exists {
		t.Error("expected trip to remain in inQueue")
	}
}

func TestScanTickDoesNotBlockWhenQueueIsFull(t *testing.T) {
	tripID1 := uuid.New()
	tripID2 := uuid.New()

	finder := &fakeStaleTripFinder{
		tripIDs: []uuid.UUID{tripID1, tripID2},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		&fakePushGateway{},
		nil,
		logger,
		time.Second,
		time.Minute,
		1,
		1,
		time.Second,
	)

	pool.scanTick(context.Background())

	if got := len(pool.queue); got != 1 {
		t.Errorf("expected 1 task in queue, got %d", got)
	}

	if len(pool.inQueue) != 1 {
		t.Errorf("expected 1 task in map, got %d", len(pool.inQueue))
	}

	if _, exists := pool.inQueue[tripID1]; !exists {
		t.Error("first trip should be queued")
	}

	if _, exists := pool.inQueue[tripID2]; exists {
		t.Error("second trip should be dropped")
	}
}

type concurrentPushGateway struct {
	entered chan struct{}
	release chan struct{}
}

type drainPushGateway struct {
	entered chan struct{}
	release chan struct{}
	calls   int
}

func (g *drainPushGateway) SendPositionRequest(
	ctx context.Context,
	_, _ uuid.UUID,
) error {
	select {
	case g.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-g.release:
		g.calls++
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *concurrentPushGateway) SendPositionRequest(
	ctx context.Context,
	_, _ uuid.UUID,
) error {
	select {
	case g.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPoolProcessesTasksConcurrently(t *testing.T) {
	const workersCount = 4

	tripIDs := make([]uuid.UUID, workersCount)
	for i := range tripIDs {
		tripIDs[i] = uuid.New()
	}

	finder := &fakeStaleTripFinder{tripIDs: tripIDs}
	gateway := &concurrentPushGateway{
		entered: make(chan struct{}, workersCount),
		release: make(chan struct{}),
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		gateway,
		nil,
		logger,
		time.Second,
		time.Minute,
		workersCount,
		workersCount,
		5*time.Second,
	)

	for i := 0; i < workersCount; i++ {
		pool.workersWG.Add(1)
		go pool.worker(i)
	}

	pool.scanTick(context.Background())

	for i := 0; i < workersCount; i++ {
		select {
		case <-gateway.entered:
		case <-time.After(3 * time.Second):
			close(gateway.release)
			close(pool.queue)
			pool.workersWG.Wait()
			t.Fatalf("expected %d concurrent workers, got %d", workersCount, i)
		}
	}

	close(gateway.release)
	close(pool.queue)

	done := make(chan struct{})
	go func() {
		pool.workersWG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("workers did not finish in time")
	}
}

func TestPoolStopsWithoutGoroutineLeaks(t *testing.T) {
	defer goleak.VerifyNone(t)

	finder := &fakeStaleTripFinder{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		&fakePushGateway{},
		nil,
		logger,
		time.Hour,
		time.Minute,
		4,
		10,
		time.Second,
	)

	pool.Start(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	pool.Stop(ctx)
}

func TestPoolDrainsQueueOnStop(t *testing.T) {
	const tasksCount = 4

	tripIDs := make([]uuid.UUID, tasksCount)
	for i := range tripIDs {
		tripIDs[i] = uuid.New()
	}

	finder := &fakeStaleTripFinder{tripIDs: tripIDs}
	gateway := &drainPushGateway{
		entered: make(chan struct{}, tasksCount),
		release: make(chan struct{}),
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		gateway,
		nil,
		logger,
		time.Hour,
		time.Minute,
		1,
		tasksCount,
		10*time.Second,
	)

	pool.Start(context.Background())

	select {
	case <-gateway.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start processing")
	}

	if got := len(pool.queue); got != tasksCount-1 {
		t.Fatalf("expected %d queued tasks, got %d", tasksCount-1, got)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stopDone := make(chan struct{})
	go func() {
		pool.Stop(stopCtx)
		close(stopDone)
	}()

	close(gateway.release)

	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("pool did not stop in time")
	}

	if gateway.calls != tasksCount {
		t.Errorf("expected %d processed tasks, got %d", tasksCount, gateway.calls)
	}

	if got := len(pool.inQueue); got != 0 {
		t.Errorf("expected empty inQueue, got %d tasks", got)
	}
}

func TestWorkerContinuesAfterPushServiceError(t *testing.T) {
	tripIDs := []uuid.UUID{
		uuid.New(),
		uuid.New(),
	}

	finder := &fakeStaleTripFinder{tripIDs: tripIDs}
	gateway := &failOncePushGateway{}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := New(
		finder,
		gateway,
		nil,
		logger,
		time.Second,
		time.Minute,
		1,
		2,
		time.Second,
	)

	pool.workersWG.Add(1)
	go pool.worker(0)

	pool.scanTick(context.Background())

	close(pool.queue)

	done := make(chan struct{})
	go func() {
		pool.workersWG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not finish in time")
	}

	if got := gateway.Calls(); got != 2 {
		t.Errorf("expected 2 gateway calls, got %d", got)
	}

	if got := len(pool.inQueue); got != 0 {
		t.Errorf("expected empty inQueue, got %d tasks", got)
	}
}
