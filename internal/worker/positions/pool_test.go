package positions

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

type panicOncePushGateway struct {
	mu    sync.Mutex
	calls int
}

func (g *panicOncePushGateway) SendPositionRequest(
	_ context.Context,
	_, _ uuid.UUID,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.calls++

	if g.calls == 1 {
		panic("unexpected push service panic")
	}

	return nil
}

func (g *panicOncePushGateway) Calls() int {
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

	if err := pool.Stop(ctx); err != nil {
		t.Fatalf("failed to stop pool: %v", err)
	}
}

func waitForInQueueSize(t *testing.T, pool *Pool, want int) {
	t.Helper()

	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		pool.mu.Lock()
		got := len(pool.inQueue)
		pool.mu.Unlock()

		if got == want {
			return
		}

		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("expected %d tasks in inQueue, got %d", want, got)
		}
	}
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

	waitForInQueueSize(t, pool, tasksCount)

	if got := len(pool.queue); got != tasksCount-1 {
		t.Fatalf("expected %d queued tasks, got %d", tasksCount-1, got)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- pool.Stop(stopCtx)
	}()

	close(gateway.release)

	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("failed to stop pool: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pool did not stop in time")
	}

	if gateway.calls != tasksCount {
		t.Errorf("expected %d processed tasks, got %d", tasksCount, gateway.calls)
	}

	if got := len(pool.inQueue); got != 0 {
		t.Errorf("expected empty inQueue, got %d", got)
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
		t.Errorf("expected empty inQueue, got %d", got)
	}
}

// waitForEmptyInQueue waits until all currently enqueued tasks are processed.
func waitForEmptyInQueue(t *testing.T, pool *Pool) {
	t.Helper()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()

	for {
		pool.mu.Lock()
		empty := len(pool.inQueue) == 0
		pool.mu.Unlock()

		if empty {
			return
		}

		select {
		case <-ticker.C:
		case <-timeout.C:
			t.Fatal("inQueue did not become empty")
		}
	}
}

func TestWorkerContinuesAfterPushServicePanic(t *testing.T) {
	tripIDs := []uuid.UUID{
		uuid.New(),
		uuid.New(),
	}

	finder := &fakeStaleTripFinder{tripIDs: tripIDs}
	gateway := &panicOncePushGateway{}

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

	waitForEmptyInQueue(t, pool)

	if got := gateway.Calls(); got != 2 {
		t.Fatalf("expected 2 gateway calls after panic, got %d", got)
	}

	finder.tripIDs = []uuid.UUID{tripIDs[0]}
	pool.scanTick(context.Background())

	waitForEmptyInQueue(t, pool)

	if got := gateway.Calls(); got != 3 {
		t.Errorf("expected 3 gateway calls after retry, got %d", got)
	}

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

	pool.mu.Lock()
	remaining := len(pool.inQueue)
	pool.mu.Unlock()

	if remaining != 0 {
		t.Errorf("expected empty inQueue, got %d tasks", remaining)
	}
}

type contextAwarePushGateway struct {
	entered chan struct{}
}

func (g *contextAwarePushGateway) SendPositionRequest(
	ctx context.Context,
	_, _ uuid.UUID,
) error {
	g.entered <- struct{}{}

	<-ctx.Done()
	return ctx.Err()
}

func newTestMetrics(t *testing.T) (*telemetry.Metrics, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
	)

	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)

	t.Cleanup(func() {
		otel.SetMeterProvider(previousProvider)
		_ = provider.Shutdown(context.Background())
	})

	metrics, err := telemetry.NewMetrics()
	if err != nil {
		t.Fatalf("create metrics: %v", err)
	}

	return metrics, reader
}

func countPositionRequests(
	t *testing.T,
	reader *sdkmetric.ManualReader,
	result string,
) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics

	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.position_requests" {
				continue
			}

			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatal("position requests metric is not a sum")
			}

			var count int64

			for _, point := range sum.DataPoints {
				value, ok := point.Attributes.Value(attribute.Key("result"))
				if ok && value.AsString() == result {
					count += point.Value
				}
			}

			return count
		}
	}

	return 0
}

func TestProcessTaskClassifiesTimeoutAndCancellation(t *testing.T) {
	metrics, reader := newTestMetrics(t)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("timeout is error", func(t *testing.T) {
		tripID := uuid.New()
		gateway := &contextAwarePushGateway{
			entered: make(chan struct{}, 1),
		}

		pool := New(
			&fakeStaleTripFinder{tripIDs: []uuid.UUID{tripID}},
			gateway,
			metrics,
			logger,
			time.Second,
			time.Minute,
			1,
			1,
			50*time.Millisecond,
		)

		pool.workersWG.Add(1)
		go pool.worker(0)

		before := countPositionRequests(t, reader, "error")

		pool.scanTick(context.Background())
		close(pool.queue)

		done := make(chan struct{})
		go func() {
			pool.workersWG.Wait()
			close(done)
		}()

		select {
		case <-gateway.entered:
		case <-time.After(time.Second):
			t.Fatal("gateway was not called")
		}

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not finish after timeout")
		}

		after := countPositionRequests(t, reader, "error")
		if got := after - before; got != 1 {
			t.Errorf("expected 1 error request, got %d", got)
		}
	})

	t.Run("cancellation is cancelled", func(t *testing.T) {
		tripID := uuid.New()
		gateway := &contextAwarePushGateway{
			entered: make(chan struct{}, 1),
		}

		pool := New(
			&fakeStaleTripFinder{tripIDs: []uuid.UUID{tripID}},
			gateway,
			metrics,
			logger,
			time.Second,
			time.Minute,
			1,
			1,
			5*time.Second,
		)

		before := countPositionRequests(t, reader, "cancelled")

		pool.workersWG.Add(1)
		go pool.worker(0)

		pool.scanTick(context.Background())

		select {
		case <-gateway.entered:
		case <-time.After(time.Second):
			t.Fatal("gateway was not called")
		}

		pool.CancelInQueue(tripID)
		close(pool.queue)

		done := make(chan struct{})
		go func() {
			pool.workersWG.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not finish after cancellation")
		}

		after := countPositionRequests(t, reader, "cancelled")
		if got := after - before; got != 1 {
			t.Errorf("expected 1 cancelled request, got %d", got)
		}
	})
}
