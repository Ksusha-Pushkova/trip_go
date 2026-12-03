package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

type StaleTripFinder interface {
	GetStaleTrips(ctx context.Context, staleAfter time.Duration) ([]uuid.UUID, error)
	GetDriverID(ctx context.Context, tripID uuid.UUID) (uuid.UUID, error)
}

type PushGateway interface {
	SendPositionRequest(ctx context.Context, recipientID, tripID uuid.UUID) error
}

type positionTask struct {
	tripID uuid.UUID
	ctx    context.Context
	cancel context.CancelFunc
}

type Pool struct {
	finder  StaleTripFinder
	gateway PushGateway
	metrics *telemetry.Metrics
	logger  *slog.Logger

	checkInterval  time.Duration
	staleAfter     time.Duration
	workersCount   int
	queueSize      int
	requestTimeout time.Duration

	queue chan *positionTask

	mu      sync.Mutex
	inQueue map[uuid.UUID]*positionTask

	scannerCancel context.CancelFunc
	scannerWG     sync.WaitGroup
	workersWG     sync.WaitGroup
	stopOnce      sync.Once
}

func New(
	finder StaleTripFinder,
	gateway PushGateway,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
	checkInterval time.Duration,
	staleAfter time.Duration,
	workersCount int,
	queueSize int,
	requestTimeout time.Duration,
) *Pool {
	p := &Pool{
		finder:         finder,
		gateway:        gateway,
		metrics:        metrics,
		logger:         logger,
		checkInterval:  checkInterval,
		staleAfter:     staleAfter,
		workersCount:   workersCount,
		queueSize:      queueSize,
		requestTimeout: requestTimeout,
		queue:          make(chan *positionTask, queueSize),
		inQueue:        make(map[uuid.UUID]*positionTask),
	}

	metrics.SetQueueSizeFunc(func() int64 {
		return int64(len(p.queue))
	})

	return p
}

// Start запускает воркеры и сканер.
func (p *Pool) Start(ctx context.Context) {
	p.logger.Info("starting position pool", "workers", p.workersCount)

	for i := 0; i < p.workersCount; i++ {
		p.workersWG.Add(1)
		go p.worker(i)
	}

	scannerCtx, cancel := context.WithCancel(ctx)
	p.scannerCancel = cancel

	p.scannerWG.Add(1)
	go p.scanner(scannerCtx)
}

// Stop останавливает сканер, закрывает очередь и ждёт завершения воркеров.
func (p *Pool) Stop(ctx context.Context) {
	p.stopOnce.Do(func() {
		p.logger.Info("stopping position pool")

		if p.scannerCancel != nil {
			p.scannerCancel()
		}

		scannerDone := make(chan struct{})
		go func() {
			p.scannerWG.Wait()
			close(scannerDone)
		}()

		timedOut := false

		select {
		case <-scannerDone:
		case <-ctx.Done():
			timedOut = true
			p.logger.Warn("scanner shutdown timed out")
		}

		<-scannerDone
		close(p.queue)

		workersDone := make(chan struct{})
		go func() {
			p.workersWG.Wait()
			close(workersDone)
		}()

		if timedOut {
			p.cancelPendingTasks()
		}

		select {
		case <-workersDone:
			p.logger.Info("position pool stopped")
		case <-ctx.Done():
			p.logger.Warn("position pool shutdown timed out, cancelling tasks")
			p.cancelPendingTasks()
			<-workersDone
			p.logger.Info("position pool stopped after cancellation")
		}
	})
}

func (p *Pool) cancelPendingTasks() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for tripID, task := range p.inQueue {
		task.cancel()
		delete(p.inQueue, tripID)
	}
}

func (p *Pool) worker(id int) {
	defer p.workersWG.Done()
	p.logger.Debug("worker started", "worker_id", id)

	for task := range p.queue {
		p.processTask(task)
	}

	p.logger.Debug("worker stopped", "worker_id", id)
}

func (p *Pool) processTask(task *positionTask) {
	tripID := task.tripID

	tracer := otel.Tracer("trip-service/positions")
	ctx, span := tracer.Start(task.ctx, "positions.process_task")
	defer span.End()

	span.SetAttributes(
		attribute.String("trip.id", tripID.String()),
	)

	p.mu.Lock()
	current, exists := p.inQueue[tripID]
	if !exists || current != task {
		p.mu.Unlock()
		p.metrics.PositionRequest(context.Background(), "cancelled")
		task.cancel()
		return
	}
	p.mu.Unlock()

	defer func() {
		p.mu.Lock()
		if p.inQueue[tripID] == task {
			delete(p.inQueue, tripID)
		}
		p.mu.Unlock()
		task.cancel()
	}()

	p.metrics.PositionWorkerStarted(ctx)
	defer p.metrics.PositionWorkerStopped(ctx)

	if ctx.Err() != nil {
		p.metrics.PositionRequest(context.Background(), "cancelled")
		return
	}

	reqCtx, cancel := context.WithTimeout(ctx, p.requestTimeout)
	defer cancel()

	driverID, err := p.finder.GetDriverID(reqCtx, tripID)
	if err != nil {
		if reqCtx.Err() != nil {
			p.metrics.PositionRequest(context.Background(), "cancelled")
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())

			p.logger.Warn("failed to get driver_id",
				"trip_id", tripID,
				"error", err,
			)
			p.metrics.PositionRequest(context.Background(), "error")
		}
		return
	}

	if reqCtx.Err() != nil {
		p.metrics.PositionRequest(context.Background(), "cancelled")
		return
	}

	start := time.Now()
	err = p.gateway.SendPositionRequest(reqCtx, driverID, tripID)
	duration := time.Since(start)

	if err != nil {
		if reqCtx.Err() != nil {
			p.metrics.PositionRequest(context.Background(), "cancelled")
			p.metrics.RecordPositionRequestDuration(
				context.Background(), duration, "cancelled",
			)
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())

			p.logger.Warn("failed to request position",
				"trip_id", tripID,
				"error", err,
			)
			p.metrics.PositionRequest(context.Background(), "error")
			p.metrics.RecordPositionRequestDuration(
				context.Background(), duration, "error",
			)
		}
		return
	}

	p.metrics.PositionRequest(context.Background(), "success")
	p.metrics.RecordPositionRequestDuration(
		context.Background(), duration, "success",
	)
}
func (p *Pool) scanner(ctx context.Context) {
	defer p.scannerWG.Done()

	ticker := time.NewTicker(p.checkInterval)
	defer ticker.Stop()

	p.scanTick(ctx)

	for {
		select {
		case <-ctx.Done():
			p.logger.Debug("scanner shutting down")
			return
		case <-ticker.C:
			p.scanTick(ctx)
		}
	}
}

func (p *Pool) scanTick(ctx context.Context) {
	tracer := otel.Tracer("trip-service/positions")
	ctx, span := tracer.Start(ctx, "positions.scan")
	defer span.End()

	trips, err := p.finder.GetStaleTrips(ctx, p.staleAfter)
	if err != nil {
		if ctx.Err() == nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())

			p.logger.Error("failed to get stale trips", "error", err)
		}
		return
	}

	span.SetAttributes(
		attribute.Int("trips.found", len(trips)),
	)

	for _, tripID := range trips {
		if ctx.Err() != nil {
			return
		}

		p.mu.Lock()

		if _, exists := p.inQueue[tripID]; exists {
			p.mu.Unlock()
			p.metrics.StaleCheck(ctx, "duplicate")
			continue
		}

		taskCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))

		task := &positionTask{
			tripID: tripID,
			ctx:    taskCtx,
			cancel: cancel,
		}

		select {
		case p.queue <- task:
			p.inQueue[tripID] = task
			p.mu.Unlock()
			p.metrics.StaleCheck(ctx, "queued")

		default:
			p.mu.Unlock()
			cancel()

			p.logger.Warn("queue is full, dropping trip",
				"trip_id", tripID,
			)
			p.metrics.StaleCheck(ctx, "dropped")
		}
	}
}

func (p *Pool) CancelInQueue(tripID uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()

	task, exists := p.inQueue[tripID]
	if !exists {
		return
	}

	delete(p.inQueue, tripID)
	task.cancel()
}
