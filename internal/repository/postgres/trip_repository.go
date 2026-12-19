package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TripRepository interface {
	Create(ctx context.Context, trip tripdomain.Trip) error
	GetByID(ctx context.Context, id uuid.UUID) (*tripdomain.Trip, error)
	Finish(ctx context.Context, id uuid.UUID, at time.Time) (bool, error)
	CountActive(ctx context.Context) (int64, error)
	SavePosition(ctx context.Context, pos tripdomain.Position) (int64, error)
	GetDriverID(ctx context.Context, tripID uuid.UUID) (uuid.UUID, error)
	GetPositions(ctx context.Context, tripID uuid.UUID) ([]tripdomain.Position, error)
	AddStatusHistory(
		ctx context.Context,
		tripID uuid.UUID,
		from,
		to tripdomain.Status,
		reason string,
	) error
	GetStaleTrips(
		ctx context.Context,
		staleAfter time.Duration,
	) ([]uuid.UUID, error)
	CreateProcessedCommand(
		ctx context.Context,
		commandID uuid.UUID,
		tripID uuid.UUID,
	) (bool, error)
	LockCommand(ctx context.Context, commandID uuid.UUID) error
	ProcessedCommandExists(ctx context.Context, commandID uuid.UUID) (bool, error)
}

type executor interface {
	Exec(
		ctx context.Context,
		sql string,
		args ...any,
	) (pgconn.CommandTag, error)

	Query(
		ctx context.Context,
		sql string,
		args ...any,
	) (pgx.Rows, error)

	QueryRow(
		ctx context.Context,
		sql string,
		args ...any,
	) pgx.Row
}

type tripRepository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewTripRepository(
	pool *pgxpool.Pool,
	queryTimeout time.Duration,
) TripRepository {
	return &tripRepository{
		pool:         pool,
		queryTimeout: queryTimeout,
	}
}

func (r *tripRepository) getExecutor(
	ctx context.Context,
) executor {
	if tx, ok := extractTx(ctx); ok {
		return tx
	}

	return r.pool
}

func (r *tripRepository) queryContext(
	ctx context.Context,
) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, r.queryTimeout)
}

func (r *tripRepository) Create(
	ctx context.Context,
	trip tripdomain.Trip,
) error {
	query, args, err := squirrel.
		Insert("trips").
		Columns(
			"id",
			"user_id",
			"driver_id",
			"start_latitude",
			"start_longitude",
			"end_latitude",
			"end_longitude",
			"price",
			"status",
			"started_at",
			"finished_at",
			"created_at",
			"updated_at",
		).
		Values(
			trip.ID,
			trip.UserID,
			trip.DriverID,
			trip.Start.Latitude,
			trip.Start.Longitude,
			trip.End.Latitude,
			trip.End.Longitude,
			trip.Price,
			trip.Status,
			trip.StartedAt,
			trip.FinishedAt,
			trip.CreatedAt,
			trip.UpdatedAt,
		).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return fmt.Errorf("build insert query: %w", err)
	}

	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	_, err = r.getExecutor(ctx).Exec(
		queryCtx,
		query,
		args...,
	)
	if err != nil {
		if isDriverBusyViolation(err) {
			return tripdomain.ErrDriverBusy
		}

		return fmt.Errorf("exec insert: %w", err)
	}

	return nil
}

func (r *tripRepository) GetByID(
	ctx context.Context,
	id uuid.UUID,
) (*tripdomain.Trip, error) {
	query, args, err := squirrel.
		Select(
			"id",
			"user_id",
			"driver_id",
			"start_latitude",
			"start_longitude",
			"end_latitude",
			"end_longitude",
			"price",
			"status",
			"started_at",
			"finished_at",
			"last_position_at",
			"created_at",
			"updated_at",
		).
		From("trips").
		Where(squirrel.Eq{"id": id}).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("build select query: %w", err)
	}

	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	row := r.getExecutor(ctx).QueryRow(
		queryCtx,
		query,
		args...,
	)

	var trip tripdomain.Trip

	err = row.Scan(
		&trip.ID,
		&trip.UserID,
		&trip.DriverID,
		&trip.Start.Latitude,
		&trip.Start.Longitude,
		&trip.End.Latitude,
		&trip.End.Longitude,
		&trip.Price,
		&trip.Status,
		&trip.StartedAt,
		&trip.FinishedAt,
		&trip.LastPositionAt,
		&trip.CreatedAt,
		&trip.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, tripdomain.ErrTripNotFound
		}

		return nil, fmt.Errorf("scan trip: %w", err)
	}

	return &trip, nil
}

func (r *tripRepository) CountActive(ctx context.Context) (int64, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	var count int64

	err := r.getExecutor(ctx).QueryRow(
		queryCtx,
		`SELECT COUNT(*) FROM trips WHERE status = $1`,
		tripdomain.StatusActive,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active trips: %w", err)
	}

	return count, nil
}

func (r *tripRepository) Finish(
	ctx context.Context,
	id uuid.UUID,
	at time.Time,
) (bool, error) {
	query, args, err := squirrel.
		Update("trips").
		Set("status", tripdomain.StatusCompleted).
		Set("finished_at", at).
		Set("updated_at", at).
		Where(squirrel.Eq{"id": id}).
		Where(squirrel.Eq{
			"status": tripdomain.StatusActive,
		}).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build update query: %w", err)
	}

	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	tag, err := r.getExecutor(ctx).Exec(
		queryCtx,
		query,
		args...,
	)
	if err != nil {
		return false, fmt.Errorf("exec update: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

func (r *tripRepository) AddStatusHistory(
	ctx context.Context,
	tripID uuid.UUID,
	from,
	to tripdomain.Status,
	reason string,
) error {
	var fromValue any

	if from != "" {
		fromValue = string(from)
	}

	query, args, err := squirrel.
		Insert("trip_status_history").
		Columns(
			"trip_id",
			"from_status",
			"to_status",
			"reason",
		).
		Values(
			tripID,
			fromValue,
			string(to),
			reason,
		).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return fmt.Errorf("build insert: %w", err)
	}

	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	if _, err := r.getExecutor(ctx).Exec(
		queryCtx,
		query,
		args...,
	); err != nil {
		return fmt.Errorf("exec insert: %w", err)
	}

	return nil
}

func (r *tripRepository) GetStaleTrips(
	ctx context.Context,
	staleAfter time.Duration,
) ([]uuid.UUID, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	query := `
		SELECT id
		FROM trips
		WHERE status = 'active'
		  AND COALESCE(last_position_at, started_at)
		      < now() - ($1 * INTERVAL '1 second')
		ORDER BY COALESCE(last_position_at, started_at) ASC
	`

	rows, err := r.getExecutor(ctx).Query(
		queryCtx,
		query,
		staleAfter.Seconds(),
	)
	if err != nil {
		return nil, fmt.Errorf("query stale trips: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID

	for rows.Next() {
		var id uuid.UUID

		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan stale trip id: %w", err)
		}

		ids = append(ids, id)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows iteration error: %w", err)
	}

	return ids, nil
}

func (r *tripRepository) SavePosition(
	ctx context.Context,
	pos tripdomain.Position,
) (int64, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	insertQuery := `
        INSERT INTO trip_positions (trip_id, latitude, longitude, recorded_at)
        VALUES ($1, $2, $3, $4)
        RETURNING id
    `

	var positionID int64
	err := r.getExecutor(ctx).QueryRow(
		queryCtx,
		insertQuery,
		pos.TripID,
		pos.Latitude,
		pos.Longitude,
		pos.RecordedAt,
	).Scan(&positionID)
	if err != nil {
		return 0, fmt.Errorf("insert position: %w", err)
	}

	updateQuery := `
		UPDATE trips
		SET last_position_at = CASE
			WHEN last_position_at IS NULL THEN $1
			ELSE GREATEST(last_position_at, $1)
		END
		WHERE id = $2 AND status = 'active'
	`

	tag, err := r.getExecutor(ctx).Exec(
		queryCtx,
		updateQuery,
		pos.RecordedAt,
		pos.TripID,
	)
	if err != nil {
		return 0, fmt.Errorf("update last_position_at: %w", err)
	}

	if tag.RowsAffected() == 0 {
		return 0, tripdomain.ErrTripCompleted
	}

	return positionID, nil
}

func (r *tripRepository) GetDriverID(ctx context.Context, tripID uuid.UUID) (uuid.UUID, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	var driverID uuid.UUID
	err := r.getExecutor(ctx).QueryRow(
		queryCtx,
		"SELECT driver_id FROM trips WHERE id = $1",
		tripID,
	).Scan(&driverID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, tripdomain.ErrTripNotFound
		}
		return uuid.Nil, fmt.Errorf("get driver id: %w", err)
	}

	return driverID, nil
}

func (r *tripRepository) GetPositions(ctx context.Context, tripID uuid.UUID) ([]tripdomain.Position, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	query := `
		SELECT id, trip_id, latitude, longitude, recorded_at
		FROM trip_positions
		WHERE trip_id = $1
		ORDER BY recorded_at ASC, id ASC
	`
	rows, err := r.getExecutor(ctx).Query(queryCtx, query, tripID)
	if err != nil {
		return nil, fmt.Errorf("query positions: %w", err)
	}
	defer rows.Close()

	var positions []tripdomain.Position
	for rows.Next() {
		var p tripdomain.Position
		if err := rows.Scan(&p.ID, &p.TripID, &p.Latitude, &p.Longitude, &p.RecordedAt); err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}
		positions = append(positions, p)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows iteration: %w", err)
	}

	return positions, nil
}

func isDriverBusyViolation(err error) bool {
	var pgErr *pgconn.PgError

	if !errors.As(err, &pgErr) {
		return false
	}

	return pgErr.Code == "23505" &&
		pgErr.ConstraintName == "trips_driver_active_uniq"
}

func (r *tripRepository) CreateProcessedCommand(
	ctx context.Context,
	commandID uuid.UUID,
	tripID uuid.UUID,
) (bool, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	tag, err := r.getExecutor(ctx).Exec(
		queryCtx,
		`
            INSERT INTO processed_commands (command_id, trip_id)
            VALUES ($1, $2)
            ON CONFLICT (command_id) DO NOTHING
        `,
		commandID,
		tripID,
	)
	if err != nil {
		return false, fmt.Errorf("register processed command: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

func (r *tripRepository) LockCommand(
	ctx context.Context,
	commandID uuid.UUID,
) error {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	_, err := r.getExecutor(ctx).Exec(
		queryCtx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		commandID.String(),
	)
	if err != nil {
		return fmt.Errorf("lock command: %w", err)
	}

	return nil
}

func (r *tripRepository) ProcessedCommandExists(
	ctx context.Context,
	commandID uuid.UUID,
) (bool, error) {
	queryCtx, cancel := r.queryContext(ctx)
	defer cancel()

	var exists bool
	err := r.getExecutor(ctx).QueryRow(
		queryCtx,
		`SELECT EXISTS (
			SELECT 1
			FROM processed_commands
			WHERE command_id = $1
		)`,
		commandID,
	).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}

	return exists, nil
}
