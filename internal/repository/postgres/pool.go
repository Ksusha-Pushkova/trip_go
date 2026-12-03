// Package postgres provides PostgreSQL repository and connection pool implementations.
package postgres

import (
	"context"
	"fmt"
	"regexp"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// collectionRegex ищет имя таблицы после FROM, INTO или UPDATE.
var collectionRegex = regexp.MustCompile(`(?i)(?:FROM|INTO|UPDATE)\s+([a-zA-Z0-9_]+)`)

// customTracer оборачивает otelpgx.Tracer, чтобы добавить db.collection.name.
type customTracer struct {
	*otelpgx.Tracer
}

func (t *customTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = t.Tracer.TraceQueryStart(ctx, conn, data)

	matches := collectionRegex.FindStringSubmatch(data.SQL)
	if len(matches) > 1 {
		tableName := matches[1]
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(attribute.String("db.collection.name", tableName))
	}

	return ctx
}

// NewPool creates and configures a PostgreSQL connection pool.
func NewPool(
	ctx context.Context,
	cfg config.Config,
) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.Database.URL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}

	poolCfg.MaxConns = cfg.Database.MaxConns
	poolCfg.MinConns = cfg.Database.MinConns
	poolCfg.MaxConnLifetime = cfg.Database.MaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.Database.MaxConnIdleTime
	poolCfg.ConnConfig.ConnectTimeout = cfg.Database.ConnectTimeout

	baseTracer := otelpgx.NewTracer()
	poolCfg.ConnConfig.Tracer = &customTracer{Tracer: baseTracer}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	if err := otelpgx.RecordStats(pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("record postgres pool stats: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(
		ctx,
		cfg.Database.ConnectTimeout,
	)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return pool, nil
}
