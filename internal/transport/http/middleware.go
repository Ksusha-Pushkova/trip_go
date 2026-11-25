package httptransport

import (
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

// TracingMiddleware adds OpenTelemetry tracing to HTTP requests.
func TracingMiddleware() func(http.Handler) http.Handler {
	tracer := otel.Tracer("trip-service/http")

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, span := tracer.Start(
				r.Context(),
				r.Method+" "+r.URL.Path,
				trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(
					attribute.String("http.request.method", r.Method),
					attribute.String("url.path", r.URL.Path),
				),
			)
			defer span.End()

			r = r.WithContext(ctx)

			defer func() {
				if rec := recover(); rec != nil {
					span.SetStatus(codes.Error, "panic recovered")
					if err, ok := rec.(error); ok {
						span.RecordError(err)
					} else {
						span.RecordError(fmt.Errorf("%v", rec)) // Или просто пропустить
					}
					panic(rec)
				}
			}()

			next.ServeHTTP(w, r)

			if ww, ok := w.(*responseWriter); ok && ww.status >= http.StatusInternalServerError {
				span.SetStatus(codes.Error, http.StatusText(ww.status))
			}
		})
	}
}

// LoggingMiddleware logs HTTP request details and execution duration.
func LoggingMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := &responseWriter{ResponseWriter: w}

			defer func() {
				rec := recover()

				status := http.StatusOK
				if rw.status != 0 {
					status = rw.status
				} else if rec != nil {
					status = http.StatusInternalServerError
				}

				route := chi.RouteContext(r.Context()).RoutePattern()
				if route == "" {
					route = r.URL.Path
				}

				spanContext := trace.SpanContextFromContext(r.Context())

				msg := "http request"
				args := []any{
					"method", r.Method,
					"route", route,
					"status", status,
					"duration_ms", time.Since(start).Milliseconds(),
					"trace_id", spanContext.TraceID().String(),
					"span_id", spanContext.SpanID().String(),
				}

				switch {
				case status >= http.StatusInternalServerError:
					logger.ErrorContext(r.Context(), msg, args...)
				case status >= http.StatusBadRequest:
					logger.WarnContext(r.Context(), msg, args...)
				default:
					logger.InfoContext(r.Context(), msg, args...)
				}

				if rec != nil {
					panic(rec)
				}
			}()

			next.ServeHTTP(rw, r)
		})
	}
}

// RecoverMiddleware recovers from panics in HTTP request handlers.
func RecoverMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw := &responseWriter{ResponseWriter: w}

			defer func() {
				if recovered := recover(); recovered != nil {
					logger.ErrorContext(
						r.Context(),
						"panic recovered",
						"panic", recovered,
						"stack", string(debug.Stack()),
						"method", r.Method,
						"path", r.URL.Path,
					)

					if rw.status == 0 {
						writeProblem(
							rw,
							r,
							http.StatusInternalServerError,
							"internal_error",
							"Internal Server Error",
							"Internal server error",
						)
					}
				}
			}()

			next.ServeHTTP(rw, r)
		})
	}
}

// MetricsMiddleware records HTTP request metrics.
func MetricsMiddleware(metrics *telemetry.Metrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if metrics == nil {
				next.ServeHTTP(w, r)
				return
			}

			start := time.Now()

			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = r.URL.Path
			}

			metrics.RequestStarted(r.Context(), r.Method, route)

			defer func() {
				status := http.StatusOK
				if rw, ok := w.(*responseWriter); ok && rw.status != 0 {
					status = rw.status
				} else if rec := recover(); rec != nil {
					status = http.StatusInternalServerError
				}

				finalRoute := chi.RouteContext(r.Context()).RoutePattern()
				if finalRoute == "" {
					finalRoute = r.URL.Path
				}

				metrics.RequestFinished(
					r.Context(),
					r.Method,
					finalRoute,
					status,
					time.Since(start),
				)
			}()

			next.ServeHTTP(w, r)
		})
	}
}
