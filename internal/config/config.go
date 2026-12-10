package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTP            HTTPConfig
	GRPC            GRPCConfig
	Database        DatabaseConfig
	LogLevel        string
	ShutdownTimeout time.Duration
	OTLPEndpoint    string
	OTLPProtocol    string
	ServiceName     string
	BrokerBrokers   []string
	TripEventsTopic string

	PositionCheckInterval time.Duration
	PositionStaleAfter    time.Duration
	PositionWorkers       int32
	PositionQueueSize     int32
	PushGRPCAddr          string
	PushRequestTimeout    time.Duration

	TripCommandsTopic    string
	TripCommandsDLQTopic string
	ConsumerGroup        string
}

type HTTPConfig struct {
	Addr              string
	ReadTimeout       time.Duration
	ReadHeaderTimeout time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

type DatabaseConfig struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
}

type GRPCConfig struct {
	Addr string
}

func Load() (Config, error) {
	dbURL, err := getRequiredEnv("DATABASE_URL")
	if err != nil {
		return Config{}, err
	}

	shutdownTimeout, err := getPositiveDurationEnv("SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	readTimeout, err := getPositiveDurationEnv("HTTP_READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	readHeaderTimeout, err := getPositiveDurationEnv("HTTP_READ_HEADER_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	writeTimeout, err := getPositiveDurationEnv("HTTP_WRITE_TIMEOUT", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	idleTimeout, err := getPositiveDurationEnv("HTTP_IDLE_TIMEOUT", 60*time.Second)
	if err != nil {
		return Config{}, err
	}

	maxConnLifetime, err := getPositiveDurationEnv("DATABASE_MAX_CONN_LIFETIME", 30*time.Minute)
	if err != nil {
		return Config{}, err
	}

	maxConnIdleTime, err := getPositiveDurationEnv("DATABASE_MAX_CONN_IDLE_TIME", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}

	connectTimeout, err := getPositiveDurationEnv("DATABASE_CONNECT_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	queryTimeout, err := getPositiveDurationEnv("DATABASE_QUERY_TIMEOUT", 3*time.Second)
	if err != nil {
		return Config{}, err
	}

	maxConns, err := getInt32Env("DATABASE_MAX_CONNS", 10)
	if err != nil {
		return Config{}, err
	}

	minConns, err := getInt32Env("DATABASE_MIN_CONNS", 2)
	if err != nil {
		return Config{}, err
	}

	if maxConns <= 0 {
		return Config{}, fmt.Errorf("DATABASE_MAX_CONNS must be positive")
	}

	if minConns <= 0 {
		return Config{}, fmt.Errorf("DATABASE_MIN_CONNS must be positive")
	}

	if minConns > maxConns {
		return Config{}, fmt.Errorf("DATABASE_MIN_CONNS must be less than or equal to DATABASE_MAX_CONNS")
	}

	posCheckInterval, err := getPositiveDurationEnv("POSITION_CHECK_INTERVAL", 30*time.Second)
	if err != nil {
		return Config{}, err
	}

	posStaleAfter, err := getPositiveDurationEnv("POSITION_STALE_AFTER", 60*time.Second)
	if err != nil {
		return Config{}, err
	}

	posWorkers, err := getInt32Env("POSITION_WORKERS", 4)
	if err != nil {
		return Config{}, err
	}

	posQueueSize, err := getInt32Env("POSITION_QUEUE_SIZE", 100)
	if err != nil {
		return Config{}, err
	}

	if posWorkers <= 0 {
		return Config{}, fmt.Errorf("POSITION_WORKERS must be positive")
	}

	if posQueueSize <= 0 {
		return Config{}, fmt.Errorf("POSITION_QUEUE_SIZE must be positive")
	}

	pushTimeout, err := getPositiveDurationEnv("PUSH_REQUEST_TIMEOUT", time.Second)
	if err != nil {
		return Config{}, err
	}

	brokerBrokers := strings.Split(
		getStringEnv("BROKER_BROKERS", "localhost:19092"),
		",",
	)

	for i := range brokerBrokers {
		brokerBrokers[i] = strings.TrimSpace(brokerBrokers[i])
		if brokerBrokers[i] == "" {
			return Config{}, fmt.Errorf("BROKER_BROKERS contains an empty address")
		}
	}

	tripEventsTopic := getStringEnv("TRIP_EVENTS_TOPIC", "trip.events.v1")
	tripCommandsTopic := getStringEnv("TRIP_COMMANDS_TOPIC", "trip.commands.v1")
	tripCommandsDLQTopic := getStringEnv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq")
	consumerGroup := getStringEnv("CONSUMER_GROUP", "trip-service")
	return Config{
		HTTP: HTTPConfig{
			Addr:              getStringEnv("HTTP_ADDR", ":8080"),
			ReadTimeout:       readTimeout,
			ReadHeaderTimeout: readHeaderTimeout,
			WriteTimeout:      writeTimeout,
			IdleTimeout:       idleTimeout,
		},
		GRPC: GRPCConfig{
			Addr: getStringEnv("GRPC_ADDR", ":9090"),
		},
		Database: DatabaseConfig{
			URL:             dbURL,
			MaxConns:        maxConns,
			MinConns:        minConns,
			MaxConnLifetime: maxConnLifetime,
			MaxConnIdleTime: maxConnIdleTime,
			ConnectTimeout:  connectTimeout,
			QueryTimeout:    queryTimeout,
		},
		LogLevel:        getStringEnv("LOG_LEVEL", "info"),
		OTLPEndpoint:    getStringEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
		OTLPProtocol:    getStringEnv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
		ServiceName:     getStringEnv("OTEL_SERVICE_NAME", "trip-service"),
		ShutdownTimeout: shutdownTimeout,

		PositionCheckInterval: posCheckInterval,
		PositionStaleAfter:    posStaleAfter,
		PositionWorkers:       posWorkers,
		PositionQueueSize:     posQueueSize,
		PushGRPCAddr:          getStringEnv("PUSH_GRPC_ADDR", "localhost:9095"),
		PushRequestTimeout:    pushTimeout,
		BrokerBrokers:         brokerBrokers,
		TripEventsTopic:       tripEventsTopic,
		TripCommandsTopic:     tripCommandsTopic,
		TripCommandsDLQTopic:  tripCommandsDLQTopic,
		ConsumerGroup:         consumerGroup,
	}, nil
}

func getRequiredEnv(name string) (string, error) {
	value := os.Getenv(name)
	if value == "" {
		return "", fmt.Errorf("required environment variable %s is not set", name)
	}
	return value, nil
}

func getStringEnv(name, defaultVal string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return defaultVal
}

func getPositiveDurationEnv(name string, defaultVal time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultVal, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid duration in %s: %w", name, err)
	}

	if duration <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}

	return duration, nil
}

func getInt32Env(name string, defaultVal int32) (int32, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultVal, nil
	}

	number, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid integer in %s: %w", name, err)
	}

	return int32(number), nil
}
