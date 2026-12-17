package db

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DatabaseSettings configures PostgreSQL and PgBouncer connection pooling and timeouts.
type DatabaseSettings struct {
	DSN                         core.SecretStr
	PoolSize                    int
	MaxOverflow                 int
	PoolTimeoutSeconds          float64
	PoolRecycleSeconds          int
	PoolPrePing                 bool
	StatementTimeoutMS          int
	LockTimeoutMS               int
	ApplicationName             string
	PgBouncerTransactionMode    bool
	UseNullPool                 *bool
	PgBouncerPreparedStatements bool
	StatementCacheSize          int
	PreparedStatementCacheSize  int
	MinConns                    *int
}

// DefaultDatabaseSettings applies Argus Forge defaults to DatabaseSettings.
func DefaultDatabaseSettings(dsn core.SecretStr) DatabaseSettings {
	return DatabaseSettings{
		DSN:                        dsn,
		PoolSize:                   10,
		MaxOverflow:                10,
		PoolTimeoutSeconds:         10.0,
		PoolRecycleSeconds:         1800,
		PoolPrePing:                true,
		StatementTimeoutMS:         15_000,
		LockTimeoutMS:              5_000,
		ApplicationName:            "argus-forge",
		StatementCacheSize:         100,
		PreparedStatementCacheSize: 100,
	}
}

// Validate checks DatabaseSettings invariants.
func (s *DatabaseSettings) Validate() error {
	if !s.DSN.IsSet() {
		return core.ConfigurationError("Database DSN must be non-empty", nil)
	}
	if s.PoolSize < 1 {
		return core.ConfigurationError("pool_size must be >= 1", map[string]any{"pool_size": s.PoolSize})
	}
	if s.MaxOverflow < 0 {
		return core.ConfigurationError("max_overflow must be >= 0", map[string]any{"max_overflow": s.MaxOverflow})
	}
	if math.IsNaN(s.PoolTimeoutSeconds) || math.IsInf(s.PoolTimeoutSeconds, 0) || s.PoolTimeoutSeconds <= 0 {
		return core.ConfigurationError("pool_timeout_seconds must be a finite number > 0", map[string]any{
			"pool_timeout_seconds": s.PoolTimeoutSeconds,
		})
	}
	if s.StatementTimeoutMS < 0 || s.LockTimeoutMS < 0 {
		return core.ConfigurationError("statement_timeout_ms and lock_timeout_ms must be >= 0", nil)
	}
	if s.StatementCacheSize < 0 || s.PreparedStatementCacheSize < 0 {
		return core.ConfigurationError("Prepared statement cache sizes must be >= 0", nil)
	}
	if s.ApplicationName == "" {
		s.ApplicationName = "argus-forge"
	}
	return nil
}

// DatabaseSettingsFromEnv loads DatabaseSettings from environment variables (default prefix ARGUS_DB_).
func DatabaseSettingsFromEnv(env map[string]string, prefix string) (DatabaseSettings, error) {
	if prefix == "" {
		prefix = "ARGUS_DB_"
	}
	reader := core.NewEnvReader(env, prefix)
	dsn, err := reader.RequireSecret("DSN")
	if err != nil {
		return DatabaseSettings{}, err
	}
	one := 1
	zero := 0
	minTimeout := 0.001

	poolSize, err := reader.GetInt("POOL_SIZE", 10, &one)
	if err != nil {
		return DatabaseSettings{}, err
	}
	maxOverflow, err := reader.GetInt("MAX_OVERFLOW", 10, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}
	poolTimeout, err := reader.GetFloat("POOL_TIMEOUT_SECONDS", 10.0, &minTimeout)
	if err != nil {
		return DatabaseSettings{}, err
	}
	poolRecycle, err := reader.GetInt("POOL_RECYCLE_SECONDS", 1800, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}
	prePing, err := reader.GetBool("POOL_PRE_PING", true)
	if err != nil {
		return DatabaseSettings{}, err
	}
	stmtTimeout, err := reader.GetInt("STATEMENT_TIMEOUT_MS", 15_000, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}
	lockTimeout, err := reader.GetInt("LOCK_TIMEOUT_MS", 5_000, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}
	pgbouncer, err := reader.GetBool("PGBOUNCER_TRANSACTION_MODE", false)
	if err != nil {
		return DatabaseSettings{}, err
	}
	useNullPool, err := reader.GetOptionalBool("USE_NULL_POOL")
	if err != nil {
		return DatabaseSettings{}, err
	}
	pgbPrep, err := reader.GetBool("PGBOUNCER_PREPARED_STATEMENTS", false)
	if err != nil {
		return DatabaseSettings{}, err
	}
	stmtCache, err := reader.GetInt("STATEMENT_CACHE_SIZE", 100, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}
	prepCache, err := reader.GetInt("PREPARED_STATEMENT_CACHE_SIZE", 100, &zero)
	if err != nil {
		return DatabaseSettings{}, err
	}

	cfg := DatabaseSettings{
		DSN:                         dsn,
		PoolSize:                    poolSize,
		MaxOverflow:                 maxOverflow,
		PoolTimeoutSeconds:          poolTimeout,
		PoolRecycleSeconds:          poolRecycle,
		PoolPrePing:                 prePing,
		StatementTimeoutMS:          stmtTimeout,
		LockTimeoutMS:               lockTimeout,
		ApplicationName:             reader.GetStr("APPLICATION_NAME", "argus-forge"),
		PgBouncerTransactionMode:    pgbouncer,
		UseNullPool:                 useNullPool,
		PgBouncerPreparedStatements: pgbPrep,
		StatementCacheSize:          stmtCache,
		PreparedStatementCacheSize:  prepCache,
	}
	if err := cfg.Validate(); err != nil {
		return DatabaseSettings{}, err
	}
	return cfg, nil
}

// NormalizeDSN converts SQLAlchemy-style DSNs (postgresql+asyncpg://...) into standard pgx DSNs.
func NormalizeDSN(raw string) string {
	return strings.Replace(raw, "postgresql+asyncpg://", "postgresql://", 1)
}

// DatabaseEngine manages a pgxpool.Pool with PgBouncer transaction-mode awareness and Lifecycle support.
type DatabaseEngine struct {
	name                string
	settings            DatabaseSettings
	healthTimeout       float64
	clock               core.Clock
	metrics             core.Metrics
	pool                *pgxpool.Pool
	pgbouncerTimeoutSQL string
}

// NewDatabaseEngine validates settings and constructs a DatabaseEngine (call Start to connect).
func NewDatabaseEngine(
	settings DatabaseSettings,
	name string,
	healthTimeoutSeconds *float64,
	clock core.Clock,
	metrics core.Metrics,
) (*DatabaseEngine, error) {
	if err := settings.Validate(); err != nil {
		return nil, err
	}
	if name == "" {
		name = "postgres"
	}
	ht := 2.0
	if healthTimeoutSeconds != nil {
		if math.IsNaN(*healthTimeoutSeconds) || math.IsInf(*healthTimeoutSeconds, 0) || *healthTimeoutSeconds <= 0 {
			return nil, core.ConfigurationError("health_timeout_seconds must be > 0", nil)
		}
		ht = *healthTimeoutSeconds
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}

	var timeoutSQL string
	if settings.PgBouncerTransactionMode {
		var clauses []string
		if settings.StatementTimeoutMS > 0 {
			clauses = append(clauses, fmt.Sprintf("set_config('statement_timeout', '%d', true)", settings.StatementTimeoutMS))
		}
		if settings.LockTimeoutMS > 0 {
			clauses = append(clauses, fmt.Sprintf("set_config('lock_timeout', '%d', true)", settings.LockTimeoutMS))
		}
		if len(clauses) > 0 {
			timeoutSQL = "SELECT " + strings.Join(clauses, ", ")
		}
	}

	return &DatabaseEngine{
		name:                name,
		settings:            settings,
		healthTimeout:       ht,
		clock:               clock,
		metrics:             metrics,
		pgbouncerTimeoutSQL: timeoutSQL,
	}, nil
}

func (e *DatabaseEngine) Name() string                { return e.name }
func (e *DatabaseEngine) Pool() *pgxpool.Pool         { return e.pool }
func (e *DatabaseEngine) Settings() DatabaseSettings  { return e.settings }
func (e *DatabaseEngine) PgBouncerTimeoutSQL() string { return e.pgbouncerTimeoutSQL }
func (e *DatabaseEngine) AcquireTimeout() time.Duration {
	if e.settings.PoolTimeoutSeconds <= 0 {
		return 0
	}
	return time.Duration(e.settings.PoolTimeoutSeconds * float64(time.Second))
}

func (e *DatabaseEngine) buildPoolConfig() (*pgxpool.Config, error) {
	dsn := NormalizeDSN(e.settings.DSN.SecretValue())
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, core.ConfigurationError(fmt.Sprintf("Invalid PostgreSQL DSN: %v", err), nil)
	}

	useNullPool := e.settings.PgBouncerTransactionMode
	if e.settings.UseNullPool != nil {
		useNullPool = *e.settings.UseNullPool
	}
	disablePrep := e.settings.PgBouncerTransactionMode && !e.settings.PgBouncerPreparedStatements

	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = e.settings.ApplicationName
	if !e.settings.PgBouncerTransactionMode {
		if e.settings.StatementTimeoutMS > 0 {
			cfg.ConnConfig.RuntimeParams["statement_timeout"] = strconv.Itoa(e.settings.StatementTimeoutMS)
		}
		if e.settings.LockTimeoutMS > 0 {
			cfg.ConnConfig.RuntimeParams["lock_timeout"] = strconv.Itoa(e.settings.LockTimeoutMS)
		}
	}

	if disablePrep {
		// QueryExecModeCacheDescribe caches statement descriptions on the client and runs unnamed statements
		// in 1 binary-protocol round-trip without server-side prepared statements (PgBouncer transaction-mode safe).
		cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
		cfg.ConnConfig.StatementCacheCapacity = 0
		cfg.ConnConfig.DescriptionCacheCapacity = e.settings.PreparedStatementCacheSize
	} else {
		cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
		cfg.ConnConfig.StatementCacheCapacity = e.settings.StatementCacheSize
		cfg.ConnConfig.DescriptionCacheCapacity = e.settings.PreparedStatementCacheSize
	}

	totalMax := int32(e.settings.PoolSize + e.settings.MaxOverflow)
	if totalMax < 1 {
		totalMax = 1
	}
	cfg.MaxConns = totalMax
	if e.settings.PoolTimeoutSeconds > 0 {
		cfg.ConnConfig.ConnectTimeout = time.Duration(e.settings.PoolTimeoutSeconds * float64(time.Second))
	}
	if e.settings.PoolRecycleSeconds > 0 {
		cfg.MaxConnLifetime = time.Duration(e.settings.PoolRecycleSeconds) * time.Second
	}

	if e.settings.PoolPrePing && !e.settings.PgBouncerTransactionMode && !useNullPool {
		pingTimeout := cfg.ConnConfig.ConnectTimeout
		cfg.BeforeAcquire = func(pingCtx context.Context, conn *pgx.Conn) bool {
			if pingTimeout > 0 {
				var cancel context.CancelFunc
				pingCtx, cancel = context.WithTimeout(pingCtx, pingTimeout)
				defer cancel()
			}
			return conn.Ping(pingCtx) == nil
		}
	}

	if useNullPool {
		cfg.MinConns = 0
		cfg.AfterRelease = func(*pgx.Conn) bool { return false }
	} else if e.settings.MinConns != nil {
		cfg.MinConns = int32(*e.settings.MinConns)
	} else {
		cfg.MinConns = 0
	}

	return cfg, nil
}

// Start creates the pool and verifies database connectivity.
func (e *DatabaseEngine) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if e.pool == nil {
		cfg, err := e.buildPoolConfig()
		if err != nil {
			return err
		}
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			return core.ExternalDependencyError(fmt.Sprintf("Failed to create Postgres pool: %v", err), nil, nil, err)
		}
		e.pool = pool
	}
	_, err := resilience.RunWithTimeout(ctx, &e.healthTimeout, nil, e.clock, e.metrics, func(c context.Context) (struct{}, error) {
		return struct{}{}, e.Ping(c)
	})
	if err != nil {
		return err
	}
	// Pre-warm MinConns synchronously if configured so initial traffic does not incur handshake latency.
	if e.settings.MinConns != nil && *e.settings.MinConns > 0 {
		target := *e.settings.MinConns
		conns := make([]*pgxpool.Conn, 0, target)
		for i := 0; i < target; i++ {
			conn, acqErr := e.pool.Acquire(ctx)
			if acqErr != nil {
				break
			}
			conns = append(conns, conn)
		}
		for _, conn := range conns {
			conn.Release()
		}
	}
	return nil
}

// Stop closes all pool connections.
func (e *DatabaseEngine) Stop(_ context.Context) error {
	if e.pool != nil {
		e.pool.Close()
		e.pool = nil
	}
	return nil
}

// Ping executes SELECT 1 to verify DB connectivity.
func (e *DatabaseEngine) Ping(ctx context.Context) error {
	if e.pool == nil {
		return core.ConfigurationError("DatabaseEngine has not been started", nil)
	}
	var one int
	if err := e.pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return core.ExternalDependencyError(fmt.Sprintf("Postgres ping failed: %v", err), nil, nil, err)
	}
	return nil
}

// HealthCheck probes database connectivity and returns pool saturation details.
func (e *DatabaseEngine) HealthCheck(ctx context.Context) core.HealthReport {
	if ctx == nil {
		ctx = context.Background()
	}
	_, err := resilience.RunWithTimeout(ctx, &e.healthTimeout, nil, e.clock, e.metrics, func(c context.Context) (struct{}, error) {
		return struct{}{}, e.Ping(c)
	})
	if err != nil {
		return core.NewHealthReport(e.name, core.HealthUnhealthy, map[string]any{
			"error": err.Error(),
		})
	}
	stat := e.pool.Stat()
	return core.NewHealthReport(e.name, core.HealthHealthy, map[string]any{
		"ok":          true,
		"total_conns": stat.TotalConns(),
		"idle_conns":  stat.IdleConns(),
		"acquired":    stat.AcquiredConns(),
		"max_conns":   stat.MaxConns(),
	})
}
