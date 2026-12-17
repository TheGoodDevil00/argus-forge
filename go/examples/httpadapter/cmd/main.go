package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
)

func envIntOrDefault(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			return v
		}
	}
	return fallback
}

func envBoolOrDefault(key string, fallback bool) bool {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		switch strings.ToLower(raw) {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return fallback
}

func main() {
	dsn := os.Getenv("ARGUS_DB_DSN")
	if dsn == "" {
		dsn = "postgresql://argus:argus@localhost:5432/argus_forge"
	}
	pgbouncer := envBoolOrDefault("ARGUS_PGBOUNCER", false) || envBoolOrDefault("ARGUS_DB_PGBOUNCER_TRANSACTION_MODE", false)
	settings := db.DefaultDatabaseSettings(core.NewSecretStr(dsn))
	settings.PgBouncerTransactionMode = pgbouncer
	if pgbouncer {
		useNull := false
		settings.UseNullPool = &useNull
	}
	settings.PgBouncerPreparedStatements = envBoolOrDefault("ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS", settings.PgBouncerPreparedStatements)
	if v := envIntOrDefault("ARGUS_DB_STATEMENT_TIMEOUT_MS", -1); v >= 0 {
		settings.StatementTimeoutMS = v
	}
	if v := envIntOrDefault("ARGUS_DB_LOCK_TIMEOUT_MS", -1); v >= 0 {
		settings.LockTimeoutMS = v
	}
	if v := envIntOrDefault("ARGUS_POOL_SIZE", envIntOrDefault("ARGUS_DB_POOL_SIZE", -1)); v >= 1 {
		settings.PoolSize = v
		minConns := v
		settings.MinConns = &minConns
	}
	if v := envIntOrDefault("ARGUS_MAX_OVERFLOW", envIntOrDefault("ARGUS_DB_MAX_OVERFLOW", -1)); v >= 0 {
		settings.MaxOverflow = v
	}

	engine, err := db.NewDatabaseEngine(settings, "postgres", nil, nil, nil)
	if err != nil {
		log.Fatal(err)
	}
	app, err := httpadapter.NewOrdersApp(engine)
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	if err := app.Startup(ctx); err != nil {
		log.Fatal(err)
	}

	addr := os.Getenv("ARGUS_HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           app.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("Argus Forge Go OrdersApp listening on %s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	_ = app.Shutdown(shutCtx)
}
