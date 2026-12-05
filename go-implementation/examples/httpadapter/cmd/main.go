package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
)

func main() {
	dsn := os.Getenv("ARGUS_DB_DSN")
	if dsn == "" {
		dsn = "postgresql://argus:argus@localhost:5432/argus_forge"
	}
	pgbouncer := os.Getenv("ARGUS_PGBOUNCER") == "1"
	settings := db.DefaultDatabaseSettings(core.NewSecretStr(dsn))
	settings.PgBouncerTransactionMode = pgbouncer
	if pgbouncer {
		useNull := false
		settings.UseNullPool = &useNull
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
