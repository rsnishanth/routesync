package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	direction := "up"
	if len(os.Args) > 1 {
		direction = strings.ToLower(os.Args[1])
	}

	if direction != "up" && direction != "down" {
		return fmt.Errorf("unknown direction %q (expected up, or down for local development only with APP_ENV=development)", direction)
	}
	if direction == "down" && os.Getenv("APP_ENV") != "development" {
		return errors.New("migrate down is for local development only; set APP_ENV=development to run it")
	}

	dsn := strings.TrimSpace(os.Getenv("POSTGRES_DSN"))
	if dsn == "" {
		return errors.New("POSTGRES_DSN is required")
	}

	migrateURL, err := toPgx5URL(dsn)
	if err != nil {
		return err
	}

	m, err := migrate.New("file://migrations", migrateURL)
	if err != nil {
		return fmt.Errorf("init migrate: %w", err)
	}
	defer func() {
		_, _ = m.Close()
	}()

	switch direction {
	case "up":
		err := m.Up()
		if err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return fmt.Errorf("migrate up: %w", err)
		}
		if errors.Is(err, migrate.ErrNoChange) {
			fmt.Println("migrations: no change")
		} else {
			fmt.Println("migrations: applied up")
		}
	case "down":
		err := m.Down()
		if err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return fmt.Errorf("migrate down: %w", err)
		}
		if errors.Is(err, migrate.ErrNoChange) {
			fmt.Println("migrations: no change")
		} else {
			fmt.Println("migrations: applied down")
		}
	}

	return nil
}

func toPgx5URL(dsn string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" {
		return "", errors.New("POSTGRES_DSN must be a valid postgres:// or postgresql:// URL")
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" && u.Scheme != "pgx5" {
		return "", fmt.Errorf("unsupported POSTGRES_DSN scheme %q", u.Scheme)
	}
	u.Scheme = "pgx5"
	return u.String(), nil
}
