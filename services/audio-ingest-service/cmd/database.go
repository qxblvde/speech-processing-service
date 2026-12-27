package main

import (
	"crypto/tls"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Only the three authorization databases used by the audio source chain are
// affected. Validate the driver's parsed configuration, including host/TLS
// fallbacks, rather than assuming a DSN string proves server authentication.
func verifiedDatabaseConfig(dsn string) (*pgx.ConnConfig, error) {
	c, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid authorization database configuration")
	}
	configs := []*tls.Config{c.TLSConfig}
	for _, fallback := range c.Fallbacks {
		configs = append(configs, fallback.TLSConfig)
	}
	for _, config := range configs {
		if config == nil || config.InsecureSkipVerify || config.ServerName == "" {
			return nil, errors.New("authorization database requires verified TLS hostname on every connection; use sslmode=verify-full")
		}
		if config.MinVersion < tls.VersionTLS12 {
			config.MinVersion = tls.VersionTLS12
		}
	}
	return c, nil
}
