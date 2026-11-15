package db

import "errors"

var (
	ErrInvalidArgument   = errors.New("invalid argument")
	ErrDimensionMismatch = errors.New("dimension mismatch")
	ErrDatabaseClosed    = errors.New("database is closed")
	ErrUnavailable       = errors.New("database is unavailable")
	ErrNotFound          = errors.New("vector not found")
	ErrResourceExhausted = errors.New("resource exhausted")
)
