// Package config reads service settings from environment variables.
// Every setting has a safe default for local runs except secrets, which must
// be set explicitly (Must* functions stop the process when they are missing).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// String returns the variable or def when it is unset or empty.
func String(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// MustString returns the variable or exits when it is unset or empty.
func MustString(key string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		fmt.Fprintf(os.Stderr, "missing required environment variable %s\n", key)
		os.Exit(2)
	}
	return v
}

// Int returns the variable parsed as an int, or def.
func Int(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid integer in %s: %q\n", key, v)
		os.Exit(2)
	}
	return n
}

// Float returns the variable parsed as a float64, or def.
func Float(key string, def float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid number in %s: %q\n", key, v)
		os.Exit(2)
	}
	return f
}

// Bool returns the variable parsed as a bool, or def.
func Bool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid boolean in %s: %q\n", key, v)
		os.Exit(2)
	}
	return b
}

// Seconds reads a whole number of seconds and returns it as a duration.
func Seconds(key string, def int) time.Duration {
	return time.Duration(Int(key, def)) * time.Second
}

// Millis reads a whole number of milliseconds and returns it as a duration.
func Millis(key string, def int) time.Duration {
	return time.Duration(Int(key, def)) * time.Millisecond
}
