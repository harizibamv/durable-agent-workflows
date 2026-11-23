//go:build integration

// Package integration tests the system against real PostgreSQL and Redis servers.
package integration

import (
	"testing"

	kit "durable-agent-workflows/apps/backend/internal/testing"
)

func TestMain(m *testing.M) { kit.Main(m) }
