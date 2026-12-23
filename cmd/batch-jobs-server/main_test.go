package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeraldoalday/batch-jobs/internal/queue/sqlite"
)

func TestParseLevelAcceptsEveryNamedLevel(t *testing.T) {
	cases := map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}
	for s, want := range cases {
		if got := parseLevel(s); got != want {
			t.Errorf("parseLevel(%q) = %v, want %v", s, got, want)
		}
	}
}

func TestParseLevelDefaultsToInfoOnGarbage(t *testing.T) {
	if got := parseLevel("not-a-level"); got != slog.LevelInfo {
		t.Errorf("parseLevel(garbage) = %v, want %v", got, slog.LevelInfo)
	}
}

func TestRequireMigratedSchemaOnFreshDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")

	// A path that does not exist yet has nothing applied, so every
	// migration this binary knows about is pending.
	if err := requireMigratedSchema(path); err == nil {
		t.Fatal("requireMigratedSchema on an unmigrated database = nil error, want one naming pending migrations")
	}
}

func TestRequireMigratedSchemaAfterOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")

	// sqlite.Open applies every pending migration itself, so a database
	// it just created should report nothing left to do.
	q, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer q.Close()

	if err := requireMigratedSchema(path); err != nil {
		t.Errorf("requireMigratedSchema on a freshly migrated database: %v", err)
	}
}

func TestBuildVersionNamesTheBinary(t *testing.T) {
	got := buildVersion()
	if !strings.HasPrefix(got, "batch-jobs-server ") {
		t.Fatalf("buildVersion() = %q, want it to start with the binary name", got)
	}
	if strings.TrimPrefix(got, "batch-jobs-server ") == "" {
		t.Fatalf("buildVersion() = %q, want a version after the name", got)
	}
}

func TestNewLogHandlerJSONEmitsParseableRecords(t *testing.T) {
	var buf bytes.Buffer
	h, err := newLogHandler(&buf, "json", slog.LevelInfo)
	if err != nil {
		t.Fatalf("newLogHandler(json): %v", err)
	}
	slog.New(h).Info("hello", "k", "v")

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("output %q is not JSON: %v", buf.String(), err)
	}
	if rec["msg"] != "hello" || rec["k"] != "v" {
		t.Errorf("record = %v, want msg=hello k=v", rec)
	}
}

func TestNewLogHandlerTextIsNotJSON(t *testing.T) {
	var buf bytes.Buffer
	h, err := newLogHandler(&buf, "text", slog.LevelInfo)
	if err != nil {
		t.Fatalf("newLogHandler(text): %v", err)
	}
	slog.New(h).Info("hello")
	if !strings.Contains(buf.String(), "msg=hello") {
		t.Errorf("output %q, want key=value text", buf.String())
	}
}

func TestNewLogHandlerRejectsUnknownFormat(t *testing.T) {
	if _, err := newLogHandler(&bytes.Buffer{}, "xml", slog.LevelInfo); err == nil {
		t.Fatal("newLogHandler(xml) = nil error, want one naming the valid formats")
	}
}
