package config

import "testing"

func TestTracesConfigParsesFromV8ObservabilityPath(t *testing.T) {
	raw := `config-version: 8
observability:
  traces:
    file:
      enabled: true
      dir: /var/traces
      max-age-days: 7
      max-total-size-mb: 512
    postgres:
      enabled: true
      dsn-env: TRACE_PG_DSN
      max-age-days: 30
`
	cfg, err := ParseConfigBytes([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := TracesConfig{
		File:     TraceFileSinkConfig{Enabled: true, Dir: "/var/traces", MaxAgeDays: 7, MaxTotalSizeMB: 512},
		Postgres: TracePostgresSinkConfig{Enabled: true, DSNEnv: "TRACE_PG_DSN", MaxAgeDays: 30},
	}
	if cfg.Traces != want {
		t.Fatalf("traces = %+v, want %+v", cfg.Traces, want)
	}
}

func TestTracesConfigDisabledWhenBlockAbsent(t *testing.T) {
	cfg, err := ParseConfigBytes([]byte("config-version: 8\nserver: {port: 8317}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Traces != (TracesConfig{}) {
		t.Fatalf("traces = %+v, want every sink disabled", cfg.Traces)
	}
}
