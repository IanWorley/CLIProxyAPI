package config

// TracesConfig configures the optional agent-trace sinks under observability.traces.
// Every sink is disabled by default.
type TracesConfig struct {
	File     TraceFileSinkConfig     `yaml:"file" json:"file"`
	Postgres TracePostgresSinkConfig `yaml:"postgres" json:"postgres"`
}

// TraceFileSinkConfig configures the daily JSONL trace files.
type TraceFileSinkConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
	// Dir holds the trace files. Empty means <logs dir>/traces.
	Dir string `yaml:"dir" json:"dir"`
	// MaxAgeDays deletes files older than this many days. 0 keeps them forever.
	MaxAgeDays int `yaml:"max-age-days" json:"max-age-days"`
	// MaxTotalSizeMB deletes the oldest files once the total exceeds this size. 0 is unlimited.
	MaxTotalSizeMB int `yaml:"max-total-size-mb" json:"max-total-size-mb"`
}

// TracePostgresSinkConfig configures the Postgres trace sink.
type TracePostgresSinkConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
	// DSNEnv is the name of the environment variable that holds the DSN,
	// so the secret never lives in config.yaml.
	DSNEnv string `yaml:"dsn-env" json:"dsn-env"`
	// MaxAgeDays deletes rows older than this many days. 0 never deletes.
	MaxAgeDays int `yaml:"max-age-days" json:"max-age-days"`
}
