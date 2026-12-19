package trace

import (
	"errors"
	"fmt"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// newSinks builds every enabled sink. Each constructor returns (nil, nil)
// when its sink is disabled, so a fully disabled config yields no sinks.
func newSinks(cfg config.TracesConfig, logsDir string) ([]Sink, error) {
	var sinks []Sink
	fileSink, err := newFileSink(cfg.File, logsDir)
	if err != nil {
		return nil, fmt.Errorf("trace file sink: %w", err)
	}
	if fileSink != nil {
		sinks = append(sinks, fileSink)
	}
	postgresSink, errPostgres := newPostgresSink(cfg.Postgres)
	if errPostgres != nil {
		// Release the file sink that already opened; Join drops a nil close error.
		return nil, fmt.Errorf("trace postgres sink: %w", errors.Join(errPostgres, newFanOut(sinks).Close()))
	}
	if postgresSink != nil {
		sinks = append(sinks, postgresSink)
	}
	return sinks, nil
}
