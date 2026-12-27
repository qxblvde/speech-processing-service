package application

import (
	"errors"
	"fmt"
)

var ErrEngineNotConfigured = errors.New("speech engine is not configured")

type RuntimeConfig struct {
	Engine string
}

type Composition struct {
	Engine Engine
}

// NewComposition is the composition root: adapters are registered here and
// the application layer receives only the selected port implementation.
func NewComposition(config RuntimeConfig, engines map[string]Engine) (*Composition, error) {
	if config.Engine == "" {
		return nil, ErrEngineNotConfigured
	}
	engine, ok := engines[config.Engine]
	if !ok || engine == nil {
		return nil, fmt.Errorf("unknown speech engine %q", config.Engine)
	}
	return &Composition{Engine: engine}, nil
}
