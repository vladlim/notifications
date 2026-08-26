package config

import (
	"errors"
	"fmt"
	"strings"
)

type ErrorOperation string

const (
	OperationRead     ErrorOperation = "read"
	OperationValidate ErrorOperation = "validate"
)

var (
	ErrNilConfig      = errors.New("config is nil")
	ErrEmptyValue     = errors.New("empty value")
	ErrIncorrectValue = errors.New("incorrect value")
)

// ConfigError adds configuration-specific context while preserving the
// original error for errors.Is and errors.As.
type ConfigError struct {
	Op     ErrorOperation
	Source string
	Field  string
	Err    error
}

func (e *ConfigError) Error() string {
	if e == nil {
		return "<nil>"
	}

	message := "config"

	if e.Op != "" {
		message += " " + string(e.Op)
	}

	if e.Source != "" {
		message += fmt.Sprintf(" %q", e.Source)
	}

	if e.Field != "" {
		message += fmt.Sprintf(" field %q", e.Field)
	}

	if e.Err != nil {
		message += ": " + e.Err.Error()
	}

	return message
}

func (e *ConfigError) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.Err
}

func validationError(field string, err error) error {
	return &ConfigError{
		Op:    OperationValidate,
		Field: field,
		Err:   err,
	}
}

func prefixField(prefix string, err error) error {
	if err == nil {
		return nil
	}

	var configErr *ConfigError
	if !errors.As(err, &configErr) {
		return &ConfigError{
			Op:    OperationValidate,
			Field: prefix,
			Err:   err,
		}
	}

	copy := *configErr
	copy.Field = joinField(prefix, configErr.Field)

	return &copy
}

func withSource(source string, err error) error {
	if err == nil {
		return nil
	}

	var configErr *ConfigError
	if !errors.As(err, &configErr) {
		return &ConfigError{
			Source: source,
			Err:    err,
		}
	}

	copy := *configErr
	copy.Source = source

	return &copy
}

func joinField(parts ...string) string {
	nonEmpty := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			nonEmpty = append(nonEmpty, part)
		}
	}

	return strings.Join(nonEmpty, ".")
}
