package process

import (
	"errors"
	"time"
)

type stopNotSentError struct{ cause error }

func (err stopNotSentError) Error() string        { return err.cause.Error() }
func (err stopNotSentError) Unwrap() error        { return err.cause }
func (err stopNotSentError) StopWasNotSent() bool { return true }

func StopWasNotSent(err error) bool {
	var known interface{ StopWasNotSent() bool }
	return errors.As(err, &known) && known.StopWasNotSent()
}

const contextTimeout = 10 * time.Second

// Process is an arbitrary process that can be started or stopped
type Process interface {
	Start() error
	Stop() error
	IsRunning() (bool, error)
}
