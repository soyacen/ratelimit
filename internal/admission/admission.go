package admission

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	ErrLimited     = errors.New("rate limit exceeded")
	ErrUnavailable = errors.New("limiter unavailable")
)

// Request identifies the endpoint using a stable HTTP route or full RPC method.
type Request struct {
	Endpoint string
}

// Result is the transport-independent outcome of processing an admitted request.
type Result string

const (
	Success  Result = "success"
	Failure  Result = "failure"
	Canceled Result = "canceled"
	Panic    Result = "panic"
)

// Done completes a successful admission. A limiter may return nil when it
// does not need completion feedback.
type Done func(Result)

// Limiter decides whether a request may start. On success, the handler must
// use the returned context and call Done when it exits, including on panic.
type Limiter interface {
	Allow(context.Context, Request) (context.Context, Done, error)
}

func Limited(reason string) error {
	return fmt.Errorf("%w: %s", ErrLimited, reason)
}

// Once protects resource releases from repeated completion.
func Once(complete Done) Done {
	var once sync.Once
	return func(result Result) { once.Do(func() { complete(result) }) }
}
