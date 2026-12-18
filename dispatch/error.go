package dispatch

import (
	"context"
	"errors"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/status"
	"net/http"
	"strings"
)

const notFoundFragment = "not found"

// IsContextError returns true if err is context releated
func IsContextError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "context")
}

// IsNotFound returns true if not found
func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	if apiError, ok := err.(*googleapi.Error); ok {
		if apiError.Code == http.StatusNotFound {
			return true
		}
	}
	return strings.Contains(err.Error(), notFoundFragment)
}

func dispatchContextErr(ctx context.Context) error {
	if context.Cause(ctx) == errDispatchBudget {
		return nil
	}
	return ctx.Err()
}

func isDispatchCancellation(ctx context.Context, err error) bool {
	cancelled := ctx.Err()
	return cancelled != nil && err != nil && (errors.Is(err, cancelled) ||
		strings.Contains(err.Error(), cancelled.Error()) || status.Code(err) == status.FromContextError(cancelled).Code())
}
