package csi

import (
	"context"
	"errors"
	"net/http"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// apiError turns an error of the API into a gRPC status.
//
// The code matters for safety. The sidecars take Canceled, DeadlineExceeded,
// Unavailable and Aborted to mean "this may still happen" and keep asking;
// every other code means that nothing was created, so a volume or snapshot that
// may exist must never be reported with one of those.
func apiError(err error, what string) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(errorCode(err), "%s: %v", what, err)
}

func errorCode(err error) codes.Code {
	var api *manageit.APIError
	var request *manageit.RequestError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		return codes.Canceled
	case manageit.IsOutcomeUnknown(err):
		return codes.Aborted
	case errors.As(err, &request):
		return codes.Unavailable
	case !errors.As(err, &api):
		return codes.Internal
	}
	switch api.StatusCode {
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	case http.StatusPaymentRequired:
		return codes.FailedPrecondition
	case http.StatusNotFound:
		if manageit.IsNotFound(err) {
			return codes.NotFound
		}
		return codes.Unavailable
	case http.StatusConflict:
		return codes.Aborted
	case http.StatusUnprocessableEntity:
		// Without field messages it is a quota or a refusal of the platform,
		// which may well pass later.
		if len(api.Errors) > 0 {
			return codes.InvalidArgument
		}
		return codes.ResourceExhausted
	case http.StatusTooManyRequests:
		return codes.Unavailable
	}
	if api.StatusCode >= http.StatusInternalServerError {
		return codes.Unavailable
	}
	return codes.Internal
}

// stillPending reports an error that follows the creation of something: the
// caller must keep asking about it.
func stillPending(err error, what string) error {
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Aborted:
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "%s is not ready yet", what)
	}
	return status.Errorf(codes.Aborted, "%s is not ready yet: %v", what, err)
}

// createError turns a failed cloud.Create into a gRPC status.
func createError(err error, what string) error {
	var after *cloud.AfterCreateError
	switch {
	case errors.As(err, &after):
		return stillPending(apiError(err, what), what)
	case errors.Is(err, cloud.ErrStaleReplay):
		return status.Errorf(codes.Aborted, "%s: %v", what, err)
	}
	return apiError(err, what)
}
