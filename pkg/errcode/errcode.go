package errcode

import (
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AppError represents a domain error that maps cleanly to HTTP and gRPC responses.
type AppError struct {
	Code       int    `json:"code"`
	Message    string `json:"message"`
	HTTPStatus int    `json:"-"`
	GRPCCode   codes.Code `json:"-"`
	Cause      error  `json:"-"`
}

func (e *AppError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%d] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%d] %s", e.Code, e.Message)
}

func (e *AppError) Unwrap() error {
	return e.Cause
}

func (e *AppError) WithCause(err error) *AppError {
	cp := *e
	cp.Cause = err
	return &cp
}

func (e *AppError) WithMessage(msg string) *AppError {
	cp := *e
	cp.Message = msg
	return &cp
}

var (
	OK = &AppError{
		Code: 0, Message: "ok", HTTPStatus: http.StatusOK, GRPCCode: codes.OK,
	}
	ErrInvalidParam = &AppError{
		Code: 40001, Message: "invalid request parameter", HTTPStatus: http.StatusBadRequest, GRPCCode: codes.InvalidArgument,
	}
	ErrInvalidSignature = &AppError{
		Code: 40002, Message: "invalid or expired callback signature", HTTPStatus: http.StatusUnauthorized, GRPCCode: codes.Unauthenticated,
	}
	ErrUnauthorized = &AppError{
		Code: 40101, Message: "unauthorized", HTTPStatus: http.StatusUnauthorized, GRPCCode: codes.Unauthenticated,
	}
	ErrForbidden = &AppError{
		Code: 40301, Message: "forbidden", HTTPStatus: http.StatusForbidden, GRPCCode: codes.PermissionDenied,
	}
	ErrNotFound = &AppError{
		Code: 40401, Message: "resource not found", HTTPStatus: http.StatusNotFound, GRPCCode: codes.NotFound,
	}
	ErrConflict = &AppError{
		Code: 40901, Message: "resource conflict", HTTPStatus: http.StatusConflict, GRPCCode: codes.AlreadyExists,
	}
	ErrInsufficientFunds = &AppError{
		Code: 40902, Message: "insufficient account balance", HTTPStatus: http.StatusConflict, GRPCCode: codes.FailedPrecondition,
	}
	ErrInvalidTransition = &AppError{
		Code: 40903, Message: "invalid order state transition", HTTPStatus: http.StatusConflict, GRPCCode: codes.FailedPrecondition,
	}
	ErrOptimisticLock = &AppError{
		Code: 40904, Message: "concurrent modification conflict, please retry", HTTPStatus: http.StatusConflict, GRPCCode: codes.Aborted,
	}
	ErrRateLimited = &AppError{
		Code: 42901, Message: "too many requests", HTTPStatus: http.StatusTooManyRequests, GRPCCode: codes.ResourceExhausted,
	}
	ErrUpstreamTimeout = &AppError{
		Code: 50401, Message: "upstream service timeout", HTTPStatus: http.StatusGatewayTimeout, GRPCCode: codes.DeadlineExceeded,
	}
	ErrInternal = &AppError{
		Code: 50001, Message: "internal server error", HTTPStatus: http.StatusInternalServerError, GRPCCode: codes.Internal,
	}
)

// ToGRPCStatus converts a domain error into a gRPC status error.
func ToGRPCStatus(err error) error {
	if err == nil {
		return nil
	}
	var appErr *AppError
	if errors.As(err, &appErr) {
		return status.Error(appErr.GRPCCode, appErr.Message)
	}
	return status.Error(codes.Internal, err.Error())
}

// FromGRPCStatus maps a gRPC status error back into a domain AppError.
func FromGRPCStatus(err error) *AppError {
	if err == nil {
		return nil
	}
	var appErr *AppError
	if errors.As(err, &appErr) {
		return appErr
	}
	st, ok := status.FromError(err)
	if !ok {
		return ErrInternal.WithCause(err)
	}
	switch st.Code() {
	case codes.InvalidArgument:
		return ErrInvalidParam.WithMessage(st.Message()).WithCause(err)
	case codes.NotFound:
		return ErrNotFound.WithMessage(st.Message()).WithCause(err)
	case codes.AlreadyExists:
		return ErrConflict.WithMessage(st.Message()).WithCause(err)
	case codes.FailedPrecondition:
		if st.Message() == ErrInsufficientFunds.Message {
			return ErrInsufficientFunds.WithCause(err)
		}
		return ErrInvalidTransition.WithMessage(st.Message()).WithCause(err)
	case codes.Aborted:
		return ErrOptimisticLock.WithMessage(st.Message()).WithCause(err)
	case codes.DeadlineExceeded:
		return ErrUpstreamTimeout.WithMessage(st.Message()).WithCause(err)
	case codes.PermissionDenied:
		return ErrForbidden.WithMessage(st.Message()).WithCause(err)
	case codes.Unauthenticated:
		return ErrUnauthorized.WithMessage(st.Message()).WithCause(err)
	default:
		return ErrInternal.WithMessage(st.Message()).WithCause(err)
	}
}

// AsAppError unwraps any error into *AppError (falling back to ErrInternal).
func AsAppError(err error) *AppError {
	if err == nil {
		return OK
	}
	var appErr *AppError
	if errors.As(err, &appErr) {
		return appErr
	}
	return FromGRPCStatus(err)
}
