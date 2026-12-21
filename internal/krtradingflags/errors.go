package krtradingflags

import (
	"errors"
	"fmt"
)

// Error kinds. Kind picks the failure class; Reason is the closed code the
// event-scheduler checkpoint and /healthz show.
const (
	KindHTTP      = "http"
	KindTransport = "transport"
	KindContract  = "contract"
	KindStore     = "store"
	KindGuard     = "guard"
)

// Error is a closed-code failure of the KR trading flags sources.
type Error struct {
	Kind    string
	Reason  string
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return "kr_trading_flags: " + e.Reason
	}
	return "kr_trading_flags: " + e.Reason + ": " + e.Message
}

// Code is the closed failure code for the event-scheduler checkpoint.
func (e *Error) Code() string { return e.Reason }

func contractError(reason, message string) *Error {
	return &Error{Kind: KindContract, Reason: reason, Message: message}
}

func httpError(reason, message string) *Error {
	return &Error{Kind: KindHTTP, Reason: reason, Message: message}
}

func transportError(reason, message string) *Error {
	return &Error{Kind: KindTransport, Reason: reason, Message: message}
}

func storeError(message string) *Error {
	return &Error{Kind: KindStore, Reason: "store", Message: message}
}

func guardError(reason string, format string, args ...any) *Error {
	return &Error{Kind: KindGuard, Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// ErrSameDatabase is returned when both compare DSNs point at one database.
var ErrSameDatabase = errors.New("kr_trading_flags: comparison databases are identical")
