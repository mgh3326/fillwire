package cryptonotices

// Error kinds mirror auto_trader's typed crypto notice exceptions and closed
// failure reasons. The kind is what the cycle report's error field carries;
// the reason is the closed code stored in the checkpoint and logs.
const (
	KindHTTP      = "CryptoNoticeHTTPError"
	KindTransport = "CryptoNoticeTransportError"
	KindContract  = "CryptoNoticeContractError"
	KindRuntime   = "RuntimeError"
	KindStore     = "StoreError"
)

// Error is one sanitized provider or store failure. Its message never carries
// a request URL or credential.
type Error struct {
	Kind    string
	Reason  string
	Message string
}

func (e *Error) Error() string { return e.Kind + ": " + e.Message }

// Code is the closed reason used by the checkpoint and health endpoint.
func (e *Error) Code() string {
	if e.Reason != "" {
		return e.Reason
	}
	return "error"
}

func httpError(reason, message string) *Error {
	return &Error{Kind: KindHTTP, Reason: reason, Message: message}
}

func transportError(reason, message string) *Error {
	return &Error{Kind: KindTransport, Reason: reason, Message: message}
}

func contractError(reason, message string) *Error {
	return &Error{Kind: KindContract, Reason: reason, Message: message}
}

func runtimeError(reason, message string) *Error {
	return &Error{Kind: KindRuntime, Reason: reason, Message: message}
}

func storeError(message string) *Error {
	return &Error{Kind: KindStore, Reason: "store", Message: message}
}
