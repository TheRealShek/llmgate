package proxy

// responseStatusError stops ReverseProxy before it forwards a retryable response.
type responseStatusError struct{ status int }

// Error describes the intercepted backend response.
func (e *responseStatusError) Error() string { return "upstream returned a retryable status" }
