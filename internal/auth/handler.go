// Package auth identifies callers before protected gateway handlers run.
package auth

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/therealshek/llmgate/internal/api"
	"github.com/therealshek/llmgate/internal/metrics"
	"github.com/therealshek/llmgate/internal/requestlog"
	"github.com/therealshek/llmgate/internal/store"
	"github.com/therealshek/llmgate/internal/trace"
)

// KeyStore resolves active identities without retaining secrets.
type KeyStore interface {
	LookupKey(context.Context, string) (store.Key, error)
}

// Options bounds database lookups and the successful-identity cache. All values must be positive.
type Options struct {
	LookupTimeout time.Duration
	CacheTTL      time.Duration
	CacheCapacity int
}

// Authenticator owns key lookup and caching for one gateway process.
type Authenticator struct {
	keys          KeyStore
	lookupTimeout time.Duration
	cacheTTL      time.Duration
	cacheCapacity int
	mu            sync.Mutex
	cache         map[[sha256.Size]byte]*list.Element
	cacheOrder    list.List
}

// NewAuthenticator uses keys and the positive limits supplied by startup.
func NewAuthenticator(keys KeyStore, options Options) *Authenticator {
	return &Authenticator{
		keys:          keys,
		lookupTimeout: options.LookupTimeout,
		cacheTTL:      options.CacheTTL,
		cacheCapacity: options.CacheCapacity,
		cache:         make(map[[sha256.Size]byte]*list.Element),
	}
}

// Protect authenticates a matched route without wrapping its response writer.
// A missing authenticator fails closed rather than disabling authentication.
func (a *Authenticator) Protect(next http.Handler) http.Handler {
	return &handler{auth: a, next: next}
}

type handler struct {
	auth *Authenticator
	next http.Handler
}

type identityKey struct{}

// Identity returns the authenticated key's identity and limits, never its secret or hash.
func Identity(ctx context.Context) (store.Key, bool) {
	key, ok := ctx.Value(identityKey{}).(store.Key)
	return key, ok
}

// ServeHTTP authenticates one bearer token and forwards the request.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Accept exactly one bearer credential.
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		writeUnauthorized(w)
		return
	}

	parts := strings.Split(values[0], " ")
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") ||
		parts[1] == "" || strings.ContainsAny(parts[1], "\t\r\n,") {
		writeUnauthorized(w)
		return
	}

	if h.auth == nil || h.auth.keys == nil || h.auth.lookupTimeout <= 0 ||
		h.auth.cacheTTL <= 0 || h.auth.cacheCapacity <= 0 {
		writeUnavailable(w)
		return
	}

	// Bound the lookup without shortening the rest of the request.
	lookupCtx, cancel := context.WithTimeout(r.Context(), h.auth.lookupTimeout)
	key, err := h.auth.lookup(lookupCtx, parts[1])
	lookupErr := lookupCtx.Err()

	cancel()

	if r.Context().Err() != nil {
		return
	}

	if err != nil || lookupErr != nil {
		if lookupErr == nil && errors.Is(err, store.ErrKeyNotFound) {
			writeUnauthorized(w)
			return
		}

		requestlog.Logger(r.Context()).WarnContext(r.Context(), "authentication lookup failed")
		writeUnavailable(w)

		return
	}

	metrics.Authenticate(r.Context(), key.ID)

	trace.Emit(r.Context(), trace.Event{Stage: "auth"})

	// WithContext adds identity while retaining request logging and client cancellation.
	// Pass the original writer to the protected handler so streaming can still flush.
	r = r.WithContext(context.WithValue(r.Context(), identityKey{}, key))
	h.next.ServeHTTP(w, r)
}

// lookup caches successful identities without holding the cache lock during database reads.
func (a *Authenticator) lookup(ctx context.Context, secret string) (store.Key, error) {
	hash := sha256.Sum256([]byte(secret))
	lookupStarted := time.Now()

	a.mu.Lock()
	key, cached := a.cachedKey(hash, lookupStarted)
	a.mu.Unlock()
	if cached {
		trace.Emit(ctx, trace.Event{Stage: "cache"})
		return key, nil
	}

	trace.Emit(ctx, trace.Event{Stage: "lookup"})
	key, err := a.keys.LookupKey(ctx, secret)
	if err != nil {
		return store.Key{}, err
	}

	if err := ctx.Err(); err != nil {
		return store.Key{}, err
	}

	a.mu.Lock()
	a.cacheKey(hash, key, lookupStarted.Add(a.cacheTTL), time.Now())
	a.mu.Unlock()

	return key, nil
}

// writeUnauthorized rejects missing and invalid keys with the same response.
func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	_ = api.WriteError(w, http.StatusUnauthorized, api.Error{
		Message: "invalid API key",
		Type:    "authentication_error",
		Code:    "invalid_api_key",
	})
}

// writeUnavailable hides lookup failures from the caller.
func writeUnavailable(w http.ResponseWriter) {
	_ = api.WriteError(w, http.StatusServiceUnavailable, api.Error{
		Message: "authentication unavailable",
		Type:    "server_error",
		Code:    "authentication_unavailable",
	})
}
