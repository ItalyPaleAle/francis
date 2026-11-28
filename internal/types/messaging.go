package types

import (
	"context"
)

type InvokeOpts struct {
	ActiveOnly bool
}

type (
	readOnlyCtxKey     struct{}
	callerHostIDCtxKey struct{}
)

// WithReadOnly returns a context marked as read-only, stamped by the framework before calling an actor's Peek/PeekStream method
func WithReadOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, readOnlyCtxKey{}, true)
}

// IsReadOnly reports whether ctx was marked read-only by WithReadOnly, i.e. whether the current invocation is a Peek/PeekStream rather than an Invoke/InvokeStream
func IsReadOnly(ctx context.Context) bool {
	v, _ := ctx.Value(readOnlyCtxKey{}).(bool)
	return v
}

// WithCallerHostID stamps the authenticated mTLS peer host ID onto ctx for inbound peer calls
func WithCallerHostID(ctx context.Context, hostID string) context.Context {
	if hostID == "" {
		return ctx
	}

	return context.WithValue(ctx, callerHostIDCtxKey{}, hostID)
}

// CallerHostID returns the authenticated mTLS peer host ID stamped on ctx, or empty when unset
func CallerHostID(ctx context.Context) string {
	v, _ := ctx.Value(callerHostIDCtxKey{}).(string)
	return v
}
