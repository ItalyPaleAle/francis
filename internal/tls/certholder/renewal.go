package certholder

import (
	"context"
	"log/slog"
	"time"

	"k8s.io/utils/clock"
)

const certRenewRetryDelay = time.Minute

// RunRenewal renews a self-issued certificate at the midpoint of its remaining lifetime
// Blocks ctx is canceled
func RunRenewal(ctx context.Context, clk clock.WithTicker, log *slog.Logger, initialNotAfter time.Time, renewFn func(context.Context) (time.Time, error)) error {
	notAfter := initialNotAfter
	if notAfter.IsZero() {
		return nil
	}

	for {
		wait := max(notAfter.Sub(clk.Now())/2, 0)
		t := clk.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C():
			// Fallthrough
		}

		// Retry every minute until a fresh certificate is installed so transient errors do not wait another half-lifetime
		for {
			nextNotAfter, err := renewFn(ctx)
			if err == nil {
				if nextNotAfter.IsZero() {
					return nil
				}

				notAfter = nextNotAfter
				break
			}

			select {
			case <-ctx.Done():
				return nil
			default:
				// Fallthrough
			}

			if log != nil {
				log.WarnContext(ctx, "Certificate renewal failed, will retry", slog.Any("error", err))
			}

			retry := clk.NewTimer(certRenewRetryDelay)
			select {
			case <-ctx.Done():
				retry.Stop()
				return nil
			case <-retry.C():
				// Fallthrough
			}
		}
	}
}
