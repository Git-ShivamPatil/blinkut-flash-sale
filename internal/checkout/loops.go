package checkout

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// every runs fn every interval until ctx ends.
func every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
		}
	}
}

// orderCtx carries the order's original correlation id, so every later step
// of its saga shows up under the same id in the logs.
func orderCtx(ctx context.Context, o Order) context.Context {
	if o.CorrelationID != "" {
		return reqctx.WithCorrelationID(ctx, o.CorrelationID)
	}
	c, _ := reqctx.EnsureCorrelationID(ctx)
	return c
}

// RunTimeouts settles orders whose payment window passed. Before giving up
// it asks the provider: a webhook may have been lost, and the payment may in
// fact have succeeded or failed. Only a payment that is still unknown is
// cancelled at the provider and compensated (stock released).
func (s *Service) RunTimeouts(ctx context.Context, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		due, err := s.store.dueOrders(ctx, 100)
		if err != nil {
			logx.L().Error("timeout scan failed", "error", err.Error())
			return
		}
		for _, o := range due {
			s.settleDue(orderCtx(ctx, o), o)
		}
	})
}

func (s *Service) settleDue(ctx context.Context, o Order) {
	if o.PaymentID != "" {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		p, err := s.pay.Get(pctx, o.PaymentID)
		cancel()
		if err == nil {
			switch p.Status {
			case "succeeded":
				s.reconcile(ctx, o, OutcomeSucceeded)
				return
			case "failed":
				s.reconcile(ctx, o, OutcomeFailed)
				return
			}
			// Still pending: stop it so it cannot succeed after we cancel.
			pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			c, err := s.pay.Cancel(pctx, o.PaymentID)
			cancel()
			if err == nil && c.Status == "succeeded" {
				s.reconcile(ctx, o, OutcomeSucceeded)
				return
			}
		} else {
			providerErrors.WithLabelValues("get").Inc()
		}
	}
	// No payment, or the provider is unreachable: cancel. If the provider
	// later reports a success, the webhook path refunds it.
	if _, err := s.cancelForTimeout(ctx, o.ID); err != nil {
		logx.From(ctx).Error("timeout cancel failed", "order_id", o.ID, "error", err.Error())
	}
}

func (s *Service) reconcile(ctx context.Context, o Order, outcome string) {
	body := []byte(`{"source":"reconciliation"}`)
	if _, err := s.applyOutcome(ctx, o.ID, "reconcile:"+o.PaymentID+":"+outcome, o.PaymentID, outcome, body); err != nil {
		logx.From(ctx).Error("reconciliation failed", "order_id", o.ID, "error", err.Error())
		return
	}
	logx.From(ctx).Info("payment outcome recovered by reconciliation (webhook missing)", "order_id", o.ID, "outcome", outcome)
}

// RunPaymentRetries charges orders whose first payment request failed.
func (s *Service) RunPaymentRetries(ctx context.Context, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		orders, err := s.store.ordersWithoutPayment(ctx, 2*time.Second, 100)
		if err != nil {
			return
		}
		for _, o := range orders {
			octx := orderCtx(ctx, o)
			p, err := s.pay.Create(octx, o)
			if err != nil || p.PaymentID == "" {
				providerErrors.WithLabelValues("create").Inc()
				continue
			}
			if err := s.store.setPaymentID(octx, o.ID, p.PaymentID); err == nil {
				logx.From(octx).Info("payment created on retry", "order_id", o.ID, "payment_id", p.PaymentID)
			}
		}
	})
}

// RunRefunds pays back money that arrived for cancelled orders.
func (s *Service) RunRefunds(ctx context.Context, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		orders, err := s.store.refundsOwed(ctx, 100)
		if err != nil {
			return
		}
		for _, o := range orders {
			octx := orderCtx(ctx, o)
			p, err := s.pay.Refund(octx, o.PaymentID)
			if err != nil || p.Status != "refunded" {
				providerErrors.WithLabelValues("refund").Inc()
				continue
			}
			err = pg.InTx(octx, s.store.pool, func(tx pgx.Tx) error {
				cur, err := lockOrder(octx, tx, o.ID)
				if err != nil || cur.PaymentStatus != PaymentSucceeded {
					return err
				}
				_, err = setPaymentStatus(octx, tx, o.ID, PaymentRefunded, "")
				return err
			})
			if err == nil {
				sagaSteps.WithLabelValues("refunded").Inc()
				logx.From(octx).Info("late payment refunded", "order_id", o.ID, "payment_id", o.PaymentID)
			}
		}
	})
}

// RunRecovery finishes checkouts that stopped half way (for example, the
// process crashed after holding the reservation but before creating the
// order). It resumes them with the same order id, so a held reservation
// always ends up with an order, and that order with an outcome.
func (s *Service) RunRecovery(ctx context.Context, interval time.Duration) {
	every(ctx, interval, func(ctx context.Context) {
		stuck, err := s.store.stuckKeys(ctx, time.Minute, 50)
		if err != nil {
			return
		}
		for _, row := range stuck {
			took, ok, err := s.store.takeOver(ctx, row.UserID, row.Key, time.Minute)
			if err != nil || !ok {
				continue
			}
			rctx, _ := reqctx.EnsureCorrelationID(ctx)
			resp := s.run(rctx, took, "")
			logx.From(rctx).Info("resumed a stuck checkout", "order_id", took.OrderID, "status", resp.Status)
		}
	})
}
