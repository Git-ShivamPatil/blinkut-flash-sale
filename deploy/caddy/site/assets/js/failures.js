// The failure catalog: every way a request can fail, in a shopper's words
// first and an engineer's words second. The shop, the copilot page and the
// "every screen" gallery all read from here, so one failure always looks
// the same wherever it happens.
//
//   tone   ok | info | warn | bad      colour of the message
//   retry  auto    the page retries by itself (honouring Retry-After)
//          manual  the shopper decides (a button)
//          none    nothing to retry
//   title, plain(ctx), tech(ctx)       what the shopper reads, then the detail

const secs = (ctx) => Math.max(1, Math.round(ctx.retryAfter || 0) || 1);

export const FAILURES = {
  // Problems that never reached the server.
  OFFLINE: {
    tone: 'warn', retry: 'auto',
    title: "You're offline",
    plain: () => "Your device lost its internet connection. We'll carry on from here as soon as it's back.",
    tech: () => 'navigator.onLine is false, or fetch() failed before a response arrived. No request reached Blinkut, so nothing changed on the server.',
  },
  NETWORK: {
    tone: 'warn', retry: 'auto',
    title: "We couldn't reach the shop",
    plain: () => "The connection dropped on the way. We'll try again in a moment.",
    tech: () => 'fetch() rejected with a network error (DNS, TLS, reset connection or the tunnel). Retrying is safe: reads have no side effects, a reserve with the same Idempotency-Key returns the same hold, and checkout with the same key returns the same order.',
  },
  CLIENT_TIMEOUT: {
    tone: 'warn', retry: 'auto',
    title: 'This is taking too long',
    plain: () => "The shop didn't answer in time. We'll try again; you won't get a duplicate.",
    tech: (c) => `The browser gave up after ${c.timeoutS || 10} s (AbortController). The server may still finish the request, which is why every write carries an Idempotency-Key: the retry returns the first result instead of doing the work twice.`,
  },

  // Stock.
  SOLD_OUT: {
    tone: 'info', retry: 'none',
    title: 'Sold out at this store',
    plain: () => 'Every unit here is taken. Another store nearby may still have it.',
    tech: () => '409 SOLD_OUT. A reserve is one conditional UPDATE … SET available = available - qty WHERE available >= qty, plus a CHECK (available >= 0) constraint. It matched no row, so nothing was reserved and no one was oversold.',
  },
  INSUFFICIENT_STOCK: {
    tone: 'info', retry: 'none',
    title: 'Not that many left',
    plain: (c) => `${c.message ? c.message.charAt(0).toUpperCase() + c.message.slice(1) : 'Fewer units are left than you asked for'}. Pick a smaller quantity.`,
    tech: () => '409 INSUFFICIENT_STOCK. Same conditional UPDATE as a sold-out answer, but some units remain; the response says how many.',
  },
  RESERVATION_EXPIRED: {
    tone: 'warn', retry: 'none',
    title: 'Your hold ran out',
    plain: (c) => `We keep items for ${c.ttlText || 'a few minutes'} so others get a fair chance. Time ran out and they went back on the shelf. Add them again to try.`,
    tech: () => '409 RESERVATION_EXPIRED. The reservation passed expires_at. A sweeper (FOR UPDATE SKIP LOCKED) marked it EXPIRED and returned the units in the same transaction, which also wrote a reservation.released event to the outbox.',
  },
  RESERVATION_RELEASED: {
    tone: 'info', retry: 'none',
    title: 'This item is no longer in your cart',
    plain: () => 'It was removed and went back on the shelf. Add it again if you still want it.',
    tech: () => '409 RESERVATION_RELEASED. The reservation was released (by you, or by a failed or timed-out payment), so it cannot be checked out.',
  },
  ALREADY_CHECKED_OUT: {
    tone: 'info', retry: 'none',
    title: 'You already ordered this',
    plain: () => "This cart already became an order. We'll show you that order instead of making a second one.",
    tech: () => '409 ALREADY_CHECKED_OUT with order_id. A reservation backs at most one order (unique reservation_id), so a second checkout from another tab cannot create a second order.',
  },
  RESERVATION_IN_CHECKOUT: {
    tone: 'info', retry: 'auto',
    title: 'Your payment is already in progress',
    plain: () => "We're already processing this cart. Hang on; we'll show the result.",
    tech: () => '409 RESERVATION_IN_CHECKOUT. The reservation is held for an order that is waiting for its payment outcome.',
  },

  // Idempotency.
  IDEMPOTENCY_IN_PROGRESS: {
    tone: 'info', retry: 'auto',
    title: 'Still working on your first click',
    plain: () => "We're finishing the request you already sent. We'll show its result in a moment.",
    tech: (c) => `409 with Retry-After ${secs(c)} s. Another request with the same Idempotency-Key is running; the key's row is claimed, so this one waits for that result instead of starting a second saga.`,
  },
  IDEMPOTENCY_KEY_REUSED: {
    tone: 'bad', retry: 'none',
    title: 'That request clashed with an earlier one',
    plain: () => "This is a bug on our side, not something you did. Start again and it won't happen.",
    tech: () => '422 IDEMPOTENCY_KEY_REUSED. The same Idempotency-Key arrived with a different body (its SHA-256 differs from the stored request hash), so it is refused instead of replaying the wrong answer.',
  },
  MISSING_IDEMPOTENCY_KEY: {
    tone: 'bad', retry: 'none',
    title: 'Something in the request was missing',
    plain: () => "This is a bug on our side, not something you did.",
    tech: () => '400 MISSING_IDEMPOTENCY_KEY. POST /api/checkout requires an Idempotency-Key header.',
  },

  // Load protection (429). Each one says when to come back.
  WAITING_ROOM: {
    tone: 'info', retry: 'auto',
    title: "You're in line",
    plain: (c) => `Lots of people want this right now. You're number ${c.queuePosition || '…'} in line. Keep this page open: we'll move you forward automatically, and you keep your place.`,
    tech: (c) => `429 WAITING_ROOM, X-Queue-Position ${c.queuePosition || '?'}, Retry-After ${secs(c)} s. A Redis ticket queue (one Lua script) admits shoppers to a flash product at a fixed rate in arrival order; your ticket survives retries.`,
  },
  RATE_LIMITED: {
    tone: 'warn', retry: 'auto',
    title: "You're going a bit fast",
    plain: (c) => `To keep the sale fair, each shopper can only try so often. We'll try again in ${secs(c)} s.`,
    tech: (c) => `429 RATE_LIMITED, Retry-After ${secs(c)} s. A token bucket per user in Redis (Lua, clock from Redis TIME), so every gateway replica shares the same budget.`,
  },
  OVERLOADED: {
    tone: 'warn', retry: 'auto',
    title: 'Lots of shoppers right now',
    plain: (c) => `We're letting people in a few at a time so the shop stays fast for everyone. We'll try again in ${secs(c)} s.`,
    tech: (c) => `429 OVERLOADED, Retry-After ${secs(c)} s. The gateway caps requests in flight to each service (AIMD on p95 latency and errors) and queues briefly; when slots do not free up in time it sheds the excess quickly instead of letting everything time out.`,
  },
  TOO_MANY_REQUESTS: {
    tone: 'warn', retry: 'auto',
    title: 'Lots of shoppers right now',
    plain: (c) => `We'll try again in ${secs(c)} s.`,
    tech: () => '429 without a Blinkut error body. On this demo link that usually means the free Cloudflare tunnel itself is at its limit of 200 requests in flight, before the request reached Blinkut.',
  },

  // Our side (5xx). Never the shopper's fault.
  UNAVAILABLE: {
    tone: 'bad', retry: 'auto',
    title: "It's us, not you",
    plain: (c) => `Part of the shop is restarting. It usually takes a few seconds. We'll try again in ${secs(c)} s.`,
    tech: (c) => `503 UNAVAILABLE, Retry-After ${secs(c)} s, from the gateway or the edge: a service or its database, Redis or broker is not answering. Work that already succeeded is durable in Postgres; nothing is half-done, because each step is one transaction.`,
  },
  TIMEOUT: {
    tone: 'warn', retry: 'auto',
    title: 'The shop is slow right now',
    plain: (c) => `We'll try again in ${secs(c)} s. If you were paying, you won't be charged twice.`,
    tech: () => "504 TIMEOUT. A service did not answer within the gateway's deadline. Writes are idempotent, so the retry is safe.",
  },
  INTERNAL: {
    tone: 'bad', retry: 'auto',
    title: 'Something broke on our side',
    plain: () => "We've logged it. We'll try again for you.",
    tech: () => '500 INTERNAL. A handler failed unexpectedly (a recovered panic is logged with this correlation id).',
  },
  ORIGIN_DOWN: {
    tone: 'bad', retry: 'auto',
    title: "It's us, not you",
    plain: () => "The shop's server isn't reachable right now. We'll keep trying.",
    tech: (c) => `HTTP ${c.status}: the Cloudflare edge could not reach the server behind the tunnel (the machine or the tunnel is down). Nothing reached Blinkut.`,
  },
  NOT_AVAILABLE: {
    tone: 'info', retry: 'none',
    title: "This feature isn't switched on here",
    plain: () => 'This part of the shop is not deployed on this server.',
    tech: () => '501 NOT_AVAILABLE. The upstream for this route is not configured.',
  },

  // Who you are.
  UNAUTHORIZED: {
    tone: 'warn', retry: 'none',
    title: 'Your session ended',
    plain: () => 'For your safety, sessions end after a while. Start again to get a new one; nothing was bought on the old one without you.',
    tech: () => '401 UNAUTHORIZED. The bearer token (JWT, HS256 only, expiry and issuer required) is missing, expired, or its signature does not match.',
  },
  FORBIDDEN: {
    tone: 'warn', retry: 'none',
    title: "That isn't yours",
    plain: () => 'This cart or order belongs to another shopper, so we won\'t show or change it.',
    tech: () => '403 FORBIDDEN. The reservation or order exists but its user_id is not the one in your token.',
  },
  NOT_FOUND: {
    tone: 'info', retry: 'none',
    title: "We couldn't find that",
    plain: () => 'It may have been removed, or the link is wrong.',
    tech: () => '404 NOT_FOUND.',
  },
  METHOD_NOT_ALLOWED: {
    tone: 'bad', retry: 'none',
    title: 'Something in the request was off',
    plain: () => "This is a bug on our side, not something you did.",
    tech: (c) => `405 METHOD_NOT_ALLOWED. ${c.message || ''}`,
  },
  INVALID_REQUEST: {
    tone: 'bad', retry: 'none',
    title: 'Something in the request was off',
    plain: () => "This is a bug on our side, not something you did.",
    tech: (c) => `400 INVALID_REQUEST: ${c.message || 'the body failed validation'}.`,
  },

  // Payment outcomes. These are order states, not HTTP errors.
  PAYMENT_FAILED: {
    tone: 'bad', retry: 'manual',
    title: "Payment didn't go through",
    plain: () => "Your bank declined it. You weren't charged, and the item went back on the shelf for everyone.",
    tech: () => 'Order CANCELLED, cancel_reason PAYMENT_FAILED. A signed payment.failed webhook (HMAC-SHA256 over "<t>.<raw body>", 5-minute tolerance) moved the order PENDING_PAYMENT → CANCELLED with a compare-and-set; order.cancelled went out through the outbox and inventory returned the held units.',
  },
  PAYMENT_TIMEOUT: {
    tone: 'warn', retry: 'manual',
    title: "Your bank didn't answer in time",
    plain: (c) => `We waited ${c.windowText || 'two minutes'} and heard nothing, so we cancelled the order and put the item back. You weren't charged. If your bank charges you late anyway, we refund it automatically.`,
    tech: () => 'Order CANCELLED, cancel_reason PAYMENT_TIMEOUT. At payment_due_at the timeout loop first asks the provider (a webhook may be lost), then cancels the still-pending payment at the provider and releases the stock. A success that still arrives later triggers refund.requested.',
  },
  REFUNDED: {
    tone: 'info', retry: 'manual',
    title: 'Charged late, so we refunded you',
    plain: () => 'Your bank approved the payment after we had already cancelled the order. We refunded it automatically; the money goes back to you.',
    tech: () => 'A payment.succeeded webhook arrived for a CANCELLED order: checkout recorded refund.requested (LATE_SUCCESS_AFTER_CANCEL), the refund loop called the provider, and payment_status became REFUNDED.',
  },
};

// A Blinkut error code for a status that came without one (a proxy's page,
// the tunnel's own 429 or 530).
export function codeForStatus(status) {
  if (status === 0) return 'NETWORK';
  if (status === 429) return 'TOO_MANY_REQUESTS';
  if (status === 503 || status === 502) return 'UNAVAILABLE';
  if (status === 504) return 'TIMEOUT';
  if (status >= 520 && status <= 530) return 'ORIGIN_DOWN';
  if (status === 401) return 'UNAUTHORIZED';
  if (status === 403) return 'FORBIDDEN';
  if (status === 404) return 'NOT_FOUND';
  if (status >= 500) return 'INTERNAL';
  return 'INVALID_REQUEST';
}

// failureFor returns the catalog entry for an error, falling back by status
// so an unknown code still gets an honest message.
export function failureFor(err) {
  return FAILURES[err.code] || FAILURES[codeForStatus(err.status || 0)] || FAILURES.INTERNAL;
}
