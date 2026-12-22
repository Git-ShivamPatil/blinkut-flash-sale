// Package auth covers the two kinds of authentication in the system.
//
//  1. Client to platform: customers send "Authorization: Bearer <JWT>".
//     Only the gateway checks these tokens.
//  2. Service to service: every internal call carries "X-Service-Token", a
//     short-lived JWT naming the calling service (issuer) and the target
//     service (audience), signed with a secret only services know. Internal
//     endpoints reject calls without a valid token, so nothing outside the
//     platform can reach them even if a port is exposed by mistake.
//
// The user id travels between services in "X-User-Id", which a service only
// trusts when the same request carries a valid service token.
package auth

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

const (
	clientIssuer   = "blinkut-auth"
	clientAudience = "blinkut-api"

	// HeaderServiceToken carries the service-to-service JWT.
	HeaderServiceToken = "X-Service-Token"
	// HeaderUserID carries the authenticated user id between services.
	HeaderUserID = "X-User-Id"
)

// ErrInvalidToken means the token is missing, malformed, expired or forged.
var ErrInvalidToken = errors.New("invalid token")

// newParser returns a strict parser: HS256 only, expiry required, issuer and
// audience checked. It tolerates 60 s of clock skew and does not reject a
// token whose issued-at time looks slightly in the future: replicas on
// different hosts never have perfectly synced clocks, and rejecting valid
// tokens because one host runs a little behind is a classic outage.
func newParser(extra ...jwt.ParserOption) *jwt.Parser {
	opts := []jwt.ParserOption{
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithLeeway(60 * time.Second),
		jwt.WithExpirationRequired(),
	}
	return jwt.NewParser(append(opts, extra...)...)
}

// Clients issues and checks customer bearer tokens.
type Clients struct {
	secret []byte
	parser *jwt.Parser
}

// NewClients returns a client-token signer and verifier.
func NewClients(secret string) *Clients {
	return &Clients{
		secret: []byte(secret),
		parser: newParser(jwt.WithIssuer(clientIssuer), jwt.WithAudience(clientAudience)),
	}
}

// Issue returns a signed token for userID that is valid for ttl.
func (c *Clients) Issue(userID string, ttl time.Duration) (string, error) {
	now := time.Now()
	claims := jwt.RegisteredClaims{
		Subject:   userID,
		Issuer:    clientIssuer,
		Audience:  jwt.ClaimStrings{clientAudience},
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(c.secret)
}

// Verify checks a bearer token and returns the user id it was issued to.
func (c *Clients) Verify(token string) (string, error) {
	claims := &jwt.RegisteredClaims{}
	_, err := c.parser.ParseWithClaims(token, claims, func(*jwt.Token) (any, error) { return c.secret, nil })
	if err != nil || claims.Subject == "" {
		return "", ErrInvalidToken
	}
	return claims.Subject, nil
}

// BearerToken extracts the token from "Authorization: Bearer <token>".
func BearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

// Services issues and checks service-to-service tokens.
type Services struct {
	self   string
	secret []byte
	parser *jwt.Parser

	mu    sync.Mutex
	cache map[string]cachedToken
}

type cachedToken struct {
	token   string
	renewAt time.Time
}

// NewServices returns the token helper for the service called self.
func NewServices(self, secret string) *Services {
	return &Services{
		self:   self,
		secret: []byte(secret),
		parser: newParser(jwt.WithAudience(self)),
		cache:  map[string]cachedToken{},
	}
}

// TokenFor returns a token this service can present to target. Tokens live
// two minutes and are reused for one minute to keep signing off the hot path.
func (s *Services) TokenFor(target string) (string, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.cache[target]; ok && now.Before(c.renewAt) {
		return c.token, nil
	}
	claims := jwt.RegisteredClaims{
		Issuer:    s.self,
		Audience:  jwt.ClaimStrings{target},
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(2 * time.Minute)),
	}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(s.secret)
	if err != nil {
		return "", err
	}
	s.cache[target] = cachedToken{token: tok, renewAt: now.Add(time.Minute)}
	return tok, nil
}

// verify checks a token addressed to this service and returns the caller.
func (s *Services) verify(token string) (string, error) {
	claims := &jwt.RegisteredClaims{}
	_, err := s.parser.ParseWithClaims(token, claims, func(*jwt.Token) (any, error) { return s.secret, nil })
	if err != nil || claims.Issuer == "" {
		return "", ErrInvalidToken
	}
	return claims.Issuer, nil
}

// Require wraps internal handlers: the caller must present a valid service
// token from one of the allowed services. When the request also carries
// X-User-Id, that id is placed in the context as the acting user.
func (s *Services) Require(allowed ...string) func(http.Handler) http.Handler {
	ok := map[string]bool{}
	for _, a := range allowed {
		ok[a] = true
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			caller, err := s.verify(r.Header.Get(HeaderServiceToken))
			if err != nil || !ok[caller] {
				httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE", "missing or invalid service token")
				return
			}
			ctx := r.Context()
			if uid := r.Header.Get(HeaderUserID); uid != "" {
				ctx = reqctx.WithUserID(ctx, uid)
			}
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
