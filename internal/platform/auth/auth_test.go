package auth

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestClientTokens(t *testing.T) {
	c := NewClients("test-secret-test-secret-test-secret")
	tok, err := c.Issue("u1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if uid, err := c.Verify(tok); err != nil || uid != "u1" {
		t.Fatalf("verify: %v %q", err, uid)
	}
	if _, err := NewClients("another-secret-another-secret-12345").Verify(tok); err == nil {
		t.Fatal("token accepted with the wrong secret")
	}
	expired, _ := c.Issue("u1", -2*time.Minute)
	if _, err := c.Verify(expired); err == nil {
		t.Fatal("expired token accepted")
	}
	// A "none" algorithm token must never pass.
	none := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{Subject: "u1", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))})
	noneTok, _ := none.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if _, err := c.Verify(noneTok); err == nil {
		t.Fatal("alg=none token accepted")
	}
}

// A token issued by a host whose clock runs 40 s ahead is still accepted:
// replicas never have perfectly synced clocks.
func TestClockSkewTolerated(t *testing.T) {
	c := NewClients("test-secret-test-secret-test-secret")
	future := time.Now().Add(40 * time.Second)
	claims := jwt.RegisteredClaims{Subject: "u1", Issuer: clientIssuer, Audience: jwt.ClaimStrings{clientAudience},
		IssuedAt: jwt.NewNumericDate(future), NotBefore: jwt.NewNumericDate(future), ExpiresAt: jwt.NewNumericDate(future.Add(time.Hour))}
	tok, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("test-secret-test-secret-test-secret"))
	if _, err := c.Verify(tok); err != nil {
		t.Fatalf("skewed token rejected: %v", err)
	}
}

func TestServiceTokens(t *testing.T) {
	gw := NewServices("gateway", "svc-secret-svc-secret-svc-secret-1")
	inv := NewServices("inventory", "svc-secret-svc-secret-svc-secret-1")
	tok, err := gw.TokenFor("inventory")
	if err != nil {
		t.Fatal(err)
	}
	if caller, err := inv.verify(tok); err != nil || caller != "gateway" {
		t.Fatalf("verify: %v %q", err, caller)
	}
	// A token for another audience is refused.
	other, _ := gw.TokenFor("checkout")
	if _, err := inv.verify(other); err == nil {
		t.Fatal("token for checkout accepted by inventory")
	}
}
