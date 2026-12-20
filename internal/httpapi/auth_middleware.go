package httpapi

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/rsnishanth/routesync/internal/auth"
)

const claimsKey = "auth_claims"

func authMiddleware(verifier auth.TokenVerifier) gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		if header == "" {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing Authorization header")
			return
		}
		const prefix = "Bearer "
		if !strings.HasPrefix(header, prefix) {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "Authorization header must use Bearer scheme")
			return
		}
		token := strings.TrimSpace(strings.TrimPrefix(header, prefix))
		if token == "" {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "empty bearer token")
			return
		}
		claims, err := verifier.Verify(token)
		if err != nil {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "invalid or expired token")
			return
		}
		c.Set(claimsKey, claims)
		c.Next()
	}
}

func requireRoles(allowed ...auth.Role) gin.HandlerFunc {
	allowedSet := make(map[auth.Role]struct{}, len(allowed))
	for _, r := range allowed {
		allowedSet[r] = struct{}{}
	}
	return func(c *gin.Context) {
		claims, ok := getClaims(c)
		if !ok {
			writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
			return
		}
		if _, permitted := allowedSet[claims.Role]; !permitted {
			writeError(c, http.StatusForbidden, "FORBIDDEN", "insufficient role permissions")
			return
		}
		c.Next()
	}
}

func getClaims(c *gin.Context) (auth.Claims, bool) {
	v, ok := c.Get(claimsKey)
	if !ok {
		return auth.Claims{}, false
	}
	claims, ok := v.(auth.Claims)
	return claims, ok
}
