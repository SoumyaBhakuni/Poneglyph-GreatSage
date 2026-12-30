package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

func WorkerAuth(expectedToken string) gin.HandlerFunc {
	expected := strings.TrimSpace(expectedToken)
	return func(c *gin.Context) {
		if expected == "" {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"error": "worker authentication is not configured",
			})
			return
		}

		provided := strings.TrimSpace(c.GetHeader("X-Worker-Token"))
		if provided == "" {
			auth := c.GetHeader("Authorization")
			if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
				provided = strings.TrimSpace(auth[7:])
			}
		}

		if subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"error": "unauthorized worker request",
			})
			return
		}

		c.Next()
	}
}
