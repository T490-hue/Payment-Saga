// Package auth holds the shared-secret check used between internal services.
package auth

import (
	"crypto/subtle"
	"log"
	"net/http"
	"os"

	"github.com/gin-gonic/gin"
)

// MustToken reads INTERNAL_TOKEN and refuses to start without it, so a missing
// variable can never silently disable authentication (fail closed).
func MustToken() string {
	t := os.Getenv("INTERNAL_TOKEN")
	if t == "" {
		log.Fatal("INTERNAL_TOKEN is required")
	}
	return t
}

// Internal rejects requests that do not carry the X-Internal-Token header.
func Internal(token string) gin.HandlerFunc {
	return func(c *gin.Context) {
		got := c.GetHeader("X-Internal-Token")
		if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Next()
	}
}
