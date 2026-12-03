// Risk: approves or declines a transfer. Idempotent per saga_id, so a retried
package main

import (
	"database/sql"
	"log"
	"os"

	"github.com/gin-gonic/gin"
	_ "github.com/lib/pq"

	"github.com/T490-hue/Payment-Saga/internal/auth"
)

const maxAmountCents = 1_000_000

func main() {
	token := auth.MustToken()
	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}

	r := gin.New()
	r.Use(gin.Recovery())
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })

	v1 := r.Group("/v1", auth.Internal(token))
	v1.POST("/check", func(c *gin.Context) {
		var req struct {
			SagaID      string `json:"saga_id" binding:"required"`
			Amount      int64  `json:"amount" binding:"required,gt=0"`
			FromAccount string `json:"from_account" binding:"required"`
			ToAccount   string `json:"to_account" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(400, gin.H{"error": err.Error()})
			return
		}

		// Rules: decline the "fraud" account or amounts over 1,000,000 cents.
		declined := req.FromAccount == "fraud" || req.ToAccount == "fraud" || req.Amount > maxAmountCents

		// The no-op DO UPDATE makes RETURNING yield the stored decision on a retry.
		var approved bool
		err := db.QueryRowContext(c.Request.Context(), `
			INSERT INTO risk_checks (saga_id, amount, from_account, to_account, approved)
			VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (saga_id) DO UPDATE SET saga_id = EXCLUDED.saga_id
			RETURNING approved`,
			req.SagaID, req.Amount, req.FromAccount, req.ToAccount, !declined).Scan(&approved)
		if err != nil {
			log.Printf("risk check: %v", err)
			c.JSON(503, gin.H{"error": "risk unavailable"})
			return
		}
		c.JSON(200, gin.H{"saga_id": req.SagaID, "approved": approved})
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Fatal(r.Run(":" + port))
}
