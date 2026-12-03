// Notification: consumes transfer events from RabbitMQ and records them.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/lib/pq"

	"github.com/T490-hue/Payment-Saga/internal/auth"
	"github.com/T490-hue/Payment-Saga/internal/mq"
	"github.com/T490-hue/Payment-Saga/internal/saga"
)

func main() {
	token := auth.MustToken()
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		log.Fatal("RABBITMQ_URL is required")
	}
	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}

	r := gin.New()
	r.Use(gin.Recovery())
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })
	v1 := r.Group("/v1", auth.Internal(token))
	v1.GET("/notifications/:saga_id", func(c *gin.Context) {
		var eventType string
		var createdAt time.Time
		err := db.QueryRowContext(c.Request.Context(),
			`SELECT event_type, created_at FROM notifications WHERE saga_id=$1 ORDER BY created_at DESC LIMIT 1`,
			c.Param("saga_id")).Scan(&eventType, &createdAt)
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(404, gin.H{"error": "notification not found"})
			return
		}
		if err != nil {
			log.Printf("query notification: %v", err)
			c.JSON(500, gin.H{"error": "db error"})
			return
		}
		c.JSON(200, gin.H{"saga_id": c.Param("saga_id"), "event": eventType, "at": createdAt})
	})

	go func() {
		port := os.Getenv("PORT")
		if port == "" {
			port = "8080"
		}
		log.Fatal(r.Run(":" + port))
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Println("notification consumer starting")
	mq.RunConsumer(ctx, rabbitURL, func(routingKey string, body []byte) error {
		var t saga.Transfer
		if err := json.Unmarshal(body, &t); err != nil {
			return fmt.Errorf("bad payload: %w", err) // poison message: retried, then dead-lettered
		}
		if t.ID == "" {
			return errors.New("payload has no saga id")
		}
		_, err := db.Exec(`
			INSERT INTO notifications (saga_id, event_type, payload)
			VALUES ($1,$2,$3)
			ON CONFLICT (saga_id, event_type) DO NOTHING`,
			t.ID, routingKey, string(body))
		return err
	})
}
