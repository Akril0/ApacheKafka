package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		// "group.id":          "cooperative-team",
		"auto.offset.reset": "earliest",
		// --- THE MAGIC LINE ---
		// This tells the consumer to use the new cooperative protocol.
		// "partition.assignment.strategy": "cooperative-sticky",
		// // // --- ALTERNATE ---
		// // // Use a new group ID for this test to ensure a clean rebalance
		// "group.id": "eager-rebalance-tester",
		// // // This forces the old "stop-the-world" behavior.
		// // "partition.assignment.strategy": "range",
		// // --- ALTERNATE 2---
		// // Use a new group ID for this test to ensure a clean rebalance
		"group.id": "rebalance-tester1",
		// // This forces the old "stop-the-world" behavior.
		// "partition.assignment.strategy": "range",
	})
	if err != nil {
		log.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	c.SubscribeTopics([]string{"real-time-feed2"}, nil)
	log.Println("Consumer started. Processing messages...")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("Caught signal %v: terminating\n", sig)
			run = false
		default:
			ev, err := c.ReadMessage(100 * time.Millisecond)
			if err != nil {
				continue
			}
			// processing time
			time.Sleep(1 * time.Second)
			// Print the message with a timestamp
			fmt.Printf("[%s] Processed message from %s: %s\n",
				time.Now().Format("15:04:05"), ev.TopicPartition, string(ev.Value))
		}
	}
}
