package main

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {

	// Create a new producer instance
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":                     "localhost:9095",
		"enable.idempotence":                    true,
		"acks":                                  "all",
		"retries":                               10,
		"max.in.flight.requests.per.connection": 5,
	})
	if err != nil {
		panic(err)
	}

	defer p.Close()

	// Topic to produce messages to
	topic := "user-profiles"

	// Message to send
	message := "Hello4 from Go"

	// Asynchronously produce a message
	err = p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          []byte(message),
	}, nil)
	if err != nil {
		panic(err)
	}

	// fmt.Println("Message sent successfully!")
	fmt.Println("Message was successfully handed off to the producer's internal buffer!")

}
