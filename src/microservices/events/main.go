package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

// Event — конверт события, публикуемого в Kafka.
type Event struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

var producer sarama.SyncProducer

func main() {
	brokers := strings.Split(getenv("KAFKA_BROKERS", "localhost:9092"), ",")
	producer = newProducer(brokers)

	topics := map[string]string{
		"/api/events/movie":   "movie-events",
		"/api/events/user":    "user-events",
		"/api/events/payment": "payment-events",
	}

	for _, topic := range topics {
		go consume(brokers, topic)
	}

	http.HandleFunc("/api/events/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"status": true})
	})
	for path, topic := range topics {
		http.HandleFunc(path, handleEvent(topic))
	}

	port := getenv("PORT", "8082")
	log.Printf("Starting events service on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

// handleEvent создаёт событие из тела запроса и публикует его в Kafka.
func handleEvent(topic string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil || len(payload) == 0 {
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			return
		}

		event := Event{
			ID:        fmt.Sprintf("%s-%d", topic, time.Now().UnixNano()),
			Type:      strings.TrimSuffix(topic, "-events"),
			Timestamp: time.Now().UTC(),
			Payload:   body,
		}

		value, err := json.Marshal(event)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		partition, offset, err := producer.SendMessage(&sarama.ProducerMessage{
			Topic: topic,
			Key:   sarama.StringEncoder(event.ID),
			Value: sarama.ByteEncoder(value),
		})
		if err != nil {
			log.Printf("produce %s: %v", topic, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		log.Printf("event produced: topic=%s partition=%d offset=%d id=%s", topic, partition, offset, event.ID)
		writeJSON(w, http.StatusCreated, map[string]any{
			"status":    "success",
			"partition": partition,
			"offset":    offset,
			"event":     event,
		})
	}
}

// consume читает сообщения топика и пишет их в лог сервиса.
func consume(brokers []string, topic string) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Consumer.Return.Errors = true

	var consumer sarama.Consumer
	for {
		var err error
		consumer, err = sarama.NewConsumer(brokers, config)
		if err == nil {
			break
		}
		log.Printf("consumer %s: waiting for kafka: %v", topic, err)
		time.Sleep(2 * time.Second)
	}
	defer consumer.Close()

	for {
		pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
		if err != nil {
			log.Printf("consumer %s: %v", topic, err)
			time.Sleep(2 * time.Second)
			continue
		}

		for msg := range pc.Messages() {
			log.Printf("event consumed: topic=%s partition=%d offset=%d value=%s",
				msg.Topic, msg.Partition, msg.Offset, string(msg.Value))
		}

		log.Printf("consumer %s stopped, reconnecting", topic)
		time.Sleep(2 * time.Second)
	}
}

func newProducer(brokers []string) sarama.SyncProducer {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.Return.Successes = true
	config.Producer.Retry.Max = 5

	for {
		p, err := sarama.NewSyncProducer(brokers, config)
		if err == nil {
			return p
		}
		log.Printf("producer: waiting for kafka: %v", err)
		time.Sleep(2 * time.Second)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
