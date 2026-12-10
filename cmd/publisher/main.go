package main

import (
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"net-programming/internal/multicast"
)

const maxRandomNumber = 1000

func main() {
	log.SetFlags(0)

	publisher, err := multicast.NewPublisher()
	if err != nil {
		log.Fatalf("publisher: %v", err)
	}
	defer publisher.Close()

	log.Printf("publishing to %s every %s", multicast.Addr(), multicast.Interval)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	ticker := time.NewTicker(multicast.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			log.Println("publisher stopped")
			return
		case sentAt := <-ticker.C:
			msg := multicast.Message{
				Number: rand.IntN(maxRandomNumber),
				SentAt: sentAt,
			}

			if err := publisher.Publish(msg); err != nil {
				log.Printf("send failed: %v", err)
				continue
			}

			log.Printf("sent number=%d at %s", msg.Number, msg.SentAt.Format(time.RFC3339Nano))
		}
	}
}
