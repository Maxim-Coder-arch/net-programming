package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"net-programming/internal/multicast"
)

func main() {
	log.SetFlags(0)

	subscriber, err := multicast.NewSubscriber()
	if err != nil {
		log.Fatalf("subscriber: %v", err)
	}
	defer subscriber.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		subscriber.Close()
	}()

	go func() {
		if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err == nil {
			stop()
		}
	}()

	fmt.Printf("joined %s, press Enter to exit\n\n", multicast.Addr())

	for {
		msg, receivedAt, err := subscriber.Receive()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				fmt.Println("subscriber stopped")
				return
			}

			log.Printf("receive failed: %v", err)
			continue
		}

		fmt.Printf(
			"received number=%d sent_at=%s received_at=%s latency=%s\n",
			msg.Number,
			msg.SentAt.Format(time.RFC3339Nano),
			receivedAt.Format(time.RFC3339Nano),
			receivedAt.Sub(msg.SentAt).Round(time.Microsecond),
		)
	}
}
