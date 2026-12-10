package multicast

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func TestAddr(t *testing.T) {
	const want = "239.0.0.1:5555"

	if got := Addr(); got != want {
		t.Fatalf("Addr() = %q, want %q", got, want)
	}
}

func TestMessageRoundTrip(t *testing.T) {
	sentAt := time.Date(2026, time.December, 10, 12, 30, 0, 0, time.UTC)
	msg := Message{Number: 512, SentAt: sentAt}

	payload, err := msg.Encode()
	if err != nil {
		t.Fatalf("Encode() error: %v", err)
	}

	decoded, err := DecodeMessage(payload)
	if err != nil {
		t.Fatalf("DecodeMessage() error: %v", err)
	}

	if decoded.Number != msg.Number {
		t.Errorf("Number = %d, want %d", decoded.Number, msg.Number)
	}

	if !decoded.SentAt.Equal(msg.SentAt) {
		t.Errorf("SentAt = %s, want %s", decoded.SentAt, msg.SentAt)
	}
}

func TestDecodeMessageInvalidPayload(t *testing.T) {
	if _, err := DecodeMessage([]byte("not a json")); err == nil {
		t.Fatal("DecodeMessage() error = nil, want error")
	}
}

func TestPublisherSubscriberDelivery(t *testing.T) {
	target := fmt.Sprintf("%s:%d", GroupAddress, freeUDPPort(t))

	subscriber, err := newSubscriber(target)
	if err != nil {
		t.Skipf("multicast is unavailable: %v", err)
	}
	defer subscriber.Close()

	publisher, err := newPublisher(target)
	if err != nil {
		t.Fatalf("newPublisher() error: %v", err)
	}
	defer publisher.Close()

	received := make(chan Message, 1)
	failures := make(chan error, 1)

	go func() {
		msg, _, err := subscriber.Receive()
		if err != nil {
			failures <- err
			return
		}

		received <- msg
	}()

	want := Message{Number: 42, SentAt: time.Now().UTC().Truncate(time.Microsecond)}
	deadline := time.After(3 * time.Second)

	for {
		if err := publisher.Publish(want); err != nil {
			t.Fatalf("Publish() error: %v", err)
		}

		select {
		case msg := <-received:
			if msg.Number != want.Number {
				t.Fatalf("Number = %d, want %d", msg.Number, want.Number)
			}
			return
		case err := <-failures:
			t.Fatalf("Receive() error: %v", err)
		case <-deadline:
			t.Fatal("message was not delivered within timeout")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func freeUDPPort(t *testing.T) int {
	t.Helper()

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer conn.Close()

	return conn.LocalAddr().(*net.UDPAddr).Port
}
