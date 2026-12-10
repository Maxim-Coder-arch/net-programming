package multicast

import (
	"encoding/json"
	"fmt"
	"time"
)

type Message struct {
	Number int       `json:"number"`
	SentAt time.Time `json:"sent_at"`
}

func (m Message) Encode() ([]byte, error) {
	payload, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode message: %w", err)
	}

	return payload, nil
}

func DecodeMessage(payload []byte) (Message, error) {
	var msg Message

	if err := json.Unmarshal(payload, &msg); err != nil {
		return Message{}, fmt.Errorf("decode message: %w", err)
	}

	return msg, nil
}
