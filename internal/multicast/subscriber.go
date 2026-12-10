package multicast

import (
	"fmt"
	"net"
	"time"

	"golang.org/x/net/ipv4"
)

type Subscriber struct {
	raw  *net.UDPConn
	conn *ipv4.PacketConn
}

func NewSubscriber() (*Subscriber, error) {
	return newSubscriber(Addr())
}

func newSubscriber(target string) (*Subscriber, error) {
	group, err := net.ResolveUDPAddr("udp4", target)
	if err != nil {
		return nil, fmt.Errorf("resolve multicast address: %w", err)
	}

	raw, err := net.ListenUDP("udp4", group)
	if err != nil {
		return nil, fmt.Errorf("open subscriber socket: %w", err)
	}

	conn := ipv4.NewPacketConn(raw)

	if err := joinGroup(conn, group); err != nil {
		raw.Close()
		return nil, err
	}

	if err := raw.SetReadBuffer(maxDatagramSize); err != nil {
		raw.Close()
		return nil, fmt.Errorf("set read buffer: %w", err)
	}

	return &Subscriber{raw: raw, conn: conn}, nil
}

func joinGroup(conn *ipv4.PacketConn, group *net.UDPAddr) error {
	interfaces, err := net.Interfaces()
	if err != nil {
		return fmt.Errorf("list interfaces: %w", err)
	}

	joined := 0

	for i := range interfaces {
		iface := &interfaces[i]

		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagMulticast == 0 {
			continue
		}

		if err := conn.JoinGroup(iface, group); err != nil {
			continue
		}

		joined++
	}

	if joined == 0 {
		return fmt.Errorf("join multicast group: no suitable interfaces")
	}

	return nil
}

func (s *Subscriber) Receive() (Message, time.Time, error) {
	buffer := make([]byte, maxDatagramSize)

	size, _, _, err := s.conn.ReadFrom(buffer)
	receivedAt := time.Now()

	if err != nil {
		return Message{}, receivedAt, fmt.Errorf("read datagram: %w", err)
	}

	msg, err := DecodeMessage(buffer[:size])
	if err != nil {
		return Message{}, receivedAt, err
	}

	return msg, receivedAt, nil
}

func (s *Subscriber) Close() error {
	return s.conn.Close()
}
