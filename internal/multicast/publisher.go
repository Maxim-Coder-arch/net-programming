package multicast

import (
	"fmt"
	"net"

	"golang.org/x/net/ipv4"
)

type Publisher struct {
	conn  *ipv4.PacketConn
	group *net.UDPAddr
}

func NewPublisher() (*Publisher, error) {
	return newPublisher(Addr())
}

func newPublisher(target string) (*Publisher, error) {
	group, err := net.ResolveUDPAddr("udp4", target)
	if err != nil {
		return nil, fmt.Errorf("resolve multicast address: %w", err)
	}

	conn, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return nil, fmt.Errorf("open publisher socket: %w", err)
	}

	return &Publisher{conn: ipv4.NewPacketConn(conn), group: group}, nil
}

func (p *Publisher) Publish(msg Message) error {
	payload, err := msg.Encode()
	if err != nil {
		return err
	}

	if _, err := p.conn.WriteTo(payload, nil, p.group); err != nil {
		return fmt.Errorf("write datagram: %w", err)
	}

	return nil
}

func (p *Publisher) Close() error {
	return p.conn.Close()
}
