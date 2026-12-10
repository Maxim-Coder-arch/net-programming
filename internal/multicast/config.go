package multicast

import (
	"fmt"
	"time"
)

const (
	GroupAddress = "239.0.0.1"
	Port         = 5555
	Interval     = 2 * time.Second

	maxDatagramSize = 64 * 1024
)

func Addr() string {
	return fmt.Sprintf("%s:%d", GroupAddress, Port)
}
