package forwarder

import (
	"context"
	"net"
)

// Outbound opens the connections that leave the virtual network, for a network
// whose traffic must take a way of its own, such as a proxy. Addresses are
// "host:port" with a literal IP address, the one the guest used.
//
// With an Outbound the forwarders never dial from the host themselves.
type Outbound interface {
	// DialTCP returns once the far end accepted the connection or refused it.
	DialTCP(ctx context.Context, address string) (net.Conn, error)
	// ForwardsUDP reports whether datagrams can leave at all. It must not
	// block. While it is false the guest gets a port unreachable.
	ForwardsUDP() bool
	// DialUDP returns a connection that reads and writes whole datagrams.
	DialUDP(ctx context.Context, address string) (net.Conn, error)
}

// hostOutbound uses the host's own network.
type hostOutbound struct{}

func (hostOutbound) DialTCP(ctx context.Context, address string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", address)
}

func (hostOutbound) ForwardsUDP() bool { return true }

func (hostOutbound) DialUDP(ctx context.Context, address string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "udp", address)
}

// HostOutbound returns the Outbound that dials from the host.
func HostOutbound() Outbound { return hostOutbound{} }
