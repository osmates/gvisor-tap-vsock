package forwarder

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/inetaf/tcpproxy"
	log "github.com/sirupsen/logrus"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/waiter"
)

const (
	linkLocalSubnet = "169.254.0.0/16"

	defaultTCPMaxInFlight    = 128
	defaultTCPConnectTimeout = 30 * time.Second
)

func TCP(s *stack.Stack, nat map[tcpip.Address]tcpip.Address, natLock *sync.Mutex, ec2MetadataAccess bool, maxInFlight int, connectTimeout time.Duration, outbound Outbound) *tcp.Forwarder {
	if maxInFlight <= 0 {
		maxInFlight = defaultTCPMaxInFlight
	}
	if connectTimeout <= 0 {
		connectTimeout = defaultTCPConnectTimeout
	}
	return tcp.NewForwarder(s, 0, maxInFlight, func(r *tcp.ForwarderRequest) {
		localAddress := r.ID().LocalAddress

		if !ec2MetadataAccess && isMetadataAddress(localAddress) {
			r.Complete(true)
			return
		}

		natLock.Lock()
		if replaced, ok := nat[localAddress]; ok {
			localAddress = replaced
		} else if isStackAddress(s, localAddress) {
			natLock.Unlock()
			r.Complete(true)
			return
		}
		natLock.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
		conn, err := outbound.DialTCP(ctx, net.JoinHostPort(localAddress.String(), fmt.Sprint(r.ID().LocalPort)))
		cancel()
		if err != nil {
			log.Tracef("outbound.DialTCP() = %v", err)
			r.Complete(true)
			return
		}

		var wq waiter.Queue
		ep, tcpErr := r.CreateEndpoint(&wq)
		r.Complete(false)
		if tcpErr != nil {
			if _, ok := tcpErr.(*tcpip.ErrConnectionRefused); ok {
				// transient error
				log.Debugf("r.CreateEndpoint() = %v", tcpErr)
			} else {
				log.Errorf("r.CreateEndpoint() = %v", tcpErr)
			}
			return
		}

		remote := tcpproxy.DialProxy{
			DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
				return conn, nil
			},
		}
		remote.HandleConn(gonet.NewTCPConn(&wq, ep))
	})
}

func linkLocal() *tcpip.Subnet {
	_, parsedSubnet, _ := net.ParseCIDR(linkLocalSubnet) // CoreOS VM tries to connect to Amazon EC2 metadata service
	subnet, _ := tcpip.NewSubnet(tcpip.AddrFromSlice(parsedSubnet.IP), tcpip.MaskFromBytes(parsedSubnet.Mask))
	return &subnet
}

// ec2MetadataIPv6 is the IPv6 address of the Amazon EC2 instance metadata
// service, the counterpart of 169.254.169.254.
var ec2MetadataIPv6 = tcpip.AddrFrom16Slice(net.ParseIP("fd00:ec2::254").To16())

// isMetadataAddress reports whether connections to addr are blocked unless
// access to the EC2 metadata service is allowed.
func isMetadataAddress(addr tcpip.Address) bool {
	return linkLocal().Contains(addr) || addr == ec2MetadataIPv6
}

// isStackAddress reports whether addr is one of the stack's own addresses, such
// as the gateway's. Only its listeners answer there: on the host's network the
// same address is another machine's or nobody's.
func isStackAddress(s *stack.Stack, addr tcpip.Address) bool {
	for _, addresses := range s.AllAddresses() {
		for _, own := range addresses {
			if own.AddressWithPrefix.Address == addr {
				return true
			}
		}
	}
	return false
}
