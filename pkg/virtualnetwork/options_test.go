package virtualnetwork

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containers/gvisor-tap-vsock/pkg/tap"
	"github.com/containers/gvisor-tap-vsock/pkg/types"
	"github.com/miekg/dns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/loopback"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/icmp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
)

// echoOutbound answers on the connection itself what the guest sends.
type echoOutbound struct {
	dialed chan string
	udp    atomic.Bool
}

func (o *echoOutbound) DialTCP(_ context.Context, address string) (net.Conn, error) {
	o.dialed <- "tcp " + address
	if address == "203.0.113.9:80" {
		return nil, errors.New("refused")
	}
	return o.echo(), nil
}

func (o *echoOutbound) ForwardsUDP() bool { return o.udp.Load() }

func (o *echoOutbound) DialUDP(_ context.Context, address string) (net.Conn, error) {
	o.dialed <- "udp " + address
	return o.echo(), nil
}

func (o *echoOutbound) echo() net.Conn {
	ours, theirs := net.Pipe()
	go func() { _, _ = io.Copy(theirs, theirs) }()
	return ours
}

func servedStack(t *testing.T, opts ...Option) *stack.Stack {
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol, icmp.NewProtocol4},
	})
	t.Cleanup(s.Destroy)
	require.Nil(t, s.CreateNIC(1, loopback.New()))
	require.Nil(t, s.AddProtocolAddress(1, tcpip.ProtocolAddress{
		Protocol:          ipv4.ProtocolNumber,
		AddressWithPrefix: testGatewayIP.WithPrefix(),
	}, stack.AddressProperties{}))
	s.SetSpoofing(1, true)
	s.SetPromiscuousMode(1, true)
	s.SetRouteTable([]tcpip.Route{{Destination: header.IPv4EmptySubnet, NIC: 1}})

	var chosen options
	for _, opt := range opts {
		opt(&chosen)
	}
	pool, err := tap.NewIPPool("10.0.2.0/24")
	require.NoError(t, err)
	_, _, _, err = addServices(&types.Configuration{
		Subnet: "10.0.2.0/24", GatewayIP: "10.0.2.1", GatewayMacAddress: "5a:94:ef:e4:0c:dd",
	}, s, pool, chosen)
	require.NoError(t, err)
	return s
}

func fullAddress(t *testing.T, ip string, port uint16) tcpip.FullAddress {
	parsed := net.ParseIP(ip).To4()
	require.NotNil(t, parsed)
	return tcpip.FullAddress{NIC: 1, Addr: tcpip.AddrFrom4Slice(parsed), Port: port}
}

func assertEchoes(t *testing.T, conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err := conn.Write([]byte("question"))
	require.NoError(t, err)
	answer := make([]byte, 8)
	_, err = io.ReadFull(conn, answer)
	require.NoError(t, err)
	assert.Equal(t, "question", string(answer))
}

func TestOutboundOpensTheGuestsConnections(t *testing.T) {
	outbound := &echoOutbound{dialed: make(chan string, 4)}
	outbound.udp.Store(true)
	s := servedStack(t, WithOutbound(outbound))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := gonet.DialContextTCP(ctx, s, fullAddress(t, "203.0.113.7", 443), ipv4.ProtocolNumber)
	require.NoError(t, err)
	defer conn.Close()
	assert.Equal(t, "tcp 203.0.113.7:443", <-outbound.dialed)
	assertEchoes(t, conn)

	_, err = gonet.DialContextTCP(ctx, s, fullAddress(t, "203.0.113.9", 80), ipv4.ProtocolNumber)
	require.ErrorContains(t, err, "refused")
	<-outbound.dialed

	remote := fullAddress(t, "203.0.113.7", 123)
	datagrams, err := gonet.DialUDP(s, nil, &remote, ipv4.ProtocolNumber)
	require.NoError(t, err)
	defer datagrams.Close()
	assertEchoes(t, datagrams)
	assert.Equal(t, "udp 203.0.113.7:123", <-outbound.dialed)
}

func TestOutboundWithoutUDPRefusesDatagrams(t *testing.T) {
	outbound := &echoOutbound{dialed: make(chan string, 1)}
	s := servedStack(t, WithOutbound(outbound))
	remote := fullAddress(t, "203.0.113.7", 123)
	datagrams, err := gonet.DialUDP(s, nil, &remote, ipv4.ProtocolNumber)
	require.NoError(t, err)
	defer datagrams.Close()
	_, _ = datagrams.Write([]byte("anyone"))

	// An ICMP error doesn't wake a waiting read; the next one returns it.
	require.Eventually(t, func() bool {
		_ = datagrams.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, err := datagrams.Read(make([]byte, 16))
		return isRefused(err)
	}, 5*time.Second, 10*time.Millisecond)
	assert.Empty(t, outbound.dialed)
}

func isRefused(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Err.Error() == (&tcpip.ErrConnectionRefused{}).String()
}

func TestDNSHandlerAnswersEveryQuery(t *testing.T) {
	asked := make(chan string, 2)
	s := servedStack(t, WithDNSHandler(dns.HandlerFunc(func(w dns.ResponseWriter, query *dns.Msg) {
		asked <- query.Question[0].String()
		answer := new(dns.Msg).SetRcode(query, dns.RcodeNotImplemented)
		_ = w.WriteMsg(answer)
	})))
	query := new(dns.Msg).SetQuestion("example.com.", dns.TypeSOA)
	gateway := fullAddress(t, "10.0.2.1", 53)

	datagrams, err := gonet.DialUDP(s, nil, &gateway, ipv4.ProtocolNumber)
	require.NoError(t, err)
	stream, err := gonet.DialTCP(s, gateway, ipv4.ProtocolNumber)
	require.NoError(t, err)
	for _, conn := range []net.Conn{datagrams, stream} {
		defer conn.Close()
		answer, _, err := (&dns.Client{}).ExchangeWithConn(query, &dns.Conn{Conn: conn})
		require.NoError(t, err)
		assert.Equal(t, dns.RcodeNotImplemented, answer.Rcode)
		assert.Equal(t, query.Question[0].String(), <-asked)
	}
}
