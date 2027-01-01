package virtualnetwork

import (
	"github.com/containers/gvisor-tap-vsock/pkg/services/forwarder"
	"github.com/miekg/dns"
)

// Option changes how New builds the virtual network, for what the serialized
// configuration cannot hold.
type Option func(*options)

type options struct {
	outbound   forwarder.Outbound
	dnsHandler dns.Handler
}

// WithOutbound opens the guest's connections to other hosts with outbound
// instead of from the host. Echo requests to other hosts then go unanswered,
// since an Outbound carries TCP and UDP only.
func WithOutbound(outbound forwarder.Outbound) Option {
	return func(o *options) { o.outbound = outbound }
}

// WithDNSHandler answers the guest's DNS queries with handler. The zones and
// the host's resolver are then never asked.
func WithDNSHandler(handler dns.Handler) Option {
	return func(o *options) { o.dnsHandler = handler }
}
