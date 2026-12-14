// Package targetpolicy resolves collector destinations only inside explicitly
// configured CIDR ranges and pins each connection to the checked address.
package targetpolicy

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"time"
)

type Resolver interface {
	LookupIPAddr(context.Context, string) ([]net.IPAddr, error)
}

type Policy struct {
	Ranges        []*net.IPNet
	Resolver      Resolver
	Dialer        *net.Dialer
	AllowLoopback bool
}

func FromEnvironment() (*Policy, error) {
	var ranges []*net.IPNet
	for _, value := range strings.Split(os.Getenv("HOMEMONITOR_ALLOWED_TARGET_CIDRS"), ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		_, network, err := net.ParseCIDR(value)
		if err != nil {
			return nil, errors.New("target CIDR policy is invalid")
		}
		ones, bits := network.Mask.Size()
		if (bits == 32 && ones < 8) || (bits == 128 && ones < 32) {
			return nil, errors.New("target CIDR policy is too broad")
		}
		ranges = append(ranges, network)
	}
	allowLoopback := os.Getenv("HOMEMONITOR_ALLOW_LOOPBACK_TARGETS")
	if allowLoopback != "" && allowLoopback != "true" {
		return nil, errors.New("loopback target override is invalid")
	}
	return &Policy{Ranges: ranges, Resolver: net.DefaultResolver, Dialer: &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}, AllowLoopback: allowLoopback == "true"}, nil
}

func (p *Policy) Resolve(ctx context.Context, host string) (net.IP, error) {
	if p == nil || len(p.Ranges) == 0 || host == "" {
		return nil, errors.New("collector destination is not allowlisted")
	}
	var addresses []net.IPAddr
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
		addresses = []net.IPAddr{{IP: ip}}
	} else {
		resolver := p.Resolver
		if resolver == nil {
			resolver = net.DefaultResolver
		}
		var err error
		addresses, err = resolver.LookupIPAddr(ctx, host)
		if err != nil || len(addresses) == 0 {
			return nil, errors.New("collector destination cannot be resolved")
		}
	}
	var selected net.IP
	for _, address := range addresses {
		ip := address.IP
		if ip == nil || ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || (ip.IsLoopback() && !p.AllowLoopback) || !p.allowed(ip) {
			return nil, errors.New("collector destination is outside the configured allowlist")
		}
		if selected == nil {
			selected = append(net.IP(nil), ip...)
		}
	}
	if selected == nil {
		return nil, errors.New("collector destination is not allowlisted")
	}
	return selected, nil
}

func (p *Policy) allowed(ip net.IP) bool {
	for _, network := range p.Ranges {
		if network != nil && network.Contains(ip) {
			return true
		}
	}
	return false
}

func (p *Policy) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.New("collector destination is invalid")
	}
	ip, err := p.Resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	dialer := p.Dialer
	if dialer == nil {
		dialer = &net.Dialer{Timeout: 5 * time.Second}
	}
	return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
}
