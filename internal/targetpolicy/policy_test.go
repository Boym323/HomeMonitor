package targetpolicy

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
)

type resolverFunc func(context.Context, string) ([]net.IPAddr, error)

func (f resolverFunc) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return f(ctx, host)
}

func TestDialContextRechecksDNSBeforeConnecting(t *testing.T) {
	_, allowed, _ := net.ParseCIDR("192.0.2.0/24")
	var calls atomic.Int32
	p := &Policy{Ranges: []*net.IPNet{allowed}, Resolver: resolverFunc(func(context.Context, string) ([]net.IPAddr, error) {
		if calls.Add(1) == 1 {
			return []net.IPAddr{{IP: net.ParseIP("192.0.2.10")}}, nil
		}
		return []net.IPAddr{{IP: net.ParseIP("169.254.169.254")}}, nil
	})}
	if _, err := p.Resolve(context.Background(), "device.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DialContext(context.Background(), "tcp", "device.example:443"); err == nil {
		t.Fatal("dial did not reject a destination changed after validation")
	}
	if calls.Load() != 2 {
		t.Fatalf("DNS was looked up %d times, want validation and dial checks", calls.Load())
	}
}

func TestResolvePropagatesContextToResolver(t *testing.T) {
	_, allowed, _ := net.ParseCIDR("192.0.2.0/24")
	p := &Policy{Ranges: []*net.IPNet{allowed}, Resolver: resolverFunc(func(ctx context.Context, _ string) ([]net.IPAddr, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("synthetic resolver error")
	})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Resolve(ctx, "device.example"); err == nil {
		t.Fatal("accepted destination after cancellation")
	}
}

func TestResolveRequiresEveryAnswerInsideExplicitAllowlist(t *testing.T) {
	_, allowed, _ := net.ParseCIDR("192.0.2.0/24")
	p := &Policy{Ranges: []*net.IPNet{allowed}, Resolver: resolverFunc(func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("192.0.2.10")}}, nil
	})}
	if ip, err := p.Resolve(context.Background(), "device.example"); err != nil || !ip.Equal(net.ParseIP("192.0.2.10")) {
		t.Fatalf("allowlisted host rejected: %v %v", ip, err)
	}
	p.Resolver = resolverFunc(func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("192.0.2.10")}, {IP: net.ParseIP("127.0.0.1")}}, nil
	})
	if _, err := p.Resolve(context.Background(), "rebound.example"); err == nil {
		t.Fatal("accepted DNS answer set containing a loopback address")
	}
}

func TestResolveRejectsEmptyAndBroadPolicy(t *testing.T) {
	p := &Policy{}
	if _, err := p.Resolve(context.Background(), "192.0.2.1"); err == nil {
		t.Fatal("accepted destination with no allowlist")
	}
	t.Setenv("HOMEMONITOR_ALLOWED_TARGET_CIDRS", "0.0.0.0/0")
	if _, err := FromEnvironment(); err == nil {
		t.Fatal("accepted unrestricted target CIDR")
	}
	t.Setenv("HOMEMONITOR_ALLOWED_TARGET_CIDRS", "127.0.0.0/8")
	t.Setenv("HOMEMONITOR_ALLOW_LOOPBACK_TARGETS", "")
	p, err := FromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Resolve(context.Background(), "127.0.0.1"); err == nil {
		t.Fatal("allowed loopback without the development override")
	}
	t.Setenv("HOMEMONITOR_ALLOW_LOOPBACK_TARGETS", "true")
	p, err = FromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	if ip, err := p.Resolve(context.Background(), "127.0.0.1"); err != nil || !ip.Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("explicit loopback override rejected: %v %v", ip, err)
	}
}
