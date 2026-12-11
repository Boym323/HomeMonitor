package snmp

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/gosnmp/gosnmp"
)

func TestCollectUsesOneReadOnlyBoundedGet(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	address := server.LocalAddr().(*net.UDPAddr)
	endpoint := "udp://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(address.Port))
	communityEnv := "HOMEMONITOR_TEST_SNMP_COMMUNITY"
	t.Setenv(communityEnv, "synthetic-community")
	metrics := []Mapping{
		{Name: "test_if_counter", Unit: "bytes", Kind: "counter", OID: "1.3.6.1.2.1.2.2.1.10.1"},
		{Name: "test_if_status", Unit: "state", Kind: "gauge", OID: "1.3.6.1.2.1.2.2.1.8.1"},
	}
	gotRequest := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096)
		_ = server.SetReadDeadline(time.Now().Add(time.Second))
		n, peer, err := server.ReadFrom(buf)
		if err != nil {
			gotRequest <- err
			return
		}
		decoder := &gosnmp.GoSNMP{Version: gosnmp.Version2c}
		request, err := decoder.SnmpDecodePacket(buf[:n])
		if err != nil {
			gotRequest <- err
			return
		}
		if request.PDUType != gosnmp.GetRequest || request.Community != "synthetic-community" || len(request.Variables) != 2 {
			gotRequest <- &testError{"unexpected request shape"}
			return
		}
		response := &gosnmp.SnmpPacket{Version: gosnmp.Version2c, Community: request.Community, PDUType: gosnmp.GetResponse, RequestID: request.RequestID, Variables: []gosnmp.SnmpPDU{
			{Name: ".1.3.6.1.2.1.2.2.1.10.1", Type: gosnmp.Counter32, Value: uint32(1234)},
			{Name: ".1.3.6.1.2.1.2.2.1.8.1", Type: gosnmp.Integer, Value: int(1)},
		}}
		encoded, err := response.MarshalMsg()
		if err == nil {
			_, err = server.WriteTo(encoded, peer)
		}
		gotRequest <- err
	}()
	collector, err := New(map[string]Source{"router": {Endpoint: endpoint, CommunityEnv: communityEnv, Timeout: time.Second, Metrics: metrics}})
	if err != nil {
		t.Fatal(err)
	}
	collector.Now = func() time.Time { return time.Unix(100, 0) }
	samples, err := collector.Collect(context.Background(), "router")
	if err != nil {
		t.Fatal(err)
	}
	if err := <-gotRequest; err != nil {
		t.Fatal(err)
	}
	if len(samples) != 2 || samples[0].Value != 1234 || samples[1].Value != 1 || string(samples[0].Kind) != "counter" {
		t.Fatalf("unexpected SNMP samples: %+v", samples)
	}
}

func TestCollectDoesNotTreatMissingCommunityAsEmptyAuth(t *testing.T) {
	name := "HOMEMONITOR_TEST_SNMP_MISSING"
	t.Setenv(name, "")
	collector, err := New(map[string]Source{"router": {Endpoint: "udp://127.0.0.1:161", CommunityEnv: name, Timeout: time.Second, Metrics: []Mapping{{Name: "test_counter", Unit: "count", Kind: "counter", OID: "1.3.6.1.2.1.1.3.0"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Collect(context.Background(), "router"); err == nil {
		t.Fatal("expected missing environment community to fail")
	}
}

type testError struct{ message string }

func (e *testError) Error() string { return e.message }
