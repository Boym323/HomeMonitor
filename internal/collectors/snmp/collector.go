// Package snmp implements bounded, read-only SNMPv2c GET collection.
package snmp

import (
	"context"
	"errors"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/series"
	"github.com/Boym323/HomeMonitor/internal/targetpolicy"
	"github.com/gosnmp/gosnmp"
)

type Mapping struct{ Name, Unit, Kind, OID string }
type Source struct {
	Endpoint, CommunityEnv string
	Timeout                time.Duration
	Metrics                []Mapping
}
type Collector struct {
	Sources map[string]Source
	Now     func() time.Time
	Policy  *targetpolicy.Policy
}

func FromInventory(entries []config.Collector) (*Collector, error) {
	sources := make(map[string]Source)
	for _, entry := range entries {
		if entry.Module != "snmp_v2c" {
			continue
		}
		if _, ok := sources[entry.Target]; ok {
			return nil, errors.New("duplicate SNMP target")
		}
		source := Source{Endpoint: entry.Endpoint, CommunityEnv: entry.CommunityEnv, Timeout: time.Duration(entry.Timeout)}
		for _, metric := range entry.Metrics {
			source.Metrics = append(source.Metrics, Mapping{Name: metric.Name, Unit: metric.Unit, Kind: metric.Kind, OID: metric.OID})
		}
		sources[entry.Target] = source
	}
	collector, err := New(sources)
	if err != nil {
		return nil, err
	}
	policy, err := targetpolicy.FromEnvironment()
	if err != nil {
		return nil, err
	}
	collector.Policy = policy
	return collector, nil
}

func New(sources map[string]Source) (*Collector, error) {
	if len(sources) > 512 {
		return nil, errors.New("too many SNMP sources")
	}
	copySources := make(map[string]Source, len(sources))
	for target, source := range sources {
		cfg := config.Collector{Endpoint: source.Endpoint, CommunityEnv: source.CommunityEnv}
		for _, metric := range source.Metrics {
			cfg.Metrics = append(cfg.Metrics, config.Metric{Name: metric.Name, Unit: metric.Unit, Kind: metric.Kind, OID: metric.OID})
		}
		if target == "" || config.ValidateSNMPSource(cfg) != nil {
			return nil, errors.New("invalid SNMP source")
		}
		if source.Timeout <= 0 || source.Timeout > 30*time.Second {
			return nil, errors.New("invalid SNMP timeout")
		}
		source.Metrics = append([]Mapping(nil), source.Metrics...)
		copySources[target] = source
	}
	return &Collector{Sources: copySources, Now: time.Now}, nil
}

func (c *Collector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	source, ok := c.Sources[target]
	if !ok {
		return nil, errors.New("unknown SNMP target")
	}
	community := os.Getenv(source.CommunityEnv)
	if community == "" || len(community) > 128 {
		return nil, errors.New("SNMP community environment variable is empty or invalid")
	}
	u, _ := url.Parse(source.Endpoint)
	host, portText, err := net.SplitHostPort(u.Host)
	if err != nil {
		return nil, errors.New("invalid SNMP endpoint")
	}
	if c.Policy != nil {
		ip, err := c.Policy.Resolve(ctx, host)
		if err != nil {
			return nil, errors.New("SNMP destination is not allowlisted")
		}
		host = ip.String()
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return nil, errors.New("invalid SNMP endpoint")
	}
	ctx, cancel := context.WithTimeout(ctx, source.Timeout)
	defer cancel()
	client := &gosnmp.GoSNMP{Target: host, Port: uint16(port), Transport: "udp", Community: community, Version: gosnmp.Version2c, Context: ctx, Timeout: source.Timeout, Retries: 0, ExponentialTimeout: false}
	if err := client.Connect(); err != nil {
		return nil, errors.New("SNMP connection failed")
	}
	defer client.Conn.Close()
	oids := make([]string, len(source.Metrics))
	for i, metric := range source.Metrics {
		oids[i] = metric.OID
	}
	packet, err := client.Get(oids)
	if err != nil || packet == nil || packet.Error != gosnmp.NoError || len(packet.Variables) != len(source.Metrics) {
		return nil, errors.New("SNMP GET failed or returned incomplete mappings")
	}
	values := make(map[string]gosnmp.SnmpPDU, len(packet.Variables))
	for _, pdu := range packet.Variables {
		if _, exists := values[pdu.Name]; exists {
			return nil, errors.New("SNMP response contains duplicate OIDs")
		}
		values[pdu.Name] = pdu
	}
	now := time.Now()
	if c.Now != nil {
		now = c.Now()
	}
	samples := make([]series.Sample, 0, len(source.Metrics))
	for _, mapping := range source.Metrics {
		pdu, found := values["."+strings.TrimPrefix(mapping.OID, ".")]
		if !found {
			pdu, found = values[strings.TrimPrefix(mapping.OID, ".")]
		}
		if !found || pdu.Type == gosnmp.NoSuchObject || pdu.Type == gosnmp.NoSuchInstance {
			return nil, errors.New("SNMP response is missing a configured OID")
		}
		value, ok := numericValue(pdu, mapping.Kind)
		if !ok {
			return nil, errors.New("SNMP response has an unsupported value type")
		}
		kind := series.Gauge
		if mapping.Kind == "counter" {
			kind = series.Counter
		}
		samples = append(samples, series.Sample{Metric: mapping.Name, Unit: mapping.Unit, Kind: kind, Labels: map[string]string{"collector": "snmp_v2c"}, Time: now.UTC(), Value: value})
	}
	return samples, nil
}

func numericValue(pdu gosnmp.SnmpPDU, kind string) (float64, bool) {
	allowed := pdu.Type == gosnmp.Integer || pdu.Type == gosnmp.Gauge32 || pdu.Type == gosnmp.Uinteger32 || pdu.Type == gosnmp.TimeTicks
	if kind == "counter" {
		allowed = pdu.Type == gosnmp.Counter32 || pdu.Type == gosnmp.Counter64
	}
	if !allowed {
		return 0, false
	}
	n := gosnmp.ToBigInt(pdu.Value)
	if n == nil {
		return 0, false
	}
	v, _ := new(big.Float).SetInt(n).Float64()
	return v, !math.IsNaN(v) && !math.IsInf(v, 0)
}
