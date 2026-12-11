package chrony

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const trackingFixture = "C0000214,192.0.2.20,3,1792095344.238626855,0.000006523,-0.000006747,0.000035822,3.225,-0.000,0.129,0.013639022,0.001100737,64.2,Normal\n"

func TestCollectReadsOnlyLocalTrackingAndMapsMetrics(t *testing.T) {
	dir := t.TempDir()
	command := filepath.Join(dir, "chronyc-fixture")
	script := "#!/bin/sh\n[ \"$1 $2 $3 $5\" = \"-n -c -h tracking\" ] || exit 9\n[ \"$4\" = \"/run/chrony/chronyd.sock\" ] || exit 10\nprintf '%s' '" + trackingFixture + "'\n"
	if err := os.WriteFile(command, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	collector, err := New(map[string]Source{"clock": {Socket: "unix:///run/chrony/chronyd.sock", Timeout: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	collector.Binary = command
	collector.Now = func() time.Time { return time.Unix(100, 0) }
	samples, err := collector.Collect(context.Background(), "clock")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 9 || samples[0].Metric != "chrony_stratum" || samples[0].Value != 3 || samples[1].Value != 0.000006523 || samples[8].Metric != "chrony_synchronized" || samples[8].Value != 1 {
		t.Fatalf("unexpected Chrony samples: %+v", samples)
	}
}

func TestParseTrackingRejectsMalformedAndUnsynchronizedStatesRemainExplicit(t *testing.T) {
	for _, input := range [][]byte{nil, []byte("not,csv\n"), []byte(trackingFixture + trackingFixture), []byte("C0000214,host,NaN,0,0,0,0,0,0,0,0,0,0,Normal\n")} {
		if _, err := parseTracking(input); err == nil {
			t.Errorf("accepted malformed Chrony response %q", input)
		}
	}
	input := "C0000214,192.0.2.20,3,1792095344.238626855,0,0,0,0,0,0,0,0,64.2,Not synchronised\n"
	parsed, err := parseTracking([]byte(input))
	if err != nil || parsed.leapStatus != "Not synchronised" {
		t.Fatalf("did not retain unsynchronized status: %+v %v", parsed, err)
	}
}
