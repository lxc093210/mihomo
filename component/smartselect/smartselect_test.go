package smartselect

import (
	"testing"
	"time"
)

func TestRecordAndMetrics(t *testing.T) {
	Reset()
	Configure(true, false, 8)
	for i := 0; i < 5; i++ {
		Record(Event{Group: "G", Node: "A", Host: "example.com", Network: "tcp",
			ConnectMs: 100, FirstByteMs: 200, UploadBytes: 1000,
			DownloadBytes: 10 << 20, PeakDownMbps: 120, DurationMs: 2000})
	}
	Record(Event{Group: "G", Node: "B", Host: "example.com", Failed: true, Error: "timeout"})
	m := Metrics()
	nodes := m["nodes"].([]NodeMetrics)
	if len(nodes) != 2 {
		t.Fatalf("nodes=%d", len(nodes))
	}
	if nodes[0].FirstByteMedMs != 200 || nodes[0].PeakDownMbps != 120 {
		t.Fatalf("agg wrong: %+v", nodes[0])
	}
	if len(Events(10)) != 6 {
		t.Fatalf("events=%d", len(Events(10)))
	}
}

func TestAdjustWeightRules(t *testing.T) {
	Reset()
	Configure(true, false, 8)
	// fast node with bandwidth history vs lossy node
	for i := 0; i < 4; i++ {
		Record(Event{Group: "G", Node: "fast", Host: "a.com", FirstByteMs: 150,
			UploadBytes: 1, DownloadBytes: 20 << 20, PeakDownMbps: 100, DurationMs: 2000})
	}
	fast := AdjustWeight(ScoreInput{Group: "G", Node: "fast", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150})
	lossy := AdjustWeight(ScoreInput{Group: "G", Node: "lossy", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150, LossRate: 0.10})
	if fast <= lossy {
		t.Fatalf("fast %.4f should beat lossy %.4f (10%% loss = +128ms)", fast, lossy)
	}
	// cooldown kills bandwidth bonus: fail the fast node, weight must drop
	Record(Event{Group: "G", Node: "fast", Failed: true})
	cooled := AdjustWeight(ScoreInput{Group: "G", Node: "fast", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150})
	if cooled >= fast {
		t.Fatalf("cooldown %.4f should be < %.4f", cooled, fast)
	}
	// disabled = stock behaviour
	Configure(false, false, 8)
	if got := AdjustWeight(ScoreInput{BaseWeight: 0.8}); got != 0.8 {
		t.Fatalf("disabled must return base, got %v", got)
	}
	Configure(true, false, 8)
}

func TestStallHeuristicAndKickAudit(t *testing.T) {
	Reset()
	Configure(true, true, 5)
	Record(Event{Group: "G", Node: "A", Host: "v.com", UploadBytes: 5000,
		DownloadBytes: 0, DurationMs: 20000})
	ev := Events(1)[0]
	if !ev.Stalled {
		t.Fatal("expected stalled=true")
	}
	RecordKick(KickAudit{Group: "G", Node: "A", Host: "v.com", StallSecs: 5, Reason: "test"})
	m := Metrics()
	if len(m["kicks"].([]KickAudit)) != 1 {
		t.Fatal("kick audit missing")
	}
	_ = time.Now
}

func TestDialFailureCooldownHardFloor(t *testing.T) {
	Reset()
	Configure(true, false, 8)
	// proven live node
	Record(Event{Group: "硅谷自动", Node: "HY2", Host: "a.com", FirstByteMs: 170, DownloadBytes: 1 << 20, DurationMs: 1000})
	if !HasSuccess("硅谷自动", "HY2") {
		t.Fatal("HY2 should be proven")
	}
	// dead node fails dial synchronously
	NoteFailure("硅谷自动", "Reality8443")
	if !InCooldown("硅谷自动", "Reality8443") {
		t.Fatal("dead node must be in cooldown immediately")
	}
	w := AdjustWeight(ScoreInput{Group: "硅谷自动", Node: "Reality8443", BaseWeight: 0.9, LatencyMs: 100, Failed: true})
	if w > 0.05 {
		t.Fatalf("failed weight %.4f must be floored <=0.05 (below AllowedWeight 0.4)", w)
	}
	// async Record of same failure must not double-escalate
	Record(Event{Group: "硅谷自动", Node: "Reality8443", Failed: true, Error: "i/o timeout"})
	m := Metrics()
	for _, n := range m["nodes"].([]NodeMetrics) {
		if n.Node == "Reality8443" && (!n.InCooldown || n.Failures != 1) {
			t.Fatalf("dead node metrics wrong: %+v", n)
		}
	}
	// success clears cooldown
	Record(Event{Group: "硅谷自动", Node: "Reality8443", FirstByteMs: 200, DownloadBytes: 1 << 20, DurationMs: 1000})
	if InCooldown("硅谷自动", "Reality8443") {
		t.Fatal("success must clear cooldown")
	}
	if cooldownFor(1) != 5*time.Minute || cooldownFor(2) != 10*time.Minute || cooldownFor(9) != 30*time.Minute {
		t.Fatal("cooldown escalation wrong")
	}
}
