package smartselect

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestRecordAndMetrics(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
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
	Configure(true, false, true, 8, 0)
	// fast node with bandwidth history vs lossy node
	for i := 0; i < 4; i++ {
		Record(Event{Group: "G", Node: "node-b", Host: "a.com", FirstByteMs: 150,
			UploadBytes: 1, DownloadBytes: 20 << 20, PeakDownMbps: 100, DurationMs: 2000})
	}
	fast := AdjustWeight(ScoreInput{Group: "G", Node: "node-b", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150})
	lossy := AdjustWeight(ScoreInput{Group: "G", Node: "lossy", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150, LossRate: 0.10})
	if fast <= lossy {
		t.Fatalf("fast %.4f should beat lossy %.4f (10%% loss = +128ms)", fast, lossy)
	}
	// cooldown kills bandwidth bonus: fail the fast node, weight must drop
	Record(Event{Group: "G", Node: "node-b", Failed: true})
	cooled := AdjustWeight(ScoreInput{Group: "G", Node: "node-b", Host: "a.com", BaseWeight: 0.8, LatencyMs: 150})
	if cooled >= fast {
		t.Fatalf("cooldown %.4f should be < %.4f", cooled, fast)
	}
	// disabled = stock behaviour
	Configure(false, false, true, 8, 0)
	if got := AdjustWeight(ScoreInput{BaseWeight: 0.8}); got != 0.8 {
		t.Fatalf("disabled must return base, got %v", got)
	}
	Configure(true, false, true, 8, 0)
}

func TestStallHeuristicAndKickAudit(t *testing.T) {
	Reset()
	Configure(true, true, true, 5, 0)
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
	Configure(true, false, true, 8, 0)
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
	// success clears cooldown (r: connection dialed after cooldown imposed)
	Record(Event{Group: "硅谷自动", Node: "Reality8443", Time: time.Now().Add(2 * time.Second), FirstByteMs: 200, DownloadBytes: 1 << 20, DurationMs: 1000})
	if InCooldown("硅谷自动", "Reality8443") {
		t.Fatal("success must clear cooldown")
	}
	if cooldownFor(1) != 5*time.Minute || cooldownFor(2) != 10*time.Minute || cooldownFor(9) != 30*time.Minute {
		t.Fatal("cooldown escalation wrong")
	}
}

func TestRetryCountersAndLossPenaltyConfig(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	if !RetryEnabled() || LossPenaltyMs() != DefaultLossPenaltyMs {
		t.Fatal("retry default on, loss penalty default 12.8")
	}
	NoteRetry(true)
	NoteRetry(false)
	m := Metrics()
	if m["retries"].(int64) != 2 || m["retrySuccess"].(int64) != 1 {
		t.Fatalf("retry counters wrong: %v %v", m["retries"], m["retrySuccess"])
	}
	// Surge-level loss penalty: 10% loss at 50ms/1% must hurt much more
	base := AdjustWeight(ScoreInput{Group: "G", Node: "x", BaseWeight: 0.8, LatencyMs: 150, LossRate: 0.10})
	Configure(true, false, true, 8, 50)
	if LossPenaltyMs() != 50 {
		t.Fatal("loss penalty not applied")
	}
	surge := AdjustWeight(ScoreInput{Group: "G", Node: "x", BaseWeight: 0.8, LatencyMs: 150, LossRate: 0.10})
	if surge >= base {
		t.Fatalf("50ms/1%% penalty %.4f should be < 12.8ms %.4f", surge, base)
	}
	Configure(true, false, false, 8, DefaultLossPenaltyMs)
	if RetryEnabled() {
		t.Fatal("retry switch off must disable")
	}
	Configure(true, false, true, 8, 0)
}

func TestSiteMemorySuffixASNAndFailureDrop(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	keys := SiteKeys("www.example.co.uk", "13335")
	if len(keys) != 3 || keys[1] != "suffix:example.co.uk" || keys[2] != "asn:13335" {
		t.Fatalf("site keys wrong: %v", keys)
	}
	Record(Event{Group: "G", Node: "good", Host: "a.example.com", ASN: "13335", FirstByteMs: 100, DownloadBytes: 1 << 20, DurationMs: 1000})
	// sibling host under same suffix gets the bonus for the remembered node
	withMem := AdjustWeight(ScoreInput{Group: "G", Node: "good", Host: "b.example.com", BaseWeight: 0.8, LatencyMs: 100})
	without := AdjustWeight(ScoreInput{Group: "G", Node: "other", Host: "b.example.com", BaseWeight: 0.8, LatencyMs: 100})
	if withMem <= without {
		t.Fatalf("suffix memory bonus missing: %.4f vs %.4f", withMem, without)
	}
	// failure drops host+suffix+ASN pins for that node (pin-leak regression)
	Record(Event{Group: "G", Node: "good", Host: "a.example.com", ASN: "13335", Failed: true, Error: "i/o timeout"})
	mu.Lock()
	_, hostOK := sites[siteMapKey("G", "host:a.example.com")]
	_, suffixOK := sites[siteMapKey("G", "suffix:example.com")]
	_, asnOK := sites[siteMapKey("G", "asn:13335")]
	mu.Unlock()
	if hostOK || suffixOK || asnOK {
		t.Fatal("failure must drop all site pins for the failed node")
	}
}

func TestStallFalsePositiveAndDecay(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// Normal Keep-Alive small response (OCSP / HTTP 304) must NOT stall or cooldown
	Record(Event{Group: "洛杉矶自动", Node: "HY2", Host: "ocsp.digicert.com", Network: "tcp",
		FirstByteMs: 120, UploadBytes: 300, DownloadBytes: 756, DurationMs: 30491})
	Record(Event{Group: "洛杉矶自动", Node: "HY2", Host: "ctldl.windowsupdate.com", Network: "tcp",
		FirstByteMs: 150, UploadBytes: 250, DownloadBytes: 404, DurationMs: 65640})
	// Anonymous UDP keep-alive must NOT stall or cooldown
	Record(Event{Group: "硅谷自动", Node: "HY2", Host: "", Network: "udp",
		UploadBytes: 64, DownloadBytes: 0, DurationMs: 60613})
	if InCooldown("洛杉矶自动", "HY2") || InCooldown("硅谷自动", "HY2") {
		t.Fatal("small keep-alive or anonymous UDP must not trigger cooldown")
	}
	for _, ev := range Events(3) {
		if ev.Stalled {
			t.Fatalf("unexpected stalled=true on %+v", ev)
		}
	}

	// Real 0-byte TCP stall: 1st stall records but does not hard-cool; 2nd consecutive stall cools
	Record(Event{Group: "G", Node: "S", Host: "dead.example.com", Network: "tcp",
		UploadBytes: 512, DownloadBytes: 0, FirstByteMs: 0, DurationMs: 15000})
	if !Events(1)[0].Stalled {
		t.Fatal("expected real 0-byte TCP stall to set Stalled=true")
	}
	if InCooldown("G", "S") {
		t.Fatal("single stall must not hard-cool immediately")
	}
	Record(Event{Group: "G", Node: "S", Host: "dead2.example.com", Network: "tcp",
		UploadBytes: 512, DownloadBytes: 0, FirstByteMs: 0, DurationMs: 15000})
	if !InCooldown("G", "S") {
		t.Fatal("2 consecutive real stalls must trigger cooldown")
	}

	// Sustained successes clear cooldown and decay historical stalls.
	// r: successes must be connections dialed after the cooldown was
	// imposed (Time-DurationMs > cooldownSetAt), hence future Time.
	for i := 0; i < 10; i++ {
		Record(Event{Group: "G", Node: "S", Host: "ok.example.com", Network: "tcp",
			Time:        time.Now().Add(2 * time.Second),
			FirstByteMs: 100, UploadBytes: 200, DownloadBytes: 4096, DurationMs: 500})
	}
	if InCooldown("G", "S") {
		t.Fatal("successes must clear stall cooldown")
	}
	mu.Lock()
	stallsLeft := nodes[key("G", "S")].stalls
	mu.Unlock()
	if stallsLeft >= 2 {
		t.Fatalf("expected stalls to decay after 10 successes, still %d", stallsLeft)
	}
}

func TestSiteMemoryGroupIsolation(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	Record(Event{Group: "香港自动", Node: "HK-04", Host: "www.youtube.com", ASN: "15169",
		FirstByteMs: 80, DownloadBytes: 1 << 20, DurationMs: 1000})
	Record(Event{Group: "硅谷自动", Node: "SV-01", Host: "www.youtube.com", ASN: "15169",
		FirstByteMs: 150, DownloadBytes: 1 << 20, DurationMs: 1000})

	// Both groups must keep their own independent pin for www.youtube.com
	hkPin := AdjustWeight(ScoreInput{Group: "香港自动", Node: "HK-04", Host: "www.youtube.com", ASN: "15169", BaseWeight: 0.8, LatencyMs: 100})
	hkOther := AdjustWeight(ScoreInput{Group: "香港自动", Node: "HK-02", Host: "www.youtube.com", ASN: "15169", BaseWeight: 0.8, LatencyMs: 100})
	svPin := AdjustWeight(ScoreInput{Group: "硅谷自动", Node: "SV-01", Host: "www.youtube.com", ASN: "15169", BaseWeight: 0.8, LatencyMs: 150})
	svOther := AdjustWeight(ScoreInput{Group: "硅谷自动", Node: "SV-02", Host: "www.youtube.com", ASN: "15169", BaseWeight: 0.8, LatencyMs: 150})
	if hkPin <= hkOther {
		t.Fatalf("HK group pin lost: %.4f vs %.4f", hkPin, hkOther)
	}
	if svPin <= svOther {
		t.Fatalf("SV group pin overwritten by HK group: %.4f vs %.4f", svPin, svOther)
	}
}

func TestNormalCloseNotFailure(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// WS normal close after downloading: not a failure, no cooldown, pin kept
	Record(Event{Group: "香港自动", Node: "05｜香港 SaaS", Host: "rr5---sn-a5mlrnlz.googlevideo.com",
		Network: "tcp", FirstByteMs: 416, UploadBytes: 1000, DownloadBytes: 4986,
		PeakDownMbps: 429.6, DurationMs: 60413, Failed: true, Error: "ws closed: 1000"})
	if InCooldown("香港自动", "05｜香港 SaaS") {
		t.Fatal("ws closed: 1000 after download must not cool down")
	}
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Failures != 0 || n.FailureRate != 0 {
			t.Fatalf("normal close counted as failure: %+v", n)
		}
	}
	if Events(1)[0].Failed {
		t.Fatal("event must be normalized to Failed=false")
	}
	// case-insensitive variants with bytes downloaded
	for _, e := range []string{"WS Closed: 1001", "EOF", "read: use of closed network connection", "context canceled"} {
		Record(Event{Group: "G", Node: "N", Host: "a.com", DownloadBytes: 100, Failed: true, Error: e})
	}
	if InCooldown("G", "N") {
		t.Fatal("normal-close variants must not cool down")
	}
	// real failure with no bytes still counts and cools
	Record(Event{Group: "G", Node: "dead", Host: "a.com", DownloadBytes: 0, Failed: true, Error: "i/o timeout"})
	if !InCooldown("G", "dead") {
		t.Fatal("i/o timeout with 0 bytes must cool down")
	}
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "dead" && n.Failures != 1 {
			t.Fatalf("real failure not counted: %+v", n)
		}
	}
}

func TestColdStartExploresFasterNode(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// slow proven node first in config, fast unproven second, dead third
	cands := []Candidate{
		{Name: "node-a", Delay: 200, Proven: true, Index: 0},
		{Name: "node-b", Delay: 60, Proven: false, Index: 1},
		{Name: "dead", Delay: 0xffff, Cooled: true, Index: 2},
	}
	SortCandidates(cands, 100, false)
	if cands[0].Name != "node-b" {
		t.Fatalf("must explore fast node, got order %s,%s,%s", cands[0].Name, cands[1].Name, cands[2].Name)
	}
	if cands[2].Name != "dead" {
		t.Fatal("cooled dead node must stay last/excluded")
	}
	// within tolerance, proven keeps priority (no jitter churn)
	cands = []Candidate{
		{Name: "node-a", Delay: 150, Proven: true, Index: 0},
		{Name: "node-b", Delay: 100, Proven: false, Index: 1},
	}
	SortCandidates(cands, 100, false)
	if cands[0].Name != "node-a" {
		t.Fatal("within tolerance proven should keep priority")
	}
	// unknown delay unproven must not beat proven (b-version dead-node guard)
	cands = []Candidate{
		{Name: "node-a", Delay: 200, Proven: true, Index: 0},
		{Name: "unknown", Delay: 0xffff, Proven: false, Index: 1},
	}
	SortCandidates(cands, 100, false)
	if cands[0].Name != "node-a" {
		t.Fatal("unknown-delay node must not beat proven")
	}
}

func TestRemoteTargetErrorNotNodeFailure(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	remoteErr := "remote error: open connection to 174.132.167.252:443 using outbound/direct[direct]: dial tcp 174.132.167.252:443: i/o timeout"
	// sync path: no cooldown
	if NoteDialError("硅谷自动", "01｜硅谷 HY2", remoteErr) {
		t.Fatal("remote target error must not apply cooldown")
	}
	if InCooldown("硅谷自动", "01｜硅谷 HY2") {
		t.Fatal("remote target error must not cool node down")
	}
	// async Record path: no failure count, no cooldown
	Record(Event{Group: "硅谷自动", Node: "01｜硅谷 HY2", Network: "tcp", FirstByteMs: 5153, Failed: true, Error: remoteErr})
	if InCooldown("硅谷自动", "01｜硅谷 HY2") {
		t.Fatal("recorded remote target error must not cool node down")
	}
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "01｜硅谷 HY2" && (n.Failures != 0 || n.FailureRate != 0) {
			t.Fatalf("remote target error counted as node failure: %+v", n)
		}
	}
	// variants from remote report
	for _, e := range []string{"remote error: connection refused", "remote: host unreachable", "open connection to 1.2.3.4:443: no route to host"} {
		if !IsRemoteTargetError(e) {
			t.Fatalf("should classify as remote target error: %s", e)
		}
	}
	// local entry dial failure still hard-cools immediately
	entryErr := "connect error: dial tcp 104.233.234.71:8443: i/o timeout"
	if IsRemoteTargetError(entryErr) {
		t.Fatal("entry dial timeout must not be remote target error")
	}
	if !NoteDialError("硅谷自动", "04｜硅谷 Reality备", entryErr) {
		t.Fatal("entry dial failure must apply cooldown")
	}
	if !InCooldown("硅谷自动", "04｜硅谷 Reality备") {
		t.Fatal("entry dial failure must be InCooldown immediately")
	}
	Record(Event{Group: "硅谷自动", Node: "dead", Failed: true, Error: entryErr})
	if !InCooldown("硅谷自动", "dead") {
		t.Fatal("recorded entry failure must cool down")
	}
}

func TestRemoteTargetErrorNeutralInCooldown(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// healthy sample then entry failure -> node in cooldown
	Record(Event{Group: "硅谷自动", Node: "02｜硅谷 Reality", Network: "tcp", FirstByteMs: 168, DownloadBytes: 1000})
	Record(Event{Group: "硅谷自动", Node: "02｜硅谷 Reality", Failed: true, Error: "connect error: dial tcp 104.233.234.71:8443: i/o timeout"})
	if !InCooldown("硅谷自动", "02｜硅谷 Reality") {
		t.Fatal("precondition: node must be in cooldown")
	}
	a := nodes[key("硅谷自动", "02｜硅谷 Reality")]
	failBefore, succBefore, connBefore := a.failures, a.successes, a.connections
	medBefore := median(a.firstByte)
	Record(Event{Group: "硅谷自动", Node: "02｜硅谷 Reality", Network: "tcp", Failed: true, FirstByteMs: 5144, Error: "remote error: open connection to 185.45.5.35:443 using outbound/direct[direct]: dial tcp 185.45.5.35:443: i/o timeout"})
	if !InCooldown("硅谷自动", "02｜硅谷 Reality") {
		t.Fatal("remote target error must not clear existing cooldown")
	}
	if a.failures != failBefore || a.successes != succBefore || a.connections != connBefore {
		t.Fatalf("remote target error must be neutral: failures %v->%v successes %d->%d connections %v->%v", failBefore, a.failures, succBefore, a.successes, connBefore, a.connections)
	}
	if median(a.firstByte) != medBefore {
		t.Fatalf("remote target timeout polluted firstByte median: %v -> %v", medBefore, median(a.firstByte))
	}
	found := false
	for _, e := range Events(0) {
		if e.FirstByteMs == 5144 && e.Failed {
			found = true
		}
	}
	if !found {
		t.Fatal("remote target event must remain auditable in Events()")
	}
}

func TestZeroDownloadFirstByteNotSampled(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	Record(Event{Group: "硅谷自动", Node: "02｜硅谷 Reality", Network: "tcp", FirstByteMs: 168, DownloadBytes: 1000})
	a := nodes[key("硅谷自动", "02｜硅谷 Reality")]
	medBefore := median(a.firstByte)
	// VLESS Reality dead-IP: remote sends 0-byte EOF after 5.1s, upstream
	// records the wait as firstByteMs with fail=false and no error.
	Record(Event{Group: "硅谷自动", Node: "02｜硅谷 Reality", Network: "tcp", FirstByteMs: 5165, DownloadBytes: 0, DurationMs: 5165})
	if median(a.firstByte) != medBefore {
		t.Fatalf("0-byte download polluted firstByte median: %v -> %v", medBefore, median(a.firstByte))
	}
	if len(a.firstByte) != 1 {
		t.Fatalf("0-byte download must not add firstByte sample, got %d samples", len(a.firstByte))
	}
}

func TestPersistRoundTripAndExpiry(t *testing.T) {
	Reset()
	resetPersistForTest()
	SetPersistPath(t.TempDir() + "/smartselect_state.json")
	defer SetPersistPath("")
	Configure(true, false, true, 8, 0)
	now := time.Now()
	for i := 0; i < 3; i++ {
		Record(Event{Time: now, Group: "G", Node: "A", Host: "example.com", Network: "tcp",
			FirstByteMs: 120, UploadBytes: 100, DownloadBytes: 10 << 20,
			PeakDownMbps: 200, DurationMs: 2000})
	}
	NoteFailure("G", "B") // unexpired cooldown must survive
	// expired entries written directly must be dropped on load
	Record(Event{Time: now.Add(-25 * time.Hour), Group: "G", Node: "OLD", Host: "old.com",
		FirstByteMs: 50, DownloadBytes: 1 << 20, DurationMs: 1000})
	if err := Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	Reset()
	resetPersistForTest()
	loadState()
	if !HasSuccess("G", "A") {
		t.Fatal("HasSuccess not restored")
	}
	var med float64
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "A" {
			med = n.FirstByteMedMs
		}
		if n.Node == "OLD" {
			t.Fatal("expired node restored")
		}
	}
	if med != 120 {
		t.Fatalf("FirstByteMedMs=%v want 120", med)
	}
	if !InCooldown("G", "B") {
		t.Fatal("unexpired cooldown not restored")
	}
	// site memory bonus restored: A beats identical node without memory
	withMem := AdjustWeight(ScoreInput{Group: "G", Node: "A", Host: "example.com", BaseWeight: 0.8, LatencyMs: 120})
	without := AdjustWeight(ScoreInput{Group: "G", Node: "C", Host: "example.com", BaseWeight: 0.8, LatencyMs: 120})
	if withMem <= without {
		t.Fatalf("site bonus not restored: %.4f <= %.4f", withMem, without)
	}
	// corrupt file must be silently ignored
	SetPersistPath(t.TempDir() + "/bad.json")
	Reset()
	resetPersistForTest()
	loadState() // missing file: no panic
}

func TestFailureDecayAndCaps(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	now := time.Now()
	// 100 connections, 50 failures 12h ago
	a := &nodeAgg{group: "G", node: "HK", connections: 100, failures: 50, lastSeen: now.Add(-12 * time.Hour), lastDecay: now.Add(-12 * time.Hour)}
	nodes[key("G", "HK")] = a
	a.decayLocked(now)
	// failures: 50 * 0.5^2 = 12.5 ; connections: 100 * 0.5^0.5 ~= 70.7
	if a.failures < 12 || a.failures > 13 {
		t.Fatalf("failures decay wrong: %v", a.failures)
	}
	if a.connections < 70 || a.connections > 71.5 {
		t.Fatalf("connections decay wrong: %v", a.connections)
	}
	if a.failures/a.connections >= 0.5 {
		t.Fatal("failure rate must fall for idle node")
	}
	// new failure counts full weight, cooldown semantics intact
	Record(Event{Time: now, Group: "G", Node: "HK", Failed: true, Error: "i/o timeout"})
	if a.failures < 13.4 || a.failures > 13.6 {
		t.Fatalf("new failure must add full 1: %v", a.failures)
	}
	if !InCooldown("G", "HK") {
		t.Fatal("hard cooldown must remain")
	}
	// sites cap: 600 entries -> prune to 500 oldest evicted
	Reset()
	for i := 0; i < 600; i++ {
		sites[siteMapKey("G", "host:h"+itoa(i)+".com")] = siteMem{node: "N", score: 1, at: now.Add(time.Duration(i) * time.Second)}
	}
	pruneSitesLocked(now.Add(600 * time.Second))
	if len(sites) != 500 {
		t.Fatalf("sites=%d want 500", len(sites))
	}
	if _, ok := sites[siteMapKey("G", "host:h0.com")]; ok {
		t.Fatal("oldest site must be evicted")
	}
	if _, ok := sites[siteMapKey("G", "host:h599.com")]; !ok {
		t.Fatal("newest site must be kept")
	}
	// nodes sample cap on prune
	b := &nodeAgg{group: "G", node: "S", lastSeen: now}
	for i := 0; i < 200; i++ {
		b.firstByte = append(b.firstByte, float64(i))
	}
	nodes[key("G", "S")] = b
	pruneNodesLocked(now)
	if len(b.firstByte) != sampleCap {
		t.Fatalf("samples=%d want %d", len(b.firstByte), sampleCap)
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	s := ""
	for i > 0 {
		s = string(rune('0'+i%10)) + s
		i /= 10
	}
	return s
}

func TestKVersionFixes(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	now := time.Now()
	// 1: decayed failure rate enters AdjustWeight (connections>=3), max not sum
	a := &nodeAgg{group: "G", node: "flaky", connections: 10, failures: 5, lastSeen: now, lastDecay: now}
	nodes[key("G", "flaky")] = a
	flaky := AdjustWeight(ScoreInput{Group: "G", Node: "flaky", BaseWeight: 0.8, LatencyMs: 150})
	clean := AdjustWeight(ScoreInput{Group: "G", Node: "clean", BaseWeight: 0.8, LatencyMs: 150})
	if flaky >= clean-0.05 {
		t.Fatalf("50%% decayed failure rate must hurt weight: flaky %.4f clean %.4f", flaky, clean)
	}
	// <3 connections: no failure-rate penalty yet
	b := &nodeAgg{group: "G", node: "node-c", connections: 2, failures: 2, lastSeen: now, lastDecay: now}
	nodes[key("G", "node-c")] = b
	if got := AdjustWeight(ScoreInput{Group: "G", Node: "node-c", BaseWeight: 0.8, LatencyMs: 150}); got != clean {
		t.Fatalf("connections<3 must not penalize: %.4f vs %.4f", got, clean)
	}
	// 2a: 0-byte download must not write site memory
	Reset()
	Record(Event{Time: now, Group: "G", Node: "zero", Host: "a.example.com", FirstByteMs: 10, DownloadBytes: 0})
	if len(sites) != 0 {
		t.Fatalf("0-byte download wrote site memory: %v", sites)
	}
	// 2b: same-node EMA, freak sample decays instead of locking
	Record(Event{Time: now, Group: "G", Node: "A", Host: "a.example.com", FirstByteMs: 10, DownloadBytes: 1000})
	mk := siteMapKey("G", "host:a.example.com")
	s0 := sites[mk].score
	for i := 1; i <= 5; i++ {
		Record(Event{Time: now.Add(time.Duration(i) * time.Minute), Group: "G", Node: "A", Host: "a.example.com", FirstByteMs: 900, DownloadBytes: 1000})
	}
	if sites[mk].score >= s0-0.2 {
		t.Fatalf("EMA must decay freak score: %.3f -> %.3f", s0, sites[mk].score)
	}
	// faster other node can now take over within the hour
	Record(Event{Time: now.Add(6 * time.Minute), Group: "G", Node: "B", Host: "a.example.com", FirstByteMs: 100, DownloadBytes: 1000})
	if sites[mk].node != "B" {
		t.Fatalf("faster node must take pin, got %s", sites[mk].node)
	}
	// 3: scale by prefix (2-label host: asn at index1 still 0.5)
	if siteScaleFor("host:google.com") != 1 || siteScaleFor("suffix:google.com") != 0.7 || siteScaleFor("asn:15169") != 0.5 {
		t.Fatal("site scale prefix mapping wrong")
	}
	keys := SiteKeys("example.com", "15169")
	if len(keys) != 2 || keys[1] != "asn:15169" || siteScaleFor(keys[1]) != 0.5 {
		t.Fatalf("2-label keys/scale wrong: %v", keys)
	}
	// 4: latency discrimination 168 vs 425 gap at least ~0.08
	Reset()
	fast := AdjustWeight(ScoreInput{Group: "G", Node: "f", BaseWeight: 0.8, LatencyMs: 168})
	slow := AdjustWeight(ScoreInput{Group: "G", Node: "s", BaseWeight: 0.8, LatencyMs: 425})
	if fast-slow < 0.08 {
		t.Fatalf("168 vs 425 gap too small: %.4f", fast-slow)
	}
	f80 := AdjustWeight(ScoreInput{Group: "G", Node: "f2", BaseWeight: 0.8, LatencyMs: 80})
	s232 := AdjustWeight(ScoreInput{Group: "G", Node: "s2", BaseWeight: 0.8, LatencyMs: 232})
	if f80-s232 < 0.055 {
		t.Fatalf("80 vs 232 gap too small: %.4f", f80-s232)
	}
	// 5: Record new nodes prunes beyond nodeCap
	Reset()
	for i := 0; i < nodeCap+20; i++ {
		Record(Event{Time: now.Add(time.Duration(i) * time.Second), Group: "G", Node: "n" + itoa(i),
			Host: "h.com", FirstByteMs: 100, DownloadBytes: 1000})
	}
	if len(nodes) > nodeCap {
		t.Fatalf("nodes=%d exceeds cap %d", len(nodes), nodeCap)
	}
}

func TestLVersionFixes(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// healthy node with history
	for i := 0; i < 4; i++ {
		if Record(Event{Group: "G", Node: "A", Host: "v.com", FirstByteMs: 120,
			UploadBytes: 1000, DownloadBytes: 5 << 20, PeakDownMbps: 80, DurationMs: 2000}) {
			t.Fatal("success must not be real failure")
		}
	}
	base := AdjustWeight(ScoreInput{Group: "G", Node: "A", Host: "v.com", BaseWeight: 0.8, LatencyMs: 120})
	// normal close: verdict false, weight not cut to 0.05 floor
	if Record(Event{Group: "G", Node: "A", Host: "v.com", Failed: true,
		DownloadBytes: 4986, FirstByteMs: 130, Error: "ws closed: 1000"}) {
		t.Fatal("ws closed 1000 with download must not be real failure")
	}
	if w := AdjustWeight(ScoreInput{Group: "G", Node: "A", Host: "v.com", BaseWeight: 0.8, LatencyMs: 120, Failed: false}); w <= 0.05 || w < base*0.8 {
		t.Fatalf("normal close weight cut: base=%.4f w=%.4f", base, w)
	}
	// remote target error: verdict false, no cooldown
	if Record(Event{Group: "G", Node: "A", Host: "dead.com", Failed: true,
		Error: "remote error: open connection to 1.2.3.4:443: i/o timeout"}) {
		t.Fatal("remote error must not be real failure")
	}
	if InCooldown("G", "A") {
		t.Fatal("remote error must not cool down")
	}
	// real failure: verdict true, weight cut, cooldown
	if !Record(Event{Group: "G", Node: "A", Host: "v.com", Failed: true,
		Error: "connect error: dial tcp 1.2.3.4:443: i/o timeout"}) {
		t.Fatal("dial failure must be real failure")
	}
	if w := AdjustWeight(ScoreInput{Group: "G", Node: "A", Host: "v.com", BaseWeight: 0.8, LatencyMs: 120, Failed: true}); w > 0.05 {
		t.Fatalf("real failure weight must be cut to <=0.05, got %.4f", w)
	}
	// disabled: verdict passes through (stock behaviour)
	Configure(false, false, true, 8, 0)
	if !Record(Event{Group: "G", Node: "A", Failed: true, DownloadBytes: 100, Error: "ws closed: 1000"}) {
		t.Fatal("disabled must return raw Failed")
	}
	Configure(true, false, true, 8, 0)
	// watchStall guard: only zero-download stalls may kick
	if !StallKick(5000, 0) {
		t.Fatal("up>0 down==0 must be kickable")
	}
	if StallKick(5000, 1024) || StallKick(0, 0) {
		t.Fatal("downloaded or idle long connection must not be kicked")
	}
}

func TestMVersionSlowPinAndExplore(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	rec := func(node string, fb int64) {
		Record(Event{Group: "G", Node: node, Host: "a.com", Network: "tcp",
			FirstByteMs: fb, UploadBytes: 1, DownloadBytes: 1 << 20, DurationMs: 1000})
	}
	// slow winner median 436 x10, fast peer median 167 x5
	for i := 0; i < 10; i++ {
		rec("node-a", 436)
	}
	for i := 0; i < 5; i++ {
		rec("node-b", 167)
	}
	if got := FasterPeer("G", "node-a", 100, []string{"node-a", "node-b"}); got != "node-b" {
		t.Fatalf("FasterPeer=%q want fast", got)
	}
	if got := FasterPeer("G", "node-b", 100, []string{"node-b", "node-a"}); got != "" {
		t.Fatalf("FasterPeer for fast incumbent=%q want empty", got)
	}
	// slow pin releases only after 5 consecutive slow records, then cooldown
	for i := 0; i < 4; i++ {
		if NoteSlowPin("G", "node-a", 100) {
			t.Fatalf("released early at streak %d", i+1)
		}
	}
	if !NoteSlowPin("G", "node-a", 100) {
		t.Fatal("5th slow record must release pin")
	}
	for i := 0; i < 5; i++ {
		if NoteSlowPin("G", "node-a", 100) {
			t.Fatal("release cooldown must block re-release within 10m")
		}
	}
	// exploration: unexplored low-delay candidate vs slow incumbent
	cands := []Candidate{{Name: "node-a", Delay: 180}, {Name: "node-c", Delay: 157}, {Name: "node-d", Delay: 400}}
	if got := ExplorePick("G", "node-a", 180, 100, cands); got != "node-c" {
		t.Fatalf("ExplorePick=%q want new", got)
	}
	if got := ExplorePick("G", "node-a", 180, 100, cands); got != "" {
		t.Fatalf("ExplorePick rate limit broken, got %q", got)
	}
	// fast incumbent: no exploration (fresh group state via Reset)
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 6; i++ {
		rec("node-b", 167)
	}
	if got := ExplorePick("G", "node-b", 170, 100, []Candidate{{Name: "node-c", Delay: 157}}); got != "" {
		t.Fatalf("explore against fast incumbent=%q want empty", got)
	}
	// relative yardstick: 140 vs 80 (ratio 1.75 but diff 60 <= tolerance
	// 100) must not release/promote; generic across latency scales
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 6; i++ {
		rec("node-a", 140)
	}
	for i := 0; i < 5; i++ {
		rec("node-b", 80)
	}
	if got := FasterPeer("G", "node-a", 100, []string{"node-a", "node-b"}); got != "" {
		t.Fatalf("within-tolerance gap promoted: %q", got)
	}
	// sampled-slow low-sample node stops being explored
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 10; i++ {
		rec("node-a", 436)
	}
	rec("node-c", 500)
	if got := ExplorePick("G", "node-a", 180, 100, []Candidate{{Name: "node-c", Delay: 157}}); got != "" {
		t.Fatalf("sampled-slow node explored again: %q", got)
	}
}

// n: burst scoring, pre-connection guard, ecosystem site merge, align.
func TestNVersionSurgeAlign(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// burst: same first byte, node-a delivers 512KB in 300ms, node-b 2s.
	// Incremental penalty b = min(2000-100,1200)*0.25=300ms effective.
	for i := 0; i < 5; i++ {
		Record(Event{Group: "G", Node: "node-a", Host: "a.example", FirstByteMs: 100, BurstMs: 300, UploadBytes: 100, DownloadBytes: BurstBytes})
		Record(Event{Group: "G", Node: "node-b", Host: "a.example", FirstByteMs: 100, BurstMs: 2000, UploadBytes: 100, DownloadBytes: BurstBytes})
	}
	wa := AdjustWeight(ScoreInput{Group: "G", Node: "node-a", Host: "a.example", BaseWeight: 0.8, LatencyMs: 100})
	wb := AdjustWeight(ScoreInput{Group: "G", Node: "node-b", Host: "a.example", BaseWeight: 0.8, LatencyMs: 100})
	if wa-wb < 0.05 {
		t.Fatalf("burst gap too small: a=%f b=%f", wa, wb)
	}
	// under-threshold / failed connections contribute no burst sample
	Record(Event{Group: "G", Node: "node-c", Host: "a.example", FirstByteMs: 100, BurstMs: 5000, UploadBytes: 100, DownloadBytes: 1000})
	Record(Event{Group: "G", Node: "node-c", Host: "a.example", FirstByteMs: 100, BurstMs: 5000, UploadBytes: 100, DownloadBytes: BurstBytes, Failed: true, Error: "dial timeout"})
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "node-a" && (n.BurstMedMs != 300 || n.BurstSamples != 5) {
			t.Fatalf("node-a burst metrics=%+v", n)
		}
		if n.Node == "node-c" && n.BurstSamples != 0 {
			t.Fatalf("node-c burst samples=%d want 0", n.BurstSamples)
		}
	}
	// pre-connection: neutral, no connection/success/failure, no weight cut
	before := Metrics()["totalEvents"].(int64)
	if Record(Event{Group: "G", Node: "node-a", Host: "a.example", Preconnect: true, Failed: true, Error: "eof"}) {
		t.Fatal("preconnect counted as real failure")
	}
	if Record(Event{Group: "G", Node: "node-a", Host: "a.example"}) {
		t.Fatal("0/0 non-failed counted as failure")
	}
	if got := Metrics()["totalEvents"].(int64); got != before {
		t.Fatalf("preconnect polluted events %d->%d", before, got)
	}
	if w := AdjustWeight(ScoreInput{Group: "G", Node: "node-a", BaseWeight: 0.8, Neutral: true, Failed: true}); w != 0.8 {
		t.Fatalf("neutral weight=%f want 0.8", w)
	}
	// dial failure 0/0 without Preconnect flag is still a real failure
	if !Record(Event{Group: "G", Node: "node-d", Host: "a.example", Failed: true, Error: "dial tcp: i/o timeout"}) {
		t.Fatal("dial failure neutralized")
	}
	if !InCooldown("G", "node-d") {
		t.Fatal("dial failure not cooled")
	}
	// ecosystem merge: youtube + googlevideo + googleapis share eco pin
	Reset()
	Configure(true, false, true, 8, 0)
	for _, h := range []string{"www.youtube.com", "rr1.googlevideo.com", "www.googleapis.com", "mail.google.co.uk", "fonts.gstatic.com"} {
		if EcosystemOf(h) != "google" {
			t.Fatalf("EcosystemOf(%s)=%q", h, EcosystemOf(h))
		}
	}
	for h, want := range map[string]string{
		"outlook.office.com": "microsoft", "login.microsoftonline.com": "microsoft",
		"chatgpt.com": "openai", "files.oaiusercontent.com": "openai",
		"google.evil.example": "", "evilgoogle.example": "", "example.com": "",
	} {
		if got := EcosystemOf(h); got != want {
			t.Fatalf("EcosystemOf(%s)=%q want %q", h, got, want)
		}
	}
	Record(Event{Group: "G", Node: "node-a", Host: "www.youtube.com", FirstByteMs: 80, UploadBytes: 100, DownloadBytes: 5000})
	// googlevideo host gets site bonus for node-a via eco key (scale 0.85)
	wEco := AdjustWeight(ScoreInput{Group: "G", Node: "node-a", Host: "rr1.googlevideo.com", BaseWeight: 0.8, LatencyMs: 80})
	wNone := AdjustWeight(ScoreInput{Group: "G", Node: "node-b", Host: "rr1.googlevideo.com", BaseWeight: 0.8, LatencyMs: 80})
	if wEco <= wNone {
		t.Fatalf("eco site bonus missing: a=%f b=%f", wEco, wNone)
	}
	if ks := SiteKeys("www.youtube.com", ""); len(ks) == 0 || ks[0] != "eco:google" {
		t.Fatalf("SiteKeys eco first: %v", ks)
	}
	// concurrent alignment: first pick remembered 500ms, second aligned
	if got := AlignPick("G", "www.youtube.com", "node-a", []string{"node-a", "node-b"}); got != "" {
		t.Fatalf("first pick aligned to %q", got)
	}
	if got := AlignPick("G", "rr1.googlevideo.com", "node-b", []string{"node-b", "node-a"}); got != "node-a" {
		t.Fatalf("concurrent eco pick=%q want node-a", got)
	}
	if got := AlignPick("G", "rr1.googlevideo.com", "node-b", []string{"node-b"}); got != "" {
		t.Fatalf("align to absent node %q", got)
	}
}

// o: burst window cap - idle long connections trickling to 512KB must
// not be sampled as slow delivery; dirty persisted samples filtered.
func TestOVersionBurstWindow(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	// normal burst sampled
	Record(Event{Group: "G", Node: "node-a", Host: "a.example", FirstByteMs: 100, BurstMs: 300, UploadBytes: 100, DownloadBytes: BurstBytes})
	// trickle bursts beyond window / sentinel: not sampled
	for _, ms := range []int64{24838, 39003, 1245381, -1, BurstWindowMs + 1} {
		Record(Event{Group: "G", Node: "node-a", Host: "a.example", FirstByteMs: 100, BurstMs: ms, UploadBytes: 100, DownloadBytes: BurstBytes})
	}
	// exactly at window edge sampled
	Record(Event{Group: "G", Node: "node-a", Host: "a.example", FirstByteMs: 100, BurstMs: BurstWindowMs, UploadBytes: 100, DownloadBytes: BurstBytes})
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "node-a" && n.BurstSamples != 2 {
			t.Fatalf("burst samples=%d want 2 (300 + window edge)", n.BurstSamples)
		}
	}
	// dirty persisted burst samples filtered on load
	Reset()
	resetPersistForTest()
	path := t.TempDir() + "/smartselect_state.json"
	SetPersistPath(path)
	defer SetPersistPath("")
	now := time.Now()
	st := persistedState{Nodes: []persistedNode{{
		Group: "G", Node: "node-b", FirstByte: []float64{100},
		Burst:     []float64{300, 39003, 1245381, -1, 0, 500},
		Successes: 3, LastSeen: now,
	}}}
	data, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	loadState()
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "node-b" && (n.BurstSamples != 2 || n.BurstMedMs != 400) {
			t.Fatalf("loaded burst samples=%d med=%v want 2/400", n.BurstSamples, n.BurstMedMs)
		}
	}
}

func TestPVersionDecisionsGateAvoid(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)

	// --- network gate: 2 distinct failures cool normally, 3rd trips ---
	NoteFailure("G1", "node-a")
	NoteFailure("G2", "node-b")
	if NetworkUnstable() {
		t.Fatal("unstable after only 2 distinct failures")
	}
	if !InCooldown("G1", "node-a") {
		t.Fatal("first failure should cool")
	}
	NoteFailure("G1", "node-c") // 3rd distinct within 10s, cross-group
	if !NetworkUnstable() {
		t.Fatal("gate did not trip on 3 distinct nodes")
	}
	if InCooldown("G1", "node-c") {
		t.Fatal("tripping failure must be frozen, not cooled")
	}
	// during freeze: no new cooldown, no failure accumulation, verdict false
	NoteFailure("G1", "node-d")
	if InCooldown("G1", "node-d") {
		t.Fatal("frozen failure cooled node-d")
	}
	if Record(Event{Group: "G1", Node: "node-d", Host: "example.org", Failed: true, Error: "timeout"}) {
		t.Fatal("frozen Record verdict must be false (no weight cut / pin drop)")
	}
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "node-d" && n.Failures != 0 {
			t.Fatalf("frozen failures accumulated: %+v", n)
		}
	}
	if Metrics()["networkUnstable"] != true {
		t.Fatal("metrics networkUnstable missing")
	}
	// slow-pin release frozen too
	if NoteSlowPin("G1", "node-a", 100) {
		t.Fatal("slow pin release during unstable")
	}
	// success recovers
	NoteDialSuccess()
	if NetworkUnstable() {
		t.Fatal("success did not clear unstable")
	}
	NoteFailure("G1", "node-d")
	if !InCooldown("G1", "node-d") {
		t.Fatal("post-recovery failure should cool")
	}
	// expiry recovers
	mu.Lock()
	unstableUntil = time.Now().Add(-time.Second)
	mu.Unlock()
	if NetworkUnstable() {
		t.Fatal("expired unstable still active")
	}
	// same node repeated does not trip (distinct only)
	Reset()
	NoteFailure("G", "node-a")
	NoteFailure("G", "node-a")
	NoteFailure("G", "node-a")
	if NetworkUnstable() {
		t.Fatal("same-node repeats tripped gate")
	}
	// remote-target errors never feed the gate
	Reset()
	for _, n := range []string{"node-a", "node-b", "node-c"} {
		NoteDialError("G", n, "remote error: open connection to 1.2.3.4:443: i/o timeout")
	}
	if NetworkUnstable() {
		t.Fatal("remote errors tripped gate")
	}

	// --- decisions log: reasons, order, cap ---
	Reset()
	NoteFailure("G", "node-a") // fail_cooldown
	NoteRetrySwitch("G", "example.org", "node-a", "node-b", true)
	AddAvoid("G", "node-b")
	ds := Decisions(100)
	if len(ds) != 3 || ds[0].Reason != ReasonAvoid || ds[1].Reason != ReasonRetrySwitch || ds[2].Reason != ReasonFailCooldown {
		t.Fatalf("decisions order/reasons wrong: %+v", ds)
	}
	if ds[1].From != "node-a" || ds[1].To != "node-b" || ds[1].Site != "example.org" {
		t.Fatalf("retry decision fields wrong: %+v", ds[1])
	}
	for i := 0; i < 300; i++ {
		AddAvoid("G", "node-"+string(rune('a'+i%26))+string(rune('0'+i/26)))
	}
	if got := len(Decisions(0)); got != decisionCap {
		t.Fatalf("decision ring cap=%d want %d", got, decisionCap)
	}

	// --- avoidance: group/global, selection skip, fallback ranking ---
	Reset()
	AddAvoid("G", "node-a")
	if !IsAvoided("G", "node-a") || IsAvoided("H", "node-a") {
		t.Fatal("group avoid scope wrong")
	}
	AddAvoid("", "node-b")
	if !IsAvoided("H", "node-b") {
		t.Fatal("global avoid wrong")
	}
	// LessCandidate: avoided loses to non-avoided even if faster/proven
	fastAvoided := Candidate{Name: "node-a", Delay: 50, Avoided: true, Proven: true}
	slowOK := Candidate{Name: "node-c", Delay: 500, Proven: true}
	if LessCandidate(fastAvoided, slowOK, 100, false) || !LessCandidate(slowOK, fastAvoided, 100, false) {
		t.Fatal("avoided candidate must rank behind non-avoided")
	}
	// all avoided: ranking still orders among themselves (fallback usable)
	otherAvoided := Candidate{Name: "node-b", Delay: 300, Avoided: true, Proven: true}
	if !LessCandidate(fastAvoided, otherAvoided, 100, false) {
		t.Fatal("all-avoided fallback ordering broken")
	}
	// ExplorePick skips avoided
	for i := 0; i < 5; i++ {
		Record(Event{Group: "G", Node: "node-slow", Host: "example.org", FirstByteMs: 600, UploadBytes: 1, DownloadBytes: 1000, DurationMs: 1000})
	}
	cands := []Candidate{{Name: "node-a", Delay: 50}, {Name: "node-new", Delay: 80}}
	if got := ExplorePick("G", "node-slow", 600, 100, cands); got != "node-new" {
		t.Fatalf("ExplorePick=%q want node-new (node-a avoided)", got)
	}
	// metrics avoided flag
	found := false
	for _, n := range Metrics()["nodes"].([]NodeMetrics) {
		if n.Node == "node-slow" {
			found = true
			if n.Avoided {
				t.Fatal("node-slow wrongly avoided")
			}
		}
	}
	if !found {
		t.Fatal("node-slow missing from metrics")
	}
	// remove / clear all
	RemoveAvoid("G", "node-a")
	if IsAvoided("G", "node-a") {
		t.Fatal("remove avoid failed")
	}
	RemoveAvoid("", "")
	if len(AvoidList()) != 0 || IsAvoided("H", "node-b") {
		t.Fatal("clear-all avoid failed")
	}
}

// q: alive-only peer targets, dial-timeout booking, decision dedup map.
func TestQVersionFixes(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	rec := func(node string, fb int64) {
		Record(Event{Group: "G", Node: node, Host: "a.com", Network: "tcp",
			FirstByteMs: fb, UploadBytes: 1, DownloadBytes: 1 << 20, DurationMs: 1000})
	}
	for i := 0; i < 10; i++ {
		rec("node-slow", 600)
	}
	for i := 0; i < 5; i++ {
		rec("node-dead", 90) // fastest median but not in alive set
		rec("node-alive", 200)
	}
	alive := []Candidate{{Name: "node-slow", Delay: 300}, {Name: "node-alive", Delay: 226}}
	// dead node (absent from alive set) never chosen; alive peer promoted
	// even though it is outside any filtered top-3 (caller prepends it)
	if got := FasterPeerSiteCands("G", "node-slow", "a.com", 100, alive); got != "node-alive" {
		t.Fatalf("FasterPeer alive-only=%q want node-alive", got)
	}
	// stale zombie: alive-listed but no fresh sample and no probe delay
	mu.Lock()
	nodes[key("G", "node-alive")].lastSeen = time.Now().Add(-8 * time.Hour)
	mu.Unlock()
	stale := []Candidate{{Name: "node-slow", Delay: 300}, {Name: "node-alive", Delay: 0}}
	if got := FasterPeerSiteCands("G", "node-slow", "a.com", 100, stale); got != "" {
		t.Fatalf("stale zombie promoted: %q", got)
	}
	// probe-reachable (known delay) stale sample still qualifies
	if got := FasterPeerSiteCands("G", "node-slow", "a.com", 100, alive); got != "node-alive" {
		t.Fatalf("probe-reachable peer=%q want node-alive", got)
	}
	// NoteSlowPin with only dead peer in group history: no release
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 10; i++ {
		rec("node-slow", 600)
	}
	for i := 0; i < 5; i++ {
		rec("node-dead", 90)
	}
	for i := 0; i < 6; i++ {
		if NoteSlowPinSiteCands("G", "node-slow", "a.com", 100, []Candidate{{Name: "node-slow", Delay: 300}}) {
			t.Fatal("slow pin released toward dead peer")
		}
	}
	// dial timeout booking: per-dial DeadlineExceeded records + cools;
	// parent Canceled does not
	if !ShouldRecordDialError(context.DeadlineExceeded, context.DeadlineExceeded) {
		t.Fatal("dial timeout must be recorded")
	}
	if ShouldRecordDialError(context.Canceled, context.Canceled) ||
		ShouldRecordDialError(context.DeadlineExceeded, context.Canceled) {
		t.Fatal("parent cancel must not be recorded")
	}
	if ShouldRecordDialError(nil, nil) {
		t.Fatal("nil error must not be recorded")
	}
	NoteDialError("G", "node-timeout", context.DeadlineExceeded.Error())
	if !InCooldown("G", "node-timeout") {
		t.Fatal("dial timeout must trigger cooldown")
	}
	// decisions dedup: interleaved sites, same (reason,group,from,to)
	Reset()
	Configure(true, false, true, 8, 0)
	now := time.Now()
	mu.Lock()
	for i, site := range []string{"a.com", "b.com", "a.com", "c.com", "b.com"} {
		logDecisionLocked(Decision{Time: now.Add(time.Duration(i) * time.Second),
			Group: "G", Site: site, From: "node-slow", To: "node-alive", Reason: ReasonFasterPeer})
	}
	// different target is a different decision
	logDecisionLocked(Decision{Time: now.Add(6 * time.Second), Group: "G", Site: "a.com",
		From: "node-slow", To: "node-other", Reason: ReasonFasterPeer})
	// after the 60s faster_peer window (r) it logs again
	logDecisionLocked(Decision{Time: now.Add(70 * time.Second), Group: "G", Site: "a.com",
		From: "node-slow", To: "node-alive", Reason: ReasonFasterPeer})
	mu.Unlock()
	if got := len(Decisions(0)); got != 3 {
		t.Fatalf("dedup decisions=%d want 3", got)
	}
}

// r: pre-existing connection closing must not lift a fresh hard cooldown;
// only a connection dialed after the cooldown was imposed may. Plus
// faster_peer decision dedup window widened to 60s.
func TestRVersionCooldownAndDedup(t *testing.T) {
	Reset()
	Configure(true, false, true, 8, 0)
	NoteFailure("G", "node-a")
	if !InCooldown("G", "node-a") {
		t.Fatal("dial failure must cool node-a")
	}
	// old long connection (started 60s before cooldown) closes normally
	Record(Event{Group: "G", Node: "node-a", Host: "a.com", Network: "tcp",
		Time: time.Now(), FirstByteMs: 200, UploadBytes: 1,
		DownloadBytes: 1 << 20, DurationMs: 60000})
	if !InCooldown("G", "node-a") {
		t.Fatal("pre-existing connection close must not lift cooldown")
	}
	mu.Lock()
	cf := nodes[key("G", "node-a")].consecFails
	mu.Unlock()
	if cf != 1 {
		t.Fatalf("consecFails=%d want 1 after old conn close", cf)
	}
	// new connection dialed after cooldown (fallback) succeeds: lifts it
	Record(Event{Group: "G", Node: "node-a", Host: "a.com", Network: "tcp",
		Time: time.Now().Add(2 * time.Second), FirstByteMs: 200, UploadBytes: 1,
		DownloadBytes: 1 << 20, DurationMs: 1000})
	if InCooldown("G", "node-a") {
		t.Fatal("post-cooldown dial success must lift cooldown")
	}
	mu.Lock()
	cf = nodes[key("G", "node-a")].consecFails
	mu.Unlock()
	if cf != 0 {
		t.Fatalf("consecFails=%d want 0 after new conn success", cf)
	}
	// dedup windows: faster_peer 60s, other reasons 15s
	Reset()
	Configure(true, false, true, 8, 0)
	now := time.Now()
	mu.Lock()
	logDecisionLocked(Decision{Time: now, Group: "G", From: "a", To: "b", Reason: ReasonFasterPeer})
	logDecisionLocked(Decision{Time: now.Add(30 * time.Second), Group: "G", From: "a", To: "b", Reason: ReasonFasterPeer})
	logDecisionLocked(Decision{Time: now, Group: "G", From: "a", To: "b", Reason: ReasonExplore})
	logDecisionLocked(Decision{Time: now.Add(16 * time.Second), Group: "G", From: "a", To: "b", Reason: ReasonExplore})
	logDecisionLocked(Decision{Time: now.Add(61 * time.Second), Group: "G", From: "a", To: "b", Reason: ReasonFasterPeer})
	mu.Unlock()
	if got := len(Decisions(0)); got != 4 {
		t.Fatalf("dedup decisions=%d want 4 (fp@0, explore@0, explore@16, fp@61)", got)
	}
}

// s: eight fixes from the f0b4da0 review.
func TestSVersionFixes(t *testing.T) {
	// 1: concurrent failures must not escalate cooldown to 30m
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 5; i++ {
		NoteFailure("G", "node-a")
	}
	mu.Lock()
	a := nodes[key("G", "node-a")]
	cf, cd := a.consecFails, time.Until(a.cooldownUntil)
	mu.Unlock()
	if cf != 1 || cd > 6*time.Minute {
		t.Fatalf("concurrent failures escalated: consec=%d cooldown=%v want 1/~5m", cf, cd)
	}
	// failure after cooldown expiry escalates normally
	mu.Lock()
	a.cooldownUntil = time.Now().Add(-time.Second)
	mu.Unlock()
	NoteFailure("G", "node-a")
	mu.Lock()
	cf, cd = a.consecFails, time.Until(a.cooldownUntil)
	mu.Unlock()
	if cf != 2 || cd < 9*time.Minute || cd > 11*time.Minute {
		t.Fatalf("post-expiry failure: consec=%d cooldown=%v want 2/~10m", cf, cd)
	}

	// 2: same dead node in 3 groups is not a local-link flap
	Reset()
	Configure(true, false, true, 8, 0)
	NoteFailure("G1", "node-dead")
	NoteFailure("G2", "node-dead")
	NoteFailure("G3", "node-dead")
	if NetworkUnstable() {
		t.Fatal("same node failing in 3 groups tripped the network gate")
	}
	for _, g := range []string{"G1", "G2", "G3"} {
		if !InCooldown(g, "node-dead") {
			t.Fatalf("%s node-dead must cool normally", g)
		}
	}
	// two more distinct nodes do trip it
	NoteFailure("G1", "node-b")
	NoteFailure("G1", "node-c")
	if !NetworkUnstable() {
		t.Fatal("3 distinct failing nodes must trip the network gate")
	}

	// 3: fast but >20% failure-rate peer is never promoted
	Reset()
	Configure(true, false, true, 8, 0)
	rec := func(group, node, host string, fb int64) {
		Record(Event{Group: group, Node: node, Host: host, Network: "tcp",
			FirstByteMs: fb, UploadBytes: 1, DownloadBytes: 1 << 20, DurationMs: 1000})
	}
	for i := 0; i < 6; i++ {
		rec("G", "node-slow", "a.com", 500)
	}
	for i := 0; i < 5; i++ {
		rec("G", "node-flaky", "a.com", 50)
	}
	mu.Lock()
	flaky := nodes[key("G", "node-flaky")]
	flaky.connections, flaky.failures, flaky.lastDecay = 100, 87, time.Now()
	mu.Unlock()
	if got := FasterPeer("G", "node-slow", 100, []string{"node-slow", "node-flaky"}); got != "" {
		t.Fatalf("87%%-failure peer promoted: %q", got)
	}
	for i := 0; i < 5; i++ {
		rec("G", "node-healthy", "a.com", 120)
	}
	if got := FasterPeer("G", "node-slow", 100, []string{"node-slow", "node-flaky", "node-healthy"}); got != "node-healthy" {
		t.Fatalf("healthy peer must win over flaky: %q", got)
	}

	// 4: policy-priority factor outranks probe delay (health guards first)
	hi := Candidate{Name: "hi", Delay: 400, Factor: 2}
	lo := Candidate{Name: "lo", Delay: 50, Factor: 1}
	if !LessCandidate(hi, lo, 100, true) || LessCandidate(lo, hi, 100, true) {
		t.Fatal("policy-priority must outrank delay ordering")
	}
	if !LessCandidate(lo, hi, 100, false) {
		t.Fatal("without priority, faster delay must win")
	}
	hiSus := hi
	hiSus.Suspected = true
	if LessCandidate(hiSus, lo, 100, true) {
		t.Fatal("suspected node must lose despite priority")
	}

	// 5: stale proven node is re-explorable, fresh proven is not
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 6; i++ {
		rec("G", "node-slow", "a.com", 500)
		rec("G", "node-old", "a.com", 480)
	}
	cands := []Candidate{{Name: "node-old", Delay: 60}}
	if got := ExplorePick("G", "node-slow", 500, 100, cands); got != "" {
		t.Fatalf("fresh proven node explored: %q", got)
	}
	mu.Lock()
	nodes[key("G", "node-old")].lastSeen = time.Now().Add(-peerFreshWindow - time.Minute)
	delete(exploreAt, "G")
	mu.Unlock()
	if got := ExplorePick("G", "node-slow", 500, 100, cands); got != "node-old" {
		t.Fatalf("stale proven node must be re-explorable: %q", got)
	}

	// 6: unexpected EOF is not a normal close
	if isNormalClose("unexpected EOF") || isNormalClose("read: unexpected eof") {
		t.Fatal("unexpected EOF classified as normal close")
	}
	if !isNormalClose("EOF") || !isNormalClose("ws closed: 1000") {
		t.Fatal("clean closes must stay normal")
	}
	Reset()
	Configure(true, false, true, 8, 0)
	if !Record(Event{Group: "G", Node: "node-a", Host: "a.com", Failed: true,
		DownloadBytes: 4096, FirstByteMs: 100, Error: "unexpected EOF"}) {
		t.Fatal("unexpected EOF after download must count as real failure")
	}

	// 7: unwrap pin drops only on the node's own fault
	remote := errors.New("remote error: open connection to 1.2.3.4:443: i/o timeout")
	dial := errors.New("connect error: dial tcp 1.2.3.4:443: i/o timeout")
	if ShouldDropUnwrapPin(remote, nil) {
		t.Fatal("remote-target error must keep pin")
	}
	if ShouldDropUnwrapPin(context.Canceled, nil) || ShouldDropUnwrapPin(dial, context.Canceled) {
		t.Fatal("cancellation must keep pin")
	}
	if !ShouldDropUnwrapPin(dial, nil) || !ShouldDropUnwrapPin(context.DeadlineExceeded, nil) {
		t.Fatal("node's own dial failure/timeout must drop pin")
	}
	if ShouldDropUnwrapPin(nil, nil) {
		t.Fatal("no error must keep pin")
	}

	// 8: same-site comparison only; under-sampled peer never promoted
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 5; i++ {
		rec("G", "node-slow", "x.com", 500) // slow on x.com
		rec("G", "node-fast", "y.com", 50)  // fast only on y.com
	}
	for i := 0; i < 2; i++ {
		rec("G", "node-fast", "x.com", 50) // only 2 same-site samples
	}
	cands = []Candidate{{Name: "node-slow", Delay: 500}, {Name: "node-fast", Delay: 50}}
	if got := FasterPeerSiteCands("G", "node-slow", "www.x.com", 100, cands); got != "" {
		t.Fatalf("cross-site/under-sampled peer promoted: %q", got)
	}
	for i := 0; i < 5; i++ {
		if NoteSlowPinSiteCands("G", "node-slow", "www.x.com", 100, cands) {
			t.Fatal("slow pin released toward under-sampled same-site peer")
		}
	}
	rec("G", "node-fast", "x.com", 50) // 3rd same-site sample
	if got := FasterPeerSiteCands("G", "node-slow", "www.x.com", 100, cands); got != "node-fast" {
		t.Fatalf("same-site sampled peer must promote: %q", got)
	}
	// incumbent under-sampled on the site: no proactive switch either
	Reset()
	Configure(true, false, true, 8, 0)
	for i := 0; i < 5; i++ {
		rec("G", "node-slow", "y.com", 500)
		rec("G", "node-fast", "x.com", 50)
	}
	rec("G", "node-slow", "x.com", 500)
	if got := FasterPeerSiteCands("G", "node-slow", "www.x.com", 100, cands); got != "" {
		t.Fatalf("incumbent under-sampled on site but promoted: %q", got)
	}
}
