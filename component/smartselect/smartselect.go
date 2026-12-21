// Package smartselect is the in-core telemetry + scoring layer added on top of
// the Smart group (vernesong/mihomo fork). It records real-connection metrics,
// exposes them over the controller API, adjusts Smart weights with an
// explainable formula, and optionally kicks stalled connections.
//
// Design constraints: no protocol code is touched; all state lives here behind
// one mutex taken only on connection close / API reads, never on the data path.
package smartselect

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ---- global switches (set from Smart group options) ----

var (
	enabled       atomic.Bool // scoring adjustment + telemetry; default on
	kickEnabled   atomic.Bool // stall kick; default off
	retryEnabled  atomic.Bool // preferred-set in-connection retry; default on
	stallSecs     atomic.Int64
	lossPenaltyMs atomic.Uint64 // float64 bits; ms added per 1% loss
	retries       atomic.Int64
	retrySuccess  atomic.Int64
)

const DefaultLossPenaltyMs = 12.8 // per 1% loss; Surge uses ~50, configurable

func init() {
	enabled.Store(true)
	retryEnabled.Store(true)
	stallSecs.Store(8)
	lossPenaltyMs.Store(math.Float64bits(DefaultLossPenaltyMs))
}

// Configure applies group options. Any smart group may set them; last wins,
// which matches single-config home use. enabled=false restores stock behaviour.
// lossPenalty<=0 keeps the current/default value (never silently changes it).
func Configure(on, kick, retry bool, stallSeconds int64, lossPenalty float64) {
	enabled.Store(on)
	kickEnabled.Store(kick)
	retryEnabled.Store(retry)
	if stallSeconds > 0 {
		stallSecs.Store(stallSeconds)
	}
	if lossPenalty > 0 {
		lossPenaltyMs.Store(math.Float64bits(lossPenalty))
	}
	if on {
		maybeLoadAndStart()
	}
}

func Enabled() bool      { return enabled.Load() }
func KickEnabled() bool  { return kickEnabled.Load() }
func RetryEnabled() bool { return enabled.Load() && retryEnabled.Load() }
func LossPenaltyMs() float64 {
	if v := math.Float64frombits(lossPenaltyMs.Load()); v > 0 {
		return v
	}
	return DefaultLossPenaltyMs
}

// NoteRetry counts one in-connection retry to the next preferred node.
func NoteRetry(success bool) {
	retries.Add(1)
	if success {
		retrySuccess.Add(1)
	}
}

// NoteRetrySwitch counts a retry and logs the switch decision.
func NoteRetrySwitch(group, site, from, to string, success bool) {
	NoteRetry(success)
	mu.Lock()
	defer mu.Unlock()
	logDecisionLocked(Decision{Group: group, Site: site, From: from, To: to, Reason: ReasonRetrySwitch})
}
func StallSeconds() int64 {
	if v := stallSecs.Load(); v > 0 {
		return v
	}
	return 8
}

// ---- events ----

type Event struct {
	Time        time.Time `json:"time"`
	Group       string    `json:"group"`
	Node        string    `json:"node"`
	Host        string    `json:"host"`
	Network     string    `json:"network"`
	ASN         string    `json:"asn,omitempty"`
	ConnectMs   int64     `json:"connectMs"`
	FirstByteMs int64     `json:"firstByteMs"`
	// BurstMs: time from connection start until cumulative download first
	// crossed BurstBytes (512KB); 0 = never crossed (n, Surge first-MB
	// latency). Counted with atomics on the data path, reported at close.
	BurstMs int64 `json:"burstMs,omitempty"`
	// Preconnect: established connection closed before the client sent or
	// received any byte (browser pre-connection). Neutral. Dial failures
	// never set it.
	Preconnect    bool    `json:"preconnect,omitempty"`
	UploadBytes   int64   `json:"uploadBytes"`
	DownloadBytes int64   `json:"downloadBytes"`
	PeakDownMbps  float64 `json:"peakDownMbps"`
	DurationMs    int64   `json:"durationMs"`
	LossRate      float64 `json:"lossRate"`
	Stalled       bool    `json:"stalled"`
	Failed        bool    `json:"failed"`
	Error         string  `json:"error,omitempty"`
}

type KickAudit struct {
	Time       time.Time `json:"time"`
	Group      string    `json:"group"`
	Node       string    `json:"node"`
	Host       string    `json:"host"`
	StallSecs  int64     `json:"stallSecs"`
	Downloaded int64     `json:"downloadedBytes"`
	Reason     string    `json:"reason"`
}

const (
	ringSize  = 1024
	sampleCap = 64  // per-node first-byte / throughput samples kept
	siteCap   = 500 // site-memory entries kept (LRU by lastSeen)
	nodeCap   = 256 // node aggregates kept (LRU by lastSeen)
	// Decayed counters: failures forget faster than connections so an idle
	// node's stale failure rate actually falls (equal decay preserves the
	// ratio). Half-lives: failures 6h, connections 24h. Hard cooldown and
	// consecFails are NOT decayed.
	failureHalfLife    = 6 * time.Hour
	connectionHalfLife = 24 * time.Hour
	cooldownOn         = 5 * time.Minute // base dial-failure cooldown, escalates x2, cap 30m
	// m: slow-winner stickiness, fully generic relative criteria (no
	// node/region/protocol special-casing): a winner whose real
	// first-byte median trails the best sampled peer by more than
	// max(group tolerance, 50% of the peer median) for 5 consecutive
	// successful records releases its pin (at most once per 10m per
	// node, anti ping-pong); selection then promotes the faster peer.
	// Low-sample nodes (<3 successes) with a known probe delay get one
	// exploration dial per group per 3m when the incumbent is slow by
	// the same relative yardstick.
	slowPinStreak      = 5
	pinReleaseCooldown = 10 * time.Minute
	exploreInterval    = 3 * time.Minute
	exploreMinSamples  = 3
	// n: burst (first-512KB) scoring + new-site concurrent alignment.
	BurstBytes = 512 * 1024
	// o: burst sampling window cap. Idle long connections (chat/WS/HTTP2
	// keep-alive) trickling to 512KB over seconds-to-minutes must not be
	// scored as slow delivery; samples beyond the window are discarded.
	BurstWindowMs   = 10000
	burstMinSamples = 3
	burstPenaltyCap = 300.0 // ms of effective-delay penalty at most
	alignWindow     = 500 * time.Millisecond
	// s: same-site comparison caps (bounded memory/state file).
	siteSampleCap   = 16 // samples kept per node per site
	siteKeysPerNode = 32 // sites kept per node (LRU by last sample)
	siteMinSamples  = 3  // same-site samples needed to compare/promote
	peerMaxFailRate = 0.2
	recentPickCap   = 512
)

type nodeAgg struct {
	group, node   string
	connections   float64 // decayed counter (half-life 24h)
	failures      float64 // decayed counter (half-life 6h)
	lastDecay     time.Time
	stalls        int64
	firstByte     []float64 // ms samples
	burst         []float64 // ms to first BurstBytes downloaded
	throughput    []float64 // Mbps samples (avg over conn)
	peakDownMbps  float64
	peakAt        time.Time
	lastSeen      time.Time
	cooldownUntil time.Time
	cooldownSetAt time.Time // when current cooldown was imposed (r)
	consecFails   int64
	consecStalls  int64
	successes     int64
	lastFailNote  time.Time
	slowStreak    int
	lastPinRel    time.Time
	// s: per-site first-byte samples (comparableSiteKey -> samples).
	// Global median mixes sites with different baseline latency, so
	// proactive switching compares same-site samples only.
	siteFirst map[string]*siteSamples
}

type siteSamples struct {
	samples []float64
	at      time.Time
}

type pickMem struct {
	node string
	at   time.Time
}

type siteMem struct {
	node  string
	score float64
	at    time.Time
}

var (
	mu         sync.Mutex
	ring       = make([]Event, 0, ringSize)
	kicks      = make([]KickAudit, 0, 128)
	nodes      = map[string]*nodeAgg{}
	sites      = map[string]siteMem{}
	exploreAt  = map[string]time.Time{} // group -> last exploration dial
	recentPick = map[string]pickMem{}   // group+site -> first pick in align window
	events     int64
)

func key(group, node string) string      { return group + "\x00" + node }
func siteMapKey(group, sk string) string { return group + "\x00" + sk }

func cooldownFor(consec int64) time.Duration {
	d := cooldownOn
	for i := int64(1); i < consec && d < 30*time.Minute; i++ {
		d *= 2
	}
	if d > 30*time.Minute {
		d = 30 * time.Minute
	}
	return d
}

// decayLocked applies half-life decay to failures/connections up to now.
// Caller holds mu. Decay runs before incrementing, so a new event after a
// long idle gap counts at full weight while old counts fade.
func (a *nodeAgg) decayLocked(now time.Time) {
	if a.lastDecay.IsZero() {
		a.lastDecay = now
		return
	}
	dt := now.Sub(a.lastDecay)
	if dt <= 0 {
		return
	}
	a.failures *= math.Pow(0.5, float64(dt)/float64(failureHalfLife))
	a.connections *= math.Pow(0.5, float64(dt)/float64(connectionHalfLife))
	if a.failures < 0.01 {
		a.failures = 0
	}
	if a.connections < a.failures {
		a.connections = a.failures
	}
	a.lastDecay = now
}

// pruneSitesLocked drops expired site memory and evicts oldest (LRU by
// lastSeen) beyond siteCap. Caller holds mu.
func pruneSitesLocked(now time.Time) {
	for mk, s := range sites {
		if now.Sub(s.at) > siteMaxAge {
			delete(sites, mk)
		}
	}
	if len(sites) <= siteCap {
		return
	}
	type kv struct {
		k  string
		at time.Time
	}
	all := make([]kv, 0, len(sites))
	for k, s := range sites {
		all = append(all, kv{k, s.at})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
	for _, e := range all[:len(all)-siteCap] {
		delete(sites, e.k)
	}
}

// IsRemoteTargetError reports whether err was reported back by the remote
// proxy about the target (e.g. sing-box style "remote error: open connection
// to <target>: i/o timeout"), meaning the proxy node itself was reachable
// and the target is dead. Such errors must not cool the node down or count
// against its failure rate; the caller may still retry another node in the
// same connection in case this node's egress is blocked by the target.
// Local entry dial failures ("connect error: dial tcp <vps>: ...", TLS
// handshake errors) are NOT remote target errors and keep hard cooldown.
func IsRemoteTargetError(err string) bool {
	e := strings.ToLower(err)
	if strings.Contains(e, "remote error:") {
		return true
	}
	// Other remote-reported target errors, but only when they are not a
	// local entry dial failure (which carries "connect error: dial ...").
	if strings.Contains(e, "connect error:") {
		return false
	}
	for _, s := range []string{
		"rejected", "host unreachable", "no route to host", "connection refused",
	} {
		if strings.Contains(e, s) && (strings.Contains(e, "remote") || strings.Contains(e, "open connection to")) {
			return true
		}
	}
	return false
}

// ShouldRecordDialError decides whether a dial error is booked against
// the node. Only an upstream/parent cancellation (context.Canceled,
// including parallel-dial loser cancellation) skips booking; a single
// dial's own timeout (context.DeadlineExceeded from the per-dial
// WithTimeout, parent not cancelled) is a real node failure and must
// cool down (q: the old ctx.Err()==nil check swallowed every timeout).
func ShouldRecordDialError(err, ctxErr error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return false
	}
	return err != nil
}

// ShouldDropUnwrapPin decides whether a dial error may drop the unwrap
// pin: only the node's own fault. Remote-target errors (node reachable,
// target dead) and parent cancellation must keep a healthy pin (s).
func ShouldDropUnwrapPin(err, ctxErr error) bool {
	return err != nil && ShouldRecordDialError(err, ctxErr) &&
		!IsRemoteTargetError(err.Error())
}

// NoteDialError is NoteFailure with error classification: remote-reported
// target errors do not trigger cooldown. Returns true if cooldown applied.
func NoteDialError(group, node, err string) bool {
	if IsRemoteTargetError(err) {
		return false
	}
	NoteFailure(group, node)
	return true
}

// NoteFailure is called synchronously at dial-failure time (before the async
// stats record) so the very next selection already sees the cooldown.
func NoteFailure(group, node string) {
	if !enabled.Load() {
		return
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	k := key(group, node)
	a := nodes[k]
	if a == nil {
		a = &nodeAgg{group: group, node: node, lastSeen: now}
		nodes[k] = a
		if len(nodes) > nodeCap {
			pruneNodesLocked(now)
		}
	}
	// p: network-quality gate. Cross-group multi-node entry failures in
	// a short window = local link flap; freeze learning instead of
	// cooling every good node.
	if noteEntryFailureLocked(group, node, now) {
		a.lastSeen = now
		return
	}
	// s: concurrent failures of one node (parallel dials / retries)
	// must not each escalate the cooldown 5m->10m->30m. While already
	// cooling, further failure notes only refresh timestamps; the
	// next escalation requires a failure after this cooldown expires
	// (or a success clearing consecFails first).
	if now.Before(a.cooldownUntil) {
		a.lastSeen = now
		a.lastFailNote = now
		return
	}
	a.decayLocked(now)
	a.consecFails++
	a.lastFailNote = now
	a.cooldownUntil = now.Add(cooldownFor(a.consecFails))
	a.cooldownSetAt = now
	a.lastSeen = now
	logDecisionLocked(Decision{Time: now, Group: group, From: node, Reason: ReasonFailCooldown})
	markDirty()
}

// InCooldown reports whether the node recently failed dialing and must not be
// selected while any non-cooled alternative exists.
func InCooldown(group, node string) bool {
	if !enabled.Load() {
		return false
	}
	mu.Lock()
	defer mu.Unlock()
	a := nodes[key(group, node)]
	return a != nil && time.Now().Before(a.cooldownUntil)
}

// HasSuccess reports whether the node has a recorded successful connection
// (cold-start preference over never-proven nodes).
func HasSuccess(group, node string) bool {
	mu.Lock()
	defer mu.Unlock()
	a := nodes[key(group, node)]
	return a != nil && a.successes > 0
}

// Candidate is one node's cold-start ranking inputs. Delay is the probe
// delay (proxy.LastDelayForTestUrl); 0 or 0xffff means unknown/not alive.
type Candidate struct {
	Name      string
	Delay     uint16
	Cooled    bool
	Avoided   bool
	Suspected bool
	Proven    bool
	Factor    float64
	Index     int
}

func delayKnown(d uint16) bool { return d != 0 && d != 0xffff }

// LessCandidate ranks cold-start candidates. Cooled/suspected always lose.
// A proven node no longer permanently locks out unproven nodes: when both
// probe delays are known and differ by more than the tolerance, the lower
// delay wins, so a new group can explore a much faster node instead of
// staying on the first config entry that happened to succeed. Within the
// tolerance (or with unknown delays) proven nodes keep priority, preserving
// the b-version guard against cold-starting onto dead nodes.
func LessCandidate(a, b Candidate, tolerance uint16, hasPriority bool) bool {
	if a.Cooled != b.Cooled {
		return !a.Cooled
	}
	if a.Avoided != b.Avoided {
		return !a.Avoided
	}
	if a.Suspected != b.Suspected {
		return !a.Suspected
	}
	// s: explicit policy-priority outranks probe-delay ordering; the
	// user configured the factor on purpose. Cooled/avoided/suspected
	// still lose first (health guards above).
	if hasPriority && a.Factor != b.Factor {
		return a.Factor > b.Factor
	}
	if delayKnown(a.Delay) && delayKnown(b.Delay) {
		var diff uint16
		if a.Delay > b.Delay {
			diff = a.Delay - b.Delay
		} else {
			diff = b.Delay - a.Delay
		}
		if diff > tolerance {
			return a.Delay < b.Delay
		}
		// within tolerance: fall through to proven/index tie-breaks
		if a.Proven != b.Proven {
			return a.Proven
		}
		if hasPriority && a.Factor != b.Factor {
			return a.Factor > b.Factor
		}
		return a.Index < b.Index
	}
	if a.Proven != b.Proven {
		return a.Proven
	}
	if hasPriority && a.Factor != b.Factor {
		return a.Factor > b.Factor
	}
	if delayKnown(a.Delay) != delayKnown(b.Delay) {
		return delayKnown(a.Delay)
	}
	if a.Delay != b.Delay {
		return a.Delay < b.Delay
	}
	return a.Index < b.Index
}

// SortCandidates sorts in place by LessCandidate (stable).
func SortCandidates(c []Candidate, tolerance uint16, hasPriority bool) {
	sort.SliceStable(c, func(i, j int) bool {
		return LessCandidate(c[i], c[j], tolerance, hasPriority)
	})
}

// isNormalClose reports whether err is a normal transport close (peer or
// client hung up after data flowed), not a node failure.
func isNormalClose(err string) bool {
	e := strings.ToLower(err)
	// s: "unexpected EOF" is a truncated stream, not a clean close;
	// it contains "eof" so it must be excluded before the list match.
	if strings.Contains(e, "unexpected eof") {
		return false
	}
	for _, s := range []string{
		"ws closed: 1000", "ws closed: 1001", "eof",
		"use of closed network connection", "context canceled",
	} {
		if strings.Contains(e, s) {
			return true
		}
	}
	return false
}

// Record stores one finished connection. Called on close / dial failure only.
// It returns whether the event is a real node failure: Failed after filtering
// normal closes (bytes downloaded + ws closed 1000/EOF) and remote-target
// errors. Callers must use this verdict, not the raw error, for weight cuts
// and pin deletion. Disabled: returns e.Failed unchanged (stock behaviour).
func Record(e Event) bool {
	if !enabled.Load() {
		return e.Failed
	}
	// n: browser pre-connection closed with zero bytes both ways is
	// neutral (Surge pre-connection guard): not a failure, not a success,
	// no connection/sample pollution, not even an audit ring entry (they
	// are frequent). Established-then-empty is flagged by the caller via
	// Preconnect; a non-failed 0/0 event is the same thing. Dial failures
	// (Failed, no Preconnect flag) still count as real failures.
	if e.Preconnect || (e.UploadBytes == 0 && e.DownloadBytes == 0 && !e.Failed) {
		return false
	}
	// A normal close after bytes were downloaded (e.g. WS close 1000 at the
	// end of a video segment) is not a failure: do not count it, cool the
	// node down, or drop its site pins.
	if e.Failed && e.DownloadBytes > 0 && isNormalClose(e.Error) {
		e.Failed = false
	}
	// Remote-reported target error: node was reachable, target is dead.
	// Neutral for the node: no failure count, no cooldown, no pin drop,
	// and not a success either (must not clear an existing cooldown).
	remoteTarget := e.Failed && IsRemoteTargetError(e.Error)
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	// stall heuristic: only true 0-byte non-UDP TCP stalls with a known host
	// (do not flag normal Keep-Alive small responses like OCSP/HTTP 304 where
	// DownloadBytes > 0 or FirstByteMs > 0, or anonymous UDP keep-alives).
	if !e.Failed && e.UploadBytes > 0 && e.DownloadBytes == 0 && e.FirstByteMs == 0 &&
		e.Host != "" && !strings.EqualFold(e.Network, "udp") && e.DurationMs > StallSeconds()*1000 {
		e.Stalled = true
	}
	mu.Lock()
	defer mu.Unlock()
	events++
	if len(ring) >= ringSize {
		ring = append(ring[:0], ring[1:]...)
	}
	ring = append(ring, e)
	if remoteTarget {
		// Absolutely neutral: keep the audit event only. Do not count a
		// connection/failure/success, clear an existing cooldown, or feed
		// firstByte/throughput/site samples with the target's timeout.
		return false
	}

	// p: unstable freeze. A success proves the link works and ends it;
	// failures during the freeze do not accumulate, cool, or drop pins.
	unstable := unstableLocked(e.Time)
	if unstable && !e.Failed && !e.Stalled {
		clearUnstableLocked()
		unstable = false
	}
	k := key(e.Group, e.Node)
	a := nodes[k]
	if a == nil {
		a = &nodeAgg{group: e.Group, node: e.Node, lastSeen: e.Time}
		nodes[k] = a
		if len(nodes) > nodeCap {
			pruneNodesLocked(e.Time)
		}
	}
	a.decayLocked(e.Time)
	a.connections++
	a.lastSeen = e.Time
	if e.Failed && !remoteTarget && !unstable {
		a.failures++
		// NoteFailure (sync, at dial time) may already have set the cooldown
		// for this same failure; do not escalate twice for one event.
		if e.Time.Sub(a.lastFailNote) > 10*time.Second {
			a.consecFails++
			a.cooldownUntil = e.Time.Add(cooldownFor(a.consecFails))
			a.cooldownSetAt = e.Time
		}
	} else if !e.Stalled && !e.Failed {
		a.successes++
		a.consecStalls = 0
		// r: only a connection dialed AFTER the cooldown was imposed
		// (e.g. all-cooled fallback that then succeeded) may lift it.
		// A pre-existing long connection closing normally seconds later
		// must not instantly un-cool a node that just failed dialing.
		connStart := e.Time.Add(-time.Duration(e.DurationMs) * time.Millisecond)
		if a.cooldownSetAt.IsZero() || connStart.After(a.cooldownSetAt) {
			a.consecFails = 0
			a.cooldownUntil = time.Time{}
			a.cooldownSetAt = time.Time{}
		}
		// Decay historical stall count on sustained successes so past stalls
		// do not permanently dock a recovered node forever.
		if a.stalls > 0 && a.successes%10 == 0 {
			a.stalls--
		}
	}
	if e.Stalled {
		a.stalls++
		a.consecStalls++
		// Require 2 consecutive real 0-byte stalls before hard-cooling a node,
		// preventing a single transient connection from knocking out a healthy node.
		if a.consecStalls >= 2 && !unstable {
			a.cooldownUntil = e.Time.Add(cooldownOn)
			a.cooldownSetAt = e.Time
		}
	}
	if e.FirstByteMs > 0 && e.DownloadBytes > 0 {
		a.firstByte = appendSample(a.firstByte, float64(e.FirstByteMs))
		a.addSiteSampleLocked(comparableSiteKey(e.Host), float64(e.FirstByteMs), e.Time)
	}
	// n: burst sample only from connections that actually delivered the
	// full 512KB without failing; long-tail trickle connections that
	// never cross the threshold contribute nothing (by design).
	// o: also cap at BurstWindowMs so idle long connections that slowly
	// drip to 512KB (or a -1 abandoned sentinel) never pollute scoring.
	if e.BurstMs > 0 && e.BurstMs <= BurstWindowMs && e.DownloadBytes >= BurstBytes && !e.Failed {
		a.burst = appendSample(a.burst, float64(e.BurstMs))
	}
	if e.DurationMs > 500 && e.DownloadBytes > 0 {
		mbps := float64(e.DownloadBytes) * 8 / (float64(e.DurationMs) / 1000) / 1e6
		a.throughput = appendSample(a.throughput, mbps)
	}
	if e.PeakDownMbps > a.peakDownMbps || e.Time.Sub(a.peakAt) > 30*time.Minute {
		if e.PeakDownMbps > 0 {
			a.peakDownMbps = e.PeakDownMbps
			a.peakAt = e.Time
		}
	}
	// site memory: exact host, domain suffix and ASN (when known) all
	// remember the node that served them well, scoped per group so smart
	// groups do not overwrite each other's pins.
	if e.Host != "" && !e.Failed && !e.Stalled && e.FirstByteMs > 0 && e.DownloadBytes > 0 {
		score := 1000.0 / (1000.0 + float64(e.FirstByteMs))
		for _, sk := range SiteKeys(e.Host, e.ASN) {
			mk := siteMapKey(e.Group, sk)
			old, ok := sites[mk]
			switch {
			case !ok || e.Time.Sub(old.at) > time.Hour:
				sites[mk] = siteMem{node: e.Node, score: score, at: e.Time}
			case old.node == e.Node:
				// EMA: one freak-fast sample must not lock the pin for an
				// hour; sustained slowness decays the score so a faster
				// node can take over.
				sites[mk] = siteMem{node: e.Node, score: old.score*0.7 + score*0.3, at: e.Time}
			case score >= old.score:
				sites[mk] = siteMem{node: e.Node, score: score, at: e.Time}
			}
		}
	}
	// failure drops every site-memory pin pointing at the failed node for
	// this group + host/suffix/ASN, so it cannot be re-pinned by stale memory.
	if e.Failed && !remoteTarget && !unstable && e.Host != "" {
		for _, sk := range SiteKeys(e.Host, e.ASN) {
			mk := siteMapKey(e.Group, sk)
			if old, ok := sites[mk]; ok && old.node == e.Node {
				delete(sites, mk)
			}
		}
	}
	if len(sites) > siteCap {
		pruneSitesLocked(e.Time)
	}
	markDirty()
	if unstable && e.Failed {
		return false
	}
	return e.Failed
}

// SiteKeys returns memory keys from most to least specific: exact host,
// domain suffix (last two labels, three for known second-level suffixes),
// and ASN when known.
func SiteKeys(host, asn string) []string {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" && asn == "" {
		return nil
	}
	keys := []string{}
	if host != "" {
		// n: cross-domain ecosystems (Google/Microsoft/OpenAI, as in
		// Surge) are one logical site; the eco key comes first so page,
		// media and auth domains share one pin instead of forking exits.
		if eco := EcosystemOf(host); eco != "" {
			keys = append(keys, "eco:"+eco)
		}
		keys = append(keys, "host:"+host)
		parts := strings.Split(host, ".")
		if len(parts) > 2 {
			n := 2
			second := parts[len(parts)-2] + "." + parts[len(parts)-1]
			switch second {
			case "co.uk", "org.uk", "com.cn", "net.cn", "org.cn", "com.tw", "com.hk", "co.jp", "com.au", "com.br":
				n = 3
			}
			if len(parts) > n {
				keys = append(keys, "suffix:"+strings.Join(parts[len(parts)-n:], "."))
			}
		}
	}
	if asn != "" && asn != "unknown" {
		keys = append(keys, "asn:"+asn)
	}
	return keys
}

// comparableSiteKey is the single key under which first-byte samples are
// compared across nodes: ecosystem when known, else registrable suffix,
// else exact host. Same granularity AlignPick uses, so page/media/auth
// of one service compare together but unrelated sites never mix (s).
func comparableSiteKey(host string) string {
	if eco := EcosystemOf(host); eco != "" {
		return "eco:" + eco
	}
	ks := SiteKeys(host, "")
	if len(ks) == 0 {
		return ""
	}
	for _, k := range ks {
		if strings.HasPrefix(k, "suffix:") {
			return k
		}
	}
	// 2-label host: SiteKeys yields only host:<registrable>; normalize
	// to the suffix form so x.com and www.x.com share one key.
	return "suffix:" + strings.TrimPrefix(ks[len(ks)-1], "host:")
}

// siteMedianLocked returns the node's same-site first-byte median and
// sample count. Caller holds mu.
func (a *nodeAgg) siteMedianLocked(siteKey string) (float64, int) {
	if a == nil || siteKey == "" {
		return 0, 0
	}
	ss := a.siteFirst[siteKey]
	if ss == nil {
		return 0, 0
	}
	return median(ss.samples), len(ss.samples)
}

func (a *nodeAgg) addSiteSampleLocked(siteKey string, v float64, at time.Time) {
	if siteKey == "" {
		return
	}
	if a.siteFirst == nil {
		a.siteFirst = map[string]*siteSamples{}
	}
	ss := a.siteFirst[siteKey]
	if ss == nil {
		if len(a.siteFirst) >= siteKeysPerNode {
			oldest, oldestAt := "", time.Time{}
			for k, v := range a.siteFirst {
				if oldest == "" || v.at.Before(oldestAt) {
					oldest, oldestAt = k, v.at
				}
			}
			delete(a.siteFirst, oldest)
		}
		ss = &siteSamples{}
		a.siteFirst[siteKey] = ss
	}
	if len(ss.samples) >= siteSampleCap {
		ss.samples = append(ss.samples[:0], ss.samples[1:]...)
	}
	ss.samples = append(ss.samples, v)
	ss.at = at
}

// EcosystemOf returns the cross-domain ecosystem a host belongs to
// ("google", "microsoft", "openai") or "". Generic public-service
// groupings (same idea as Surge Smart 3.0): a service spanning several
// registered domains must leave through one exit, or media/auth breaks.
// Matching is registrable-domain based, so google.evil.example and
// evilgoogle.example do not match.
func EcosystemOf(host string) string {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" {
		return ""
	}
	parts := strings.Split(host, ".")
	reg := "" // registrable label, e.g. "google" in www.google.co.uk
	if len(parts) >= 2 {
		reg = parts[len(parts)-2]
		if len(parts) >= 3 {
			second := parts[len(parts)-2] + "." + parts[len(parts)-1]
			switch second {
			case "co.uk", "org.uk", "com.cn", "net.cn", "org.cn", "com.tw", "com.hk", "co.jp", "com.au", "com.br":
				reg = parts[len(parts)-3]
			}
		}
	}
	switch reg {
	case "google", "gstatic", "googleapis", "recaptcha", "youtube", "googlevideo":
		return "google"
	case "microsoft", "microsoftonline", "live", "outlook", "office", "sharepoint":
		return "microsoft"
	case "chatgpt", "openai", "oaistatic", "oaiusercontent":
		return "openai"
	}
	return ""
}

// AlignPick keeps concurrent connections to a new site on one exit: the
// first pick for a site is remembered for alignWindow (500ms); another
// connection to the same site inside the window is aligned to that node
// when it is among names. The window is fixed from the first pick (hits
// do not extend it), so this only merges the initial burst, never pins.
func AlignPick(group, host, incumbent string, names []string) string {
	if !enabled.Load() || host == "" || incumbent == "" {
		return ""
	}
	site := ""
	if eco := EcosystemOf(host); eco != "" {
		site = "eco:" + eco
	} else if ks := SiteKeys(host, ""); len(ks) > 0 {
		site = ks[len(ks)-1] // suffix: when present, else host:
	}
	if site == "" {
		return ""
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	mk := siteMapKey(group, site)
	if old, ok := recentPick[mk]; ok && now.Sub(old.at) < alignWindow {
		if old.node == incumbent {
			return ""
		}
		for _, n := range names {
			if n == old.node && !now.Before(cooldownOfLocked(group, old.node)) {
				return old.node
			}
		}
		return ""
	}
	if len(recentPick) >= recentPickCap {
		for k, v := range recentPick {
			if now.Sub(v.at) >= alignWindow {
				delete(recentPick, k)
			}
		}
	}
	recentPick[mk] = pickMem{node: incumbent, at: now}
	return ""
}

func cooldownOfLocked(group, node string) time.Time {
	if a := nodes[key(group, node)]; a != nil {
		return a.cooldownUntil
	}
	return time.Time{}
}

func appendSample(s []float64, v float64) []float64 {
	if len(s) >= sampleCap {
		s = append(s[:0], s[1:]...)
	}
	return append(s, v)
}

func median(s []float64) float64 {
	if len(s) == 0 {
		return 0
	}
	c := append([]float64(nil), s...)
	sort.Float64s(c)
	n := len(c)
	if n%2 == 1 {
		return c[n/2]
	}
	return (c[n/2-1] + c[n/2]) / 2
}

// jitterMs is MAD of first-byte samples, capped at 20ms of penalty-equivalent
// (brief: 抖动惩罚封顶 20). Returned in ms, cap applied by caller formula.
func jitterMs(s []float64) float64 {
	if len(s) < 3 {
		return 0
	}
	med := median(s)
	dev := make([]float64, len(s))
	for i, v := range s {
		dev[i] = math.Abs(v - med)
	}
	return median(dev) * 1.4826
}

// ---- scoring ----

type ScoreInput struct {
	Group, Node, Host string
	ASN               string
	BaseWeight        float64 // stock Smart weight (0 = not enough samples)
	ConnectMs         int64
	LatencyMs         int64 // first-byte EMA from Smart stats
	LossRate          float64
	Failed            bool
	Neutral           bool // pre-connection: return BaseWeight untouched
}

// siteScaleFor weights site memory by key specificity, by prefix not by
// slice index (a 2-label host has no suffix: key, so asn: sits at index 1
// and must still get 0.5, not 0.7).
func siteScaleFor(sk string) float64 {
	switch {
	case strings.HasPrefix(sk, "eco:"):
		return 0.85
	case strings.HasPrefix(sk, "host:"):
		return 1.0
	case strings.HasPrefix(sk, "suffix:"):
		return 0.7
	default: // asn:
		return 0.5
	}
}

// AdjustWeight blends the stock weight with the explainable smartselect
// formula. When disabled it returns BaseWeight unchanged (one-key rollback).
func AdjustWeight(in ScoreInput) float64 {
	if !enabled.Load() || in.Neutral {
		return in.BaseWeight
	}
	now := time.Now()
	mu.Lock()
	a := nodes[key(in.Group, in.Node)]
	var fbMed, jit, peak, decayedFailRate, burstMed float64
	var burstSamples int
	var peakAt, cooldownUntil time.Time
	var stalls int64
	if a != nil {
		a.decayLocked(now)
		if a.connections >= 3 {
			decayedFailRate = a.failures / a.connections
		}
		fbMed = median(a.firstByte)
		// s: prefer same-site median when sampled enough; global
		// median mixes sites with different baselines. Insufficient
		// same-site samples fall back to global (weighting is not a
		// proactive switch; FasterPeer/NoteSlowPin are stricter).
		if med, n := a.siteMedianLocked(comparableSiteKey(in.Host)); n >= siteMinSamples && med > 0 {
			fbMed = med
		}
		if len(a.burst) >= burstMinSamples {
			burstMed = median(a.burst)
			burstSamples = len(a.burst)
		}
		jit = jitterMs(a.firstByte)
		peak, peakAt, cooldownUntil, stalls = a.peakDownMbps, a.peakAt, a.cooldownUntil, a.stalls
	}
	var site siteMem
	hasSite := false
	siteScale := 1.0
	for _, sk := range SiteKeys(in.Host, in.ASN) {
		if v, ok := sites[siteMapKey(in.Group, sk)]; ok {
			site, hasSite = v, true
			siteScale = siteScaleFor(sk)
			break
		}
	}
	mu.Unlock()

	lat := float64(in.LatencyMs)
	if fbMed > 0 {
		lat = fbMed
	}
	if lat <= 0 {
		lat = float64(in.ConnectMs)
	}
	// effective delay: latency + jitter penalty (capped 20ms) + loss penalty
	// (default 1% loss ~= +12.8ms; smartselect-loss-penalty-ms can raise
	// it to Surge's ~50ms per 1%)
	jitterPenalty := math.Min(jit, 20)
	// Loss input is upstream TCP-retransmission EMA; decayedFailRate is
	// smartselect's real connection failure rate (remote-error / normal-
	// close already filtered in Record). They overlap on a dying node, so
	// take the max instead of summing: no double penalty, but a node that
	// fails connections without retransmits still pays.
	lossRate := math.Max(in.LossRate, decayedFailRate)
	lossPenalty := lossRate * LossPenaltyMs() * 100
	// n: burst penalty. BurstMs includes the first-byte wait, so only the
	// incremental transfer time beyond first byte counts (no double
	// penalty with lat), at quarter weight capped at burstPenaltyCap:
	// a node answering in 100ms but needing 2s for 512KB pays
	// min(1900,1200)*0.25 = 300ms; a 100ms/300ms node pays 50ms.
	burstPenalty := 0.0
	if burstSamples >= burstMinSamples && burstMed > lat {
		burstPenalty = math.Min(burstMed-lat, burstPenaltyCap*4) * 0.25
	}
	eff := lat + jitterPenalty + lossPenalty + burstPenalty
	// k: scale 1500->800 and share 0.3->0.4. 168 vs 425ms weight gap
	// 0.042->0.089, 80 vs 232ms 0.027->0.063: fast nodes can outrun base
	// inertia, while upstream EMA + site bonus still damp ping-pong.
	factor := math.Exp(-eff / 800.0)

	w := in.BaseWeight
	if w <= 0 {
		w = factor * 0.6 // cold node: usable but below proven nodes
	} else {
		w = w*0.6 + factor*0.4
	}

	// passive bandwidth bonus, narrowed + decayed; zero during cooldown
	// (冷却禁带宽抵扣: a cooling-down node cannot buy its way back with speed)
	inCooldown := now.Before(cooldownUntil)
	if !inCooldown && peak > 0 {
		ageMin := now.Sub(peakAt).Minutes()
		decay := math.Exp(-ageMin / 30.0)
		switch {
		case peak >= 80:
			w += 0.02 * decay
		case peak >= 40:
			w += 0.01 * decay
		}
	}
	if inCooldown {
		// hard floor: a node that just failed to dial must rank below every
		// live node and below smart.AllowedWeight (0.4), not merely -0.05.
		if w > 0.05 {
			w = 0.05
		}
	}
	// recent stalls hurt, capped
	if stalls > 0 {
		w -= math.Min(float64(stalls)*0.01, 0.05)
	}
	// site memory bonus
	if hasSite && in.Host != "" && site.node == in.Node && now.Sub(site.at) < 6*time.Hour {
		w += 0.02 * site.score * siteScale
	}
	if in.Failed {
		w *= 0.1
		if w > 0.05 {
			w = 0.05
		}
	}
	if w < 0 {
		w = 0
	}
	if w > 1.5 {
		w = 1.5
	}
	return w
}

// peerFreshWindow: a promotion/release target must have a fresh real
// sample (or a known probe delay proving reachability). Stale medians
// from hours ago must not attract traffic to a now-dead node (q).
const peerFreshWindow = 30 * time.Minute

// bestPeerLocked returns the sampled peer (not exclude, not cooled) with
// the lowest first-byte median in the group. When allowed is non-nil the
// peer must be in the caller's current alive candidate set (alive for the
// test URL and supporting the current network); dead/filtered-out nodes
// are never chosen. Caller holds mu.
func bestPeerLocked(group, exclude string, now time.Time, allowed map[string]Candidate) (string, float64, bool) {
	return bestPeerSiteLocked(group, exclude, "", now, allowed)
}

// bestPeerSiteLocked is bestPeerLocked comparing same-site samples when
// siteKey != "" (s): a peer needs >=siteMinSamples on that site, its
// median is that site's, never the cross-site global median.
func bestPeerSiteLocked(group, exclude, siteKey string, now time.Time, allowed map[string]Candidate) (string, float64, bool) {
	best, bestMed := "", 0.0
	for _, a := range nodes {
		if a.group != group || a.node == exclude {
			continue
		}
		peerMed, peerN := median(a.firstByte), len(a.firstByte)
		if siteKey != "" {
			peerMed, peerN = a.siteMedianLocked(siteKey)
		}
		if peerN < exploreMinSamples {
			continue
		}
		if now.Before(a.cooldownUntil) || avoidedLocked(group, a.node) {
			continue
		}
		// s: a fast-but-flaky peer must not be promoted: decayed
		// failure rate above 20% (with enough connections to judge)
		// disqualifies it regardless of first-byte median.
		a.decayLocked(now)
		if a.connections >= 3 && a.failures/a.connections > peerMaxFailRate {
			continue
		}
		fresh := !a.lastSeen.IsZero() && now.Sub(a.lastSeen) <= peerFreshWindow
		if allowed != nil {
			c, ok := allowed[a.node]
			if !ok || c.Cooled || c.Avoided {
				continue
			}
			if !fresh && !delayKnown(c.Delay) {
				continue
			}
		} else if !fresh {
			continue
		}
		if peerMed > 0 && (best == "" || peerMed < bestMed) {
			best, bestMed = a.node, peerMed
		}
	}
	return best, bestMed, best != ""
}

// slowGapMs is the generic relative slowness yardstick: the larger of
// the group's own tolerance and half the faster peer's median. Purely
// relative, so it scales from LAN-fast to intercontinental groups.
func slowGapMs(peerMed float64, tolerance uint16) float64 {
	gap := peerMed * 0.5
	if float64(tolerance) > gap {
		gap = float64(tolerance)
	}
	return gap
}

// NoteSlowPin is called after a successful record. It returns true when
// the node's real first-byte median has trailed the best sampled peer by
// more than slowGapMs for slowPinStreak consecutive records and the per-node release
// cooldown has passed: the caller must drop the unwrap pin so the next
// dial re-competes. Site-memory pins for the node are cleared here.
// Anti ping-pong: medians (own >=5 samples, peer >=3), 5-record streak,
// one release per node per 10m.
func NoteSlowPin(group, node string, tolerance uint16) bool {
	return NoteSlowPinSite(group, node, "", tolerance)
}

func NoteSlowPinSite(group, node, site string, tolerance uint16) bool {
	return NoteSlowPinSiteCands(group, node, site, tolerance, nil)
}

// NoteSlowPinSiteCands is NoteSlowPinSite restricted to the caller's
// current alive candidate set as peers (q).
func NoteSlowPinSiteCands(group, node, site string, tolerance uint16, cands []Candidate) bool {
	if !enabled.Load() {
		return false
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	if unstableLocked(now) {
		return false
	}
	a := nodes[key(group, node)]
	if a == nil {
		return false
	}
	// s: with a known site, compare same-site medians only; either
	// side under-sampled on this site means no proactive release
	// (exploration collects the missing samples instead).
	siteKey := comparableSiteKey(site)
	ownMed, ownN := median(a.firstByte), len(a.firstByte)
	if siteKey != "" {
		ownMed, ownN = a.siteMedianLocked(siteKey)
		if ownN < siteMinSamples {
			a.slowStreak = 0
			return false
		}
	} else if ownN < 5 {
		return false
	}
	peer, peerMed, ok := bestPeerSiteLocked(group, node, siteKey, now, candMap(cands))
	if !ok || ownMed-peerMed <= slowGapMs(peerMed, tolerance) {
		a.slowStreak = 0
		return false
	}
	a.slowStreak++
	if a.slowStreak < slowPinStreak || now.Sub(a.lastPinRel) < pinReleaseCooldown {
		return false
	}
	a.slowStreak = 0
	a.lastPinRel = now
	logDecisionLocked(Decision{Time: now, Group: group, Site: site, From: node, To: peer, Reason: ReasonSlowPinRelease})
	for mk, sm := range sites {
		if sm.node == node && strings.HasPrefix(mk, group+"\x00") {
			delete(sites, mk)
		}
	}
	markDirty()
	return true
}

// FasterPeer returns a candidate (from names, typically the selected
// list) whose sampled first-byte median beats the incumbent's by more
// than slowGapMs, or "" if none. Selection-time promotion: releasing the pin
// alone does not tilt traffic while stored weights still rank the slow
// winner first.
func FasterPeer(group, incumbent string, tolerance uint16, names []string) string {
	return FasterPeerSite(group, incumbent, "", tolerance, names)
}

func FasterPeerSite(group, incumbent, site string, tolerance uint16, names []string) string {
	cands := make([]Candidate, len(names))
	for i, n := range names {
		cands[i] = Candidate{Name: n}
	}
	return FasterPeerSiteCands(group, incumbent, site, tolerance, cands)
}

// FasterPeerSiteCands takes the full alive candidate set (not the
// truncated filtered list), so a faster peer outside filtered top-3 can
// still be promoted to filtered[0] by the caller (q).
func FasterPeerSiteCands(group, incumbent, site string, tolerance uint16, cands []Candidate) string {
	if !enabled.Load() || incumbent == "" {
		return ""
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	inc := nodes[key(group, incumbent)]
	if inc == nil {
		return ""
	}
	siteKey := comparableSiteKey(site)
	incMed, incN := median(inc.firstByte), len(inc.firstByte)
	if siteKey != "" {
		incMed, incN = inc.siteMedianLocked(siteKey)
		if incN < siteMinSamples {
			return ""
		}
	} else if incN < 5 {
		return ""
	}
	peer, peerMed, ok := bestPeerSiteLocked(group, incumbent, siteKey, now, candMap(cands))
	if !ok || incMed-peerMed <= slowGapMs(peerMed, tolerance) {
		return ""
	}
	logDecisionLocked(Decision{Time: now, Group: group, Site: site, From: incumbent, To: peer, Reason: ReasonFasterPeer})
	return peer
}

func candMap(cands []Candidate) map[string]Candidate {
	if cands == nil {
		return nil
	}
	m := make(map[string]Candidate, len(cands))
	for _, c := range cands {
		m[c.Name] = c
	}
	return m
}

// ExplorePick returns a low-sample candidate worth one exploration dial,
// or "". cands must be pre-filtered alive / UDP-capable / not cooled by
// the caller. A candidate qualifies when it has <3 successes, a known
// probe delay, and is plausibly much faster than the incumbent (probe
// delay under the incumbent's real median by more than slowGapMs, or
// under its probe delay by more than slowGapMs when no median exists). At most one pick per group per
// exploreInterval; a failed exploration cools the node down via the
// normal dial-failure path, a successful one builds its sample count
// until it qualifies as a peer for FasterPeer/NoteSlowPin.
func ExplorePick(group, incumbent string, incumbentDelay, tolerance uint16, cands []Candidate) string {
	return ExplorePickSite(group, incumbent, "", incumbentDelay, tolerance, cands)
}

func ExplorePickSite(group, incumbent, site string, incumbentDelay, tolerance uint16, cands []Candidate) string {
	if !enabled.Load() {
		return ""
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	if now.Sub(exploreAt[group]) < exploreInterval {
		return ""
	}
	incMed := 0.0
	siteKey := comparableSiteKey(site)
	if inc := nodes[key(group, incumbent)]; inc != nil {
		if siteKey != "" {
			if med, n := inc.siteMedianLocked(siteKey); n >= siteMinSamples {
				incMed = med
			}
		} else if len(inc.firstByte) >= 5 {
			incMed = median(inc.firstByte)
		}
	}
	best, bestDelay := "", uint16(0)
	for _, c := range cands {
		if c.Name == incumbent || c.Cooled || c.Avoided || avoidedLocked(group, c.Name) || !delayKnown(c.Delay) {
			continue
		}
		if a := nodes[key(group, c.Name)]; a != nil {
			// s: samples older than peerFreshWindow are stale; a node
			// proven long ago must be re-explorable or its slow old
			// data can never refresh.
			stale := now.Sub(a.lastSeen) > peerFreshWindow
			if now.Before(a.cooldownUntil) ||
				(!stale && a.successes >= exploreMinSamples) {
				continue
			}
			// already sampled (fresh, same site when known) and not
			// fast: stop exploring it
			candMed, candN := median(a.firstByte), len(a.firstByte)
			if siteKey != "" {
				candMed, candN = a.siteMedianLocked(siteKey)
			}
			if !stale && candN > 0 && incMed > 0 && candMed > incMed-slowGapMs(incMed, tolerance) {
				continue
			}
		}
		plausible := false
		if incMed > 0 {
			plausible = float64(c.Delay) < incMed-slowGapMs(incMed, tolerance)
		} else if delayKnown(incumbentDelay) {
			plausible = float64(c.Delay) < float64(incumbentDelay)-slowGapMs(float64(incumbentDelay), tolerance)
		}
		if plausible && (best == "" || c.Delay < bestDelay) {
			best, bestDelay = c.Name, c.Delay
		}
	}
	if best != "" {
		exploreAt[group] = now
		logDecisionLocked(Decision{Time: now, Group: group, Site: site, From: incumbent, To: best, Reason: ReasonExplore})
	}
	return best
}

// ---- API snapshots ----

type NodeMetrics struct {
	Group             string    `json:"group"`
	Node              string    `json:"node"`
	Connections       int64     `json:"connections"`
	Failures          int64     `json:"failures"`
	FailureRate       float64   `json:"failureRate"`
	Stalls            int64     `json:"stalls"`
	FirstByteMedMs    float64   `json:"firstByteMedianMs"`
	BurstMedMs        float64   `json:"burstMedianMs"`
	BurstSamples      int       `json:"burstSamples"`
	JitterMs          float64   `json:"jitterMs"`
	ThroughputMedMbps float64   `json:"throughputMedianMbps"`
	PeakDownMbps      float64   `json:"peakDownMbps"`
	InCooldown        bool      `json:"inCooldown"`
	Avoided           bool      `json:"avoided"`
	LastSeen          time.Time `json:"lastSeen"`
}

func Metrics() map[string]any {
	mu.Lock()
	defer mu.Unlock()
	now := time.Now()
	out := make([]NodeMetrics, 0, len(nodes))
	for _, a := range nodes {
		a.decayLocked(now)
		fr := 0.0
		if a.connections > 0 {
			fr = a.failures / a.connections
		}
		out = append(out, NodeMetrics{
			Group: a.group, Node: a.node, Connections: int64(math.Round(a.connections)),
			Failures: int64(math.Round(a.failures)), FailureRate: fr, Stalls: a.stalls,
			FirstByteMedMs: median(a.firstByte), BurstMedMs: median(a.burst),
			BurstSamples: len(a.burst), JitterMs: jitterMs(a.firstByte),
			ThroughputMedMbps: median(a.throughput), PeakDownMbps: a.peakDownMbps,
			InCooldown: now.Before(a.cooldownUntil), Avoided: avoidedLocked(a.group, a.node), LastSeen: a.lastSeen,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		return out[i].Node < out[j].Node
	})
	return map[string]any{
		"enabled": enabled.Load(), "kickEnabled": kickEnabled.Load(),
		"retryEnabled": RetryEnabled(), "retries": retries.Load(),
		"retrySuccess": retrySuccess.Load(), "lossPenaltyMs": LossPenaltyMs(),
		"stallSeconds": StallSeconds(), "totalEvents": events,
		"networkUnstable": unstableLocked(now),
		"nodes":           out, "kicks": append([]KickAudit(nil), kicks...),
	}
}

func Events(limit int) []Event {
	mu.Lock()
	defer mu.Unlock()
	if limit <= 0 || limit > len(ring) {
		limit = len(ring)
	}
	out := make([]Event, 0, limit)
	for i := len(ring) - 1; i >= len(ring)-limit && i >= 0; i-- {
		out = append(out, ring[i])
	}
	return out
}

// StallKick reports whether a stalled connection may be kicked: only a
// zero-first-byte stall (uploaded, nothing downloaded). A connection that
// already downloaded bytes and went idle is a normal long-lived
// Keep-Alive/HTTP2/WebSocket connection and must never be kicked.
func StallKick(up, down int64) bool {
	return up > 0 && down == 0
}

func RecordKick(k KickAudit) {
	if k.Time.IsZero() {
		k.Time = time.Now()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(kicks) >= 128 {
		kicks = append(kicks[:0], kicks[1:]...)
	}
	kicks = append(kicks, k)
	if a := nodes[key(k.Group, k.Node)]; a != nil {
		a.stalls++
		a.cooldownUntil = k.Time.Add(cooldownOn)
		a.cooldownSetAt = k.Time
		markDirty()
	}
}

// Reset clears state (tests).
func Reset() {
	mu.Lock()
	defer mu.Unlock()
	ring, kicks = ring[:0], kicks[:0]
	nodes, sites = map[string]*nodeAgg{}, map[string]siteMem{}
	exploreAt = map[string]time.Time{}
	recentPick = map[string]pickMem{}
	decisions = decisions[:0]
	decisionDedup = map[string]time.Time{}
	avoided = map[string]bool{}
	failMarks = nil
	unstableUntil = time.Time{}
	events = 0
	retries.Store(0)
	retrySuccess.Store(0)
}
