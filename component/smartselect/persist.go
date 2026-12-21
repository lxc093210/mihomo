package smartselect

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/constant"
)

// Lightweight state persistence so a restart (OpenClash / router reboot)
// does not cold-start selection from zero. Only aggregates are stored
// (node samples/peak/cooldown, site memory), never the raw event ring or
// kick audit, keeping the file at tens of KB. Writes are dirty-flagged and
// flushed at most every 5 minutes via tmp+rename to spare flash.

const (
	persistSampleCap = 32 // firstByte samples persisted per node
	stateFileName    = "smartselect_state.json"
	nodeMaxAge       = 24 * time.Hour
	siteMaxAge       = 6 * time.Hour
	flushInterval    = 5 * time.Minute
	stateVersion     = 1
)

var (
	persistOn    atomic.Bool
	dirty        atomic.Bool
	loadOnce     sync.Once
	flusherOnce  sync.Once
	pathOverride atomic.Value // string; tests inject t.TempDir() path
)

func init() { persistOn.Store(true) }

// SetPersistEnabled toggles persistence (default on).
func SetPersistEnabled(on bool) { persistOn.Store(on) }

// SetPersistPath overrides the state file path (empty restores default).
func SetPersistPath(p string) { pathOverride.Store(p) }

func statePath() string {
	if v, ok := pathOverride.Load().(string); ok && v != "" {
		return v
	}
	return constant.Path.Resolve(stateFileName)
}

type persistedNode struct {
	Group        string    `json:"group"`
	Node         string    `json:"node"`
	FirstByte    []float64 `json:"firstByte,omitempty"`
	Burst        []float64 `json:"burst,omitempty"`
	PeakDownMbps float64   `json:"peakDownMbps,omitempty"`
	PeakAt       time.Time `json:"peakAt,omitempty"`
	Successes    int64     `json:"successes,omitempty"`
	Connections  float64   `json:"connections,omitempty"`
	Failures     float64   `json:"failures,omitempty"`
	LastSeen     time.Time `json:"lastSeen"`
	// s: same-site first-byte samples, capped on flush (<=8 sites,
	// <=8 samples each, only sites with >=3) so restart does not
	// strand same-site comparison with no peer samples.
	SiteFirst     map[string][]float64 `json:"siteFirst,omitempty"`
	CooldownUntil time.Time            `json:"cooldownUntil,omitempty"`
	ConsecFails   int64                `json:"consecFails,omitempty"`
}

type persistedSite struct {
	Group string    `json:"group"`
	Key   string    `json:"key"`
	Node  string    `json:"node"`
	Score float64   `json:"score"`
	At    time.Time `json:"at"`
}

type persistedState struct {
	Version int             `json:"version"`
	Nodes   []persistedNode `json:"nodes,omitempty"`
	Sites   []persistedSite `json:"sites,omitempty"`
}

// markDirty flags state for the next periodic flush. Caller may hold mu.
func markDirty() {
	if persistOn.Load() {
		dirty.Store(true)
	}
}

// maybeLoadAndStart is called from Configure: load once when enabled and
// start the periodic flusher once.
func maybeLoadAndStart() {
	if !persistOn.Load() {
		return
	}
	loadOnce.Do(loadState)
	flusherOnce.Do(func() {
		go func() {
			t := time.NewTicker(flushInterval)
			defer t.Stop()
			for range t.C {
				if dirty.Load() {
					_ = Flush()
				}
			}
		}()
	})
}

// loadState reads the state file, silently ignoring missing/corrupt files
// so persistence can never block kernel startup. Expired entries (nodes
// inactive >24h, sites >6h, elapsed cooldowns) are dropped.
func loadState() {
	if !persistOn.Load() {
		return
	}
	data, err := os.ReadFile(statePath())
	if err != nil {
		return
	}
	var st persistedState
	if json.Unmarshal(data, &st) != nil {
		return
	}
	now := time.Now()
	mu.Lock()
	defer mu.Unlock()
	for _, pn := range st.Nodes {
		if pn.Group == "" || pn.Node == "" || pn.LastSeen.IsZero() ||
			now.Sub(pn.LastSeen) > nodeMaxAge {
			continue
		}
		k := key(pn.Group, pn.Node)
		if _, exists := nodes[k]; exists {
			continue // never overwrite live state
		}
		fb := pn.FirstByte
		if len(fb) > persistSampleCap {
			fb = fb[len(fb)-persistSampleCap:]
		}
		// o: drop dirty burst samples beyond the sampling window
		// (idle long connections recorded before the cap existed).
		bu := make([]float64, 0, len(pn.Burst))
		for _, v := range pn.Burst {
			if v > 0 && v <= BurstWindowMs {
				bu = append(bu, v)
			}
		}
		if len(bu) > persistSampleCap {
			bu = bu[len(bu)-persistSampleCap:]
		}
		a := &nodeAgg{
			group: pn.Group, node: pn.Node,
			firstByte:    append([]float64(nil), fb...),
			burst:        append([]float64(nil), bu...),
			peakDownMbps: pn.PeakDownMbps, peakAt: pn.PeakAt,
			successes: pn.Successes, lastSeen: pn.LastSeen,
			connections: pn.Connections, failures: pn.Failures,
			lastDecay: pn.LastSeen,
		}
		for sk, samples := range pn.SiteFirst {
			if len(samples) < siteMinSamples {
				continue
			}
			if len(samples) > siteSampleCap {
				samples = samples[len(samples)-siteSampleCap:]
			}
			a.addSiteSampleLocked(sk, 0, pn.LastSeen) // create entry
			a.siteFirst[sk].samples = append([]float64(nil), samples...)
		}
		a.decayLocked(now) // idle time since lastSeen decays stale counters
		if now.Before(pn.CooldownUntil) {
			a.cooldownUntil = pn.CooldownUntil
			a.cooldownSetAt = now // r: restored cooldown; only post-restart dials lift it
			a.consecFails = pn.ConsecFails
		}
		nodes[k] = a
	}
	for _, ps := range st.Sites {
		if ps.Group == "" || ps.Key == "" || ps.Node == "" ||
			ps.At.IsZero() || now.Sub(ps.At) > siteMaxAge {
			continue
		}
		mk := siteMapKey(ps.Group, ps.Key)
		if _, exists := sites[mk]; !exists {
			sites[mk] = siteMem{node: ps.Node, score: ps.Score, at: ps.At}
		}
	}
	pruneSitesLocked(now)
	pruneNodesLocked(now)
}

// pruneNodesLocked evicts least-recently-seen aggregates beyond nodeCap
// and caps in-memory samples. Caller holds mu.
func pruneNodesLocked(now time.Time) {
	for _, a := range nodes {
		if len(a.firstByte) > sampleCap {
			a.firstByte = a.firstByte[len(a.firstByte)-sampleCap:]
		}
		if len(a.throughput) > sampleCap {
			a.throughput = a.throughput[len(a.throughput)-sampleCap:]
		}
		if len(a.burst) > sampleCap {
			a.burst = a.burst[len(a.burst)-sampleCap:]
		}
	}
	if len(nodes) <= nodeCap {
		return
	}
	type kv struct {
		k string
		t time.Time
	}
	all := make([]kv, 0, len(nodes))
	for k, a := range nodes {
		all = append(all, kv{k, a.lastSeen})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].t.Before(all[j].t) })
	for _, e := range all[:len(all)-nodeCap] {
		delete(nodes, e.k)
	}
}

// Flush atomically writes current aggregates to the state file
// (tmp + rename). Safe to call from tests or graceful shutdown.
func Flush() error {
	if !persistOn.Load() {
		return nil
	}
	dirty.Store(false)
	now := time.Now()
	st := persistedState{Version: stateVersion}
	mu.Lock()
	pruneSitesLocked(now)
	pruneNodesLocked(now)
	for _, a := range nodes {
		if a.lastSeen.IsZero() || now.Sub(a.lastSeen) > nodeMaxAge {
			continue
		}
		a.decayLocked(now)
		fb := a.firstByte
		if len(fb) > persistSampleCap {
			fb = fb[len(fb)-persistSampleCap:]
		}
		bu := a.burst
		if len(bu) > persistSampleCap {
			bu = bu[len(bu)-persistSampleCap:]
		}
		pn := persistedNode{
			Group: a.group, Node: a.node,
			FirstByte:    append([]float64(nil), fb...),
			Burst:        append([]float64(nil), bu...),
			PeakDownMbps: a.peakDownMbps, PeakAt: a.peakAt,
			Successes: a.successes, LastSeen: a.lastSeen,
			Connections: a.connections, Failures: a.failures,
		}
		if len(a.siteFirst) > 0 {
			type kv struct {
				k  string
				ss *siteSamples
			}
			all := make([]kv, 0, len(a.siteFirst))
			for k, ss := range a.siteFirst {
				if len(ss.samples) >= siteMinSamples && now.Sub(ss.at) <= siteMaxAge {
					all = append(all, kv{k, ss})
				}
			}
			sort.Slice(all, func(i, j int) bool { return all[i].ss.at.After(all[j].ss.at) })
			if len(all) > 8 {
				all = all[:8]
			}
			if len(all) > 0 {
				pn.SiteFirst = map[string][]float64{}
				for _, e := range all {
					samples := e.ss.samples
					if len(samples) > 8 {
						samples = samples[len(samples)-8:]
					}
					pn.SiteFirst[e.k] = append([]float64(nil), samples...)
				}
			}
		}
		if now.Before(a.cooldownUntil) {
			pn.CooldownUntil = a.cooldownUntil
			pn.ConsecFails = a.consecFails
		}
		st.Nodes = append(st.Nodes, pn)
	}
	for mk, s := range sites {
		if now.Sub(s.at) > siteMaxAge {
			continue
		}
		group, sk, ok := strings.Cut(mk, "\x00")
		if !ok {
			continue
		}
		st.Sites = append(st.Sites, persistedSite{
			Group: group, Key: sk, Node: s.node, Score: s.score, At: s.at,
		})
	}
	mu.Unlock()

	data, err := json.Marshal(st)
	if err != nil {
		dirty.Store(true)
		return err
	}
	path := statePath()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		dirty.Store(true)
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		dirty.Store(true)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		dirty.Store(true)
		return err
	}
	return nil
}

// resetPersistForTest re-arms load-once and clears dirty (tests only).
func resetPersistForTest() {
	loadOnce = sync.Once{}
	dirty.Store(false)
}
