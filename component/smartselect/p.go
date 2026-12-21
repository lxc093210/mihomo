package smartselect

import (
	"sort"
	"time"
)

// ---- p: Smart Decisions log, network-quality gate, temporary avoidance ----
//
// All three are memory-only (no disk writes, flash-friendly) and fully
// generic: no node/region/protocol special-casing.

const (
	decisionCap = 256

	ReasonSlowPinRelease = "slow_pin_release"
	ReasonFasterPeer     = "faster_peer"
	ReasonExplore        = "explore"
	ReasonFailCooldown   = "fail_cooldown"
	ReasonRetrySwitch    = "retry_switch"
	ReasonAvoid          = "avoid"
	ReasonNetUnstable    = "net_unstable"

	// Network-quality gate: >=3 distinct nodes failing entry dials
	// (remote-target errors excluded by caller classification) within
	// 10s across any groups means the local link is flapping, not that
	// three good nodes died at once. Freeze learning for 30s.
	unstableWindow    = 10 * time.Second
	unstableThreshold = 3
	unstableFreeze    = 30 * time.Second
)

// Decision is one key selection/state decision, newest-first via API.
type Decision struct {
	Time   time.Time `json:"time"`
	Group  string    `json:"group"`
	Site   string    `json:"site,omitempty"`
	From   string    `json:"from,omitempty"`
	To     string    `json:"to,omitempty"`
	Reason string    `json:"reason"`
}

type failMark struct {
	at time.Time
	k  string // group\x00node
}

var (
	decisions     = make([]Decision, 0, decisionCap)
	decisionDedup = map[string]time.Time{} // reason\x00group\x00from\x00to -> last logged
	avoided       = map[string]bool{}      // group\x00node; group "" = global
	failMarks     []failMark
	unstableUntil time.Time
)

// logDecisionLocked appends to the ring. Caller holds mu.
func logDecisionLocked(d Decision) {
	if d.Time.IsZero() {
		d.Time = time.Now()
	}
	// Selection-time decisions (faster_peer) can fire per connection and
	// interleave across sites, so dedup by (reason,group,from,to) with a
	// timestamp map (site not part of the key), 15s window (q).
	// r: faster_peer fires across many group/node pairs and still filled
	// 96/100 ring slots at 15s; widen its window to 60s so rarer
	// slow-pin/cooldown/retry decisions survive in the ring longer.
	window := 15 * time.Second
	if d.Reason == ReasonFasterPeer {
		window = 60 * time.Second
	}
	dk := d.Reason + "\x00" + d.Group + "\x00" + d.From + "\x00" + d.To
	if last, ok := decisionDedup[dk]; ok && d.Time.Sub(last) < window {
		return
	}
	if len(decisionDedup) > 512 {
		for k, at := range decisionDedup {
			if d.Time.Sub(at) >= 60*time.Second {
				delete(decisionDedup, k)
			}
		}
	}
	decisionDedup[dk] = d.Time
	if len(decisions) >= decisionCap {
		decisions = append(decisions[:0], decisions[1:]...)
	}
	decisions = append(decisions, d)
}

// Decisions returns the newest decisions first (limit<=0 = all kept).
func Decisions(limit int) []Decision {
	mu.Lock()
	defer mu.Unlock()
	if limit <= 0 || limit > len(decisions) {
		limit = len(decisions)
	}
	out := make([]Decision, 0, limit)
	for i := len(decisions) - 1; i >= len(decisions)-limit && i >= 0; i-- {
		out = append(out, decisions[i])
	}
	return out
}

// ---- network-quality gate ----

// unstableLocked reports whether learning is frozen at now. Caller holds mu.
func unstableLocked(now time.Time) bool {
	return now.Before(unstableUntil)
}

// NetworkUnstable reports whether the gate is currently freezing learning.
func NetworkUnstable() bool {
	mu.Lock()
	defer mu.Unlock()
	return unstableLocked(time.Now())
}

// noteEntryFailureLocked records one entry-dial failure (already
// classified as a real node/entry failure, remote-target excluded) and
// reports whether learning is frozen for this failure: either the gate
// was already active, or this failure is the one that trips it
// (>=3 distinct nodes in the window). Caller holds mu.
func noteEntryFailureLocked(group, node string, now time.Time) bool {
	if unstableLocked(now) {
		return true
	}
	cut := now.Add(-unstableWindow)
	kept := failMarks[:0]
	distinct := map[string]bool{}
	for _, m := range failMarks {
		if m.at.After(cut) {
			kept = append(kept, m)
			distinct[m.k] = true
		}
	}
	failMarks = kept
	// s: distinct by node only: the same dead node failing in 3
	// groups is one dead node, not a local-link flap.
	k := node
	if !distinct[k] {
		failMarks = append(failMarks, failMark{at: now, k: k})
		distinct[k] = true
	}
	if len(distinct) >= unstableThreshold {
		unstableUntil = now.Add(unstableFreeze)
		failMarks = failMarks[:0]
		logDecisionLocked(Decision{Time: now, Group: group, From: node, Reason: ReasonNetUnstable})
		return true
	}
	return false
}

// clearUnstableLocked ends the freeze (any successful connection, or
// expiry handled by unstableLocked). Caller holds mu.
func clearUnstableLocked() {
	unstableUntil = time.Time{}
	failMarks = failMarks[:0]
}

// NoteDialSuccess is called on any successful dial: the local link is
// demonstrably working, so end any unstable freeze immediately.
func NoteDialSuccess() {
	if !enabled.Load() {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if !unstableUntil.IsZero() || len(failMarks) > 0 {
		clearUnstableLocked()
	}
}

// ---- temporary avoidance ----

// AvoidEntry is one avoidance rule; empty Group means global.
type AvoidEntry struct {
	Group string `json:"group"`
	Node  string `json:"node"`
}

func avoidKey(group, node string) string { return group + "\x00" + node }

// avoidedLocked reports whether node is avoided in group (or globally).
// Caller holds mu.
func avoidedLocked(group, node string) bool {
	return avoided[avoidKey(group, node)] || avoided[avoidKey("", node)]
}

// IsAvoided reports whether node is temporarily avoided in group.
func IsAvoided(group, node string) bool {
	if !enabled.Load() {
		return false
	}
	mu.Lock()
	defer mu.Unlock()
	return avoidedLocked(group, node)
}

// AddAvoid adds an avoidance rule (group "" = global). Memory only.
func AddAvoid(group, node string) {
	if node == "" {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	avoided[avoidKey(group, node)] = true
	logDecisionLocked(Decision{Group: group, From: node, Reason: ReasonAvoid})
}

// RemoveAvoid removes one rule; both empty clears all rules.
func RemoveAvoid(group, node string) {
	mu.Lock()
	defer mu.Unlock()
	if group == "" && node == "" {
		avoided = map[string]bool{}
		logDecisionLocked(Decision{Reason: ReasonAvoid})
		return
	}
	delete(avoided, avoidKey(group, node))
	logDecisionLocked(Decision{Group: group, To: node, Reason: ReasonAvoid})
}

// AvoidList returns current rules sorted by group, node.
func AvoidList() []AvoidEntry {
	mu.Lock()
	defer mu.Unlock()
	out := make([]AvoidEntry, 0, len(avoided))
	for k := range avoided {
		for i := 0; i < len(k); i++ {
			if k[i] == 0 {
				out = append(out, AvoidEntry{Group: k[:i], Node: k[i+1:]})
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		return out[i].Node < out[j].Node
	})
	return out
}
