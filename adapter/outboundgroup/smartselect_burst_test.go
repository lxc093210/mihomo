package outboundgroup

import (
	"github.com/metacubex/mihomo/common/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartselect"
)

// o: burst observer abandons sampling after the window so idle long
// connections peel the wrapper (splice) and never stamp a huge burstMs.
func TestBurstConnWindowAbandon(t *testing.T) {
	// slow trickle: start 20s ago, small read -> sentinel -1, replaceable
	var ms atomic.Int64
	c := &burstConn{start: time.Now().Add(-20 * time.Second), burstMs: &ms}
	c.observe(1024)
	if ms.Load() != -1 {
		t.Fatalf("burstMs=%d want -1 sentinel", ms.Load())
	}
	if !c.ReaderReplaceable() || c.ReaderPossiblyReplaceable() {
		t.Fatal("wrapper not peelable after abandon")
	}
	// crossing after window also abandoned, not stamped huge
	var ms2 atomic.Int64
	c2 := &burstConn{start: time.Now().Add(-20 * time.Second), burstMs: &ms2}
	c2.observe(smartselect.BurstBytes)
	if ms2.Load() != -1 {
		t.Fatalf("late crossing burstMs=%d want -1", ms2.Load())
	}
	// normal fast burst stamped within window
	var ms3 atomic.Int64
	c3 := &burstConn{start: time.Now(), burstMs: &ms3}
	c3.observe(smartselect.BurstBytes)
	if ms3.Load() < 0 || ms3.Load() > smartselect.BurstWindowMs {
		t.Fatalf("normal burstMs=%d out of window", ms3.Load())
	}
	if !c3.ReaderReplaceable() {
		t.Fatal("wrapper not peelable after stamp")
	}
	// packet conn same behaviour
	var ms4 atomic.Int64
	pc := &burstPacketConn{start: time.Now().Add(-20 * time.Second), burstMs: &ms4}
	pc.observe(1024)
	if ms4.Load() != -1 || !pc.ReaderReplaceable() {
		t.Fatalf("packet burstMs=%d replaceable=%v want -1/true", ms4.Load(), pc.ReaderReplaceable())
	}
}
