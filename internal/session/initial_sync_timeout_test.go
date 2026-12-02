package session

import (
	"testing"
	"time"
)

// Only one peer has delivered its first 0x09 after a long lobby. Starting the
// ack stream must not immediately reap the other seven peers (issue #1).
func TestSessionSyncTimeoutAfterLongLobby(t *testing.T) {
	start := time.Now()
	now := start
	s := NewSession(1)
	s.Ack.now = func() time.Time { return now }
	for slot := byte(1); slot <= 8; slot++ {
		p := NewPeer(slot, &mockConn{})
		p.LastSeen = start.Add(-190 * time.Second)
		s.AddPeer(p)
	}
	if !s.QueueGameData(1, chunk([]byte{0xaa})) {
		t.Fatal("first game-data upload was rejected")
	}
	if ack, _ := s.PopAckTick(); ack == nil {
		t.Fatal("first upload did not produce an ack")
	}
	s.Tick()
	for _, p := range s.GetPeers() {
		if _, reason, ok := p.CloseDeadline(); ok {
			t.Fatalf("peer %d scheduled to close on the first tick: %s", p.ID, reason)
		}
	}
	if got := s.SyncTimedOutPeers(start.Add(60 * time.Second)); len(got) != 0 {
		t.Fatalf("timed out at the exact 60 s boundary: %v", got)
	}

	// A subsequent upload gets its own window, while the seven silent peers
	// still expire relative to the first game-data upload.
	now = start.Add(30 * time.Second)
	s.QueueGameData(1, chunk([]byte{0xbb}))
	s.PopAckTick()
	got := s.SyncTimedOutPeers(start.Add(61 * time.Second))
	if len(got) != 7 {
		t.Fatalf("timed-out peers at +61 s = %v, want [2 3 4 5 6 7 8]", got)
	}
	for i, slot := range got {
		if want := byte(i + 2); slot != want {
			t.Fatalf("timed-out peers at +61 s = %v, slot %d should be %d", got, i, want)
		}
	}
	if got := s.SyncTimedOutPeers(start.Add(90 * time.Second)); len(got) != 7 {
		t.Fatalf("peer 1 must retain its full window through +90 s: %v", got)
	}
	if got := s.SyncTimedOutPeers(start.Add(91 * time.Second)); len(got) != 8 {
		t.Fatalf("timed-out peers at +91 s = %v, want all eight", got)
	}
}

// DropPeer clears a slot's last-sync stamp. A replacement peer must receive the
// session's timeout window from its own LastSeen, not inherit the old deadline.
func TestSessionSyncTimeoutReusedSlotGetsFullWindow(t *testing.T) {
	start := time.Now()
	now := start.Add(-190 * time.Second)
	s := NewSession(1)
	s.Ack.now = func() time.Time { return now }
	s.AddPeer(NewPeer(1, &mockConn{}))
	s.AddPeer(NewPeer(2, &mockConn{}))
	s.QueueChecksumEntries(2, nil) // stamps lastSync without starting the stream
	s.RemovePeer(2)
	s.AddPeer(NewPeer(2, &mockConn{}))
	if _, ok := s.Ack.LastSync(2); ok {
		t.Fatal("slot reuse retained the old sync stamp")
	}
	now = start
	s.QueueGameData(1, chunk([]byte{0xaa}))
	s.PopAckTick()
	s.Tick()
	if _, reason, ok := s.GetPeer(2).CloseDeadline(); ok {
		t.Fatalf("reused slot immediately scheduled to close: %s", reason)
	}
	if got := s.SyncTimedOutPeers(start.Add(60 * time.Second)); len(got) != 0 {
		t.Fatalf("reused slot timed out before its full window: %v", got)
	}
	if got := s.SyncTimedOutPeers(start.Add(61 * time.Second)); len(got) != 2 {
		t.Fatalf("timed-out peers at +61 s = %v, want [1 2]", got)
	}
}

// A complete checksum starts the ack stream, but not the sync-timeout window.
// The window starts with the first game-data upload, so a lobby 0x17 cannot
// reap peers before the match starts; a later 0x09 gives silent peers their
// full timeout from that point.
func TestSessionSyncTimeoutWaitsForFirstGameData(t *testing.T) {
	start := time.Now()
	now := start
	s := NewSession(1)
	s.Ack.now = func() time.Time { return now }
	for slot := byte(1); slot <= 8; slot++ {
		p := NewPeer(slot, &mockConn{})
		p.LastSeen = start.Add(-190 * time.Second)
		s.AddPeer(p)
	}
	s.QueueChecksumEntries(1, nil)
	if s.Ack.Started() {
		t.Fatal("empty checksum upload started the ack stream")
	}
	s.QueueChecksumEntries(1, record(1, 1))
	if ack, _ := s.PopAckTick(); ack == nil {
		t.Fatal("complete checksum did not start the ack stream")
	}
	s.Tick()
	for _, p := range s.GetPeers() {
		if _, reason, ok := p.CloseDeadline(); ok {
			t.Fatalf("peer %d scheduled to close on the checksum's first tick: %s", p.ID, reason)
		}
	}
	// No game data yet: the checksum must not start the timeout window.
	for _, at := range []time.Duration{61 * time.Second, 10 * time.Minute} {
		if got := s.SyncTimedOutPeers(start.Add(at)); len(got) != 0 {
			t.Fatalf("checksum-only session at +%s timed out: %v", at, got)
		}
	}

	// The first 0x09 starts the window at +30 s.
	now = start.Add(30 * time.Second)
	s.QueueGameData(1, chunk([]byte{0xaa}))
	s.PopAckTick()
	if got := s.SyncTimedOutPeers(start.Add(90 * time.Second)); len(got) != 0 {
		t.Fatalf("timed out at the exact 60 s mark after the first game data: %v", got)
	}
	if got := s.SyncTimedOutPeers(start.Add(91 * time.Second)); len(got) != 8 {
		t.Fatalf("timed-out peers at +91 s = %v, want all eight", got)
	}

	// A later upload from peer 2 gets its own window; the silent peers stay
	// anchored to the first game data.
	now = start.Add(50 * time.Second)
	s.QueueGameData(2, chunk([]byte{0xbb}))
	s.PopAckTick()
	got := s.SyncTimedOutPeers(start.Add(91 * time.Second))
	if len(got) != 7 || got[0] != 1 {
		t.Fatalf("timed-out peers at +91 s after peer 2's upload = %v, want [1 3 4 5 6 7 8]", got)
	}
	if got := s.SyncTimedOutPeers(start.Add(111 * time.Second)); len(got) != 8 {
		t.Fatalf("timed-out peers at +111 s = %v, want all eight", got)
	}
}
