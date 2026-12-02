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
	// still expire relative to the first session upload.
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

// DropPeer retains a slot's last-sync stamp. A replacement peer must receive
// the session's initial window even when that stamp is older than LastSeen.
func TestSessionSyncTimeoutClampsRetainedSlotStamp(t *testing.T) {
	start := time.Now()
	now := start.Add(-190 * time.Second)
	s := NewSession(1)
	s.Ack.now = func() time.Time { return now }
	s.AddPeer(NewPeer(1, &mockConn{}))
	s.AddPeer(NewPeer(2, &mockConn{}))
	s.QueueChecksumEntries(2, nil) // stamps lastSync without starting the stream
	s.RemovePeer(2)
	s.AddPeer(NewPeer(2, &mockConn{}))
	if last, ok := s.Ack.LastSync(2); !ok || !last.Equal(now) {
		t.Fatal("slot reuse did not retain the old sync stamp")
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

// A complete checksum starts the ack stream too. The anchor is the first
// upload, not necessarily the first 0x09: a later game-data upload refreshes
// only its sender and does not restart the session's timeout window.
func TestSessionSyncTimeoutChecksumStartsWindow(t *testing.T) {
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
	if got := s.SyncTimedOutPeers(start.Add(61 * time.Second)); len(got) != 8 {
		t.Fatalf("checksum-only session at +61 s = %v, want all eight peers", got)
	}
	now = start.Add(30 * time.Second)
	s.QueueGameData(1, chunk([]byte{0xaa}))
	s.PopAckTick()
	if got := s.SyncTimedOutPeers(start.Add(61 * time.Second)); len(got) != 7 || got[0] != 2 {
		t.Fatalf("first game data must not restart the checksum window: %v", got)
	}
}
