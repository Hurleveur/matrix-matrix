package connector

import (
	"testing"
	"time"
)

// A stranger sending many invitations gets perHour chats within any hour and one note about the rest; an hour on,
// invitations show again and a new flood gets a new note.
func TestInviteGate(t *testing.T) {
	var g inviteGate
	start := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	got := func(at time.Time) (bool, bool) { return g.allow(at, 3) }
	for i := range 3 {
		if show, note := got(start.Add(time.Duration(i) * time.Minute)); !show || note {
			t.Fatalf("invitation %d: show %v note %v, want shown without a note", i+1, show, note)
		}
	}
	if show, note := got(start.Add(5 * time.Minute)); show || !note {
		t.Fatalf("fourth: show %v note %v, want hidden with the note", show, note)
	}
	for i := range 100 {
		if show, note := got(start.Add(6*time.Minute + time.Duration(i)*time.Second)); show || note {
			t.Fatalf("flood %d: show %v note %v, want hidden and silent", i, show, note)
		}
	}
	// The first invitation of the hour left the window: one more shows.
	if show, _ := got(start.Add(time.Hour + time.Second)); !show {
		t.Fatal("an hour after the first, an invitation is still hidden")
	}
	if show, note := got(start.Add(time.Hour + 2*time.Second)); show || note {
		t.Fatalf("still over the limit within the note's hour: show %v note %v", show, note)
	}
	if show, note := got(start.Add(2*time.Hour + 10*time.Minute)); !show || note {
		t.Fatalf("after a quiet hour: show %v note %v", show, note)
	}
	if len(g.shown) > 3 {
		t.Fatalf("the gate keeps %d times, more than the limit", len(g.shown))
	}
}

// 0 shows none: every invitation goes to the note, which comes once.
func TestInviteGateZero(t *testing.T) {
	var g inviteGate
	now := time.Now()
	if show, note := g.allow(now, 0); show || !note {
		t.Fatalf("show %v note %v", show, note)
	}
	if show, note := g.allow(now.Add(time.Second), 0); show || note {
		t.Fatalf("second: show %v note %v", show, note)
	}
}
