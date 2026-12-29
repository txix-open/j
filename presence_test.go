package j

import (
	"context"
	"testing"
	"time"
)

// startPump runs pumpPresence in a goroutine and returns a channel closed
// once it has returned, so termination is observable without timing games.
func startPump(
	ctx context.Context, events <-chan PresenceEvent, sessionClosed, connClosed <-chan struct{},
	cb func(PresenceEvent),
) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		pumpPresence(ctx, events, sessionClosed, connClosed, cb)
	}()
	return done
}

func waitPumpDone(t *testing.T, done <-chan struct{}, reason string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("presence pump did not stop on %s", reason)
	}
}

func TestPump_DeliversEvents(t *testing.T) {
	events := make(chan PresenceEvent, 4)
	got := make(chan PresenceEvent, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := startPump(ctx, events, nil, nil, func(ev PresenceEvent) { got <- ev })

	events <- PresenceEvent{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeJoined}
	events <- PresenceEvent{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeLeft}

	want := []PresenceEvent{
		{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeJoined},
		{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeLeft},
	}
	for i, w := range want {
		select {
		case ev := <-got:
			if ev != w {
				t.Fatalf("event %d = %+v, want %+v", i, ev, w)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for event %d", i)
		}
	}

	cancel()
	waitPumpDone(t, done, "context cancellation")
}

func TestPump_StopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := startPump(ctx, make(chan PresenceEvent), nil, nil, func(PresenceEvent) {})

	cancel()
	waitPumpDone(t, done, "context cancellation")
}

func TestPump_StopsOnSessionClose(t *testing.T) {
	sessionClosed := make(chan struct{})
	done := startPump(context.Background(), make(chan PresenceEvent), sessionClosed, nil,
		func(PresenceEvent) {})

	close(sessionClosed)
	waitPumpDone(t, done, "session close")
}

func TestPump_StopsOnConnClose(t *testing.T) {
	connClosed := make(chan struct{})
	done := startPump(context.Background(), make(chan PresenceEvent), nil, connClosed,
		func(PresenceEvent) {})

	close(connClosed)
	waitPumpDone(t, done, "connection close")
}

func TestOnPresence_DeliversEvents(t *testing.T) {
	sess, f := newTestSession(t)

	got := make(chan PresenceEvent, 4)
	sess.OnPresence(context.Background(), func(ev PresenceEvent) { got <- ev })

	f.inject(`<presence from='testroom@conference.test.example.com/aaaa1111' xmlns='jabber:client'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>`)
	select {
	case ev := <-got:
		if ev != (PresenceEvent{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeJoined}) {
			t.Fatalf("event = %+v, want aaaa1111/Alice joined", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for joined event")
	}

	f.inject(`<presence from='testroom@conference.test.example.com/aaaa1111' type='unavailable' xmlns='jabber:client'/>`)
	select {
	case ev := <-got:
		if ev != (PresenceEvent{Participant: "aaaa1111", Nick: "Alice", Change: PresenceChangeLeft}) {
			t.Fatalf("event = %+v, want aaaa1111/Alice left", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for left event")
	}
}
