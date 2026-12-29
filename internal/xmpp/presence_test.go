package xmpp

import (
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

func presenceAvailableStanza(id, nick string) string {
	return `<presence from="testroom@conference.test.example.com/` + id + `" xmlns="jabber:client">` +
		`<nick xmlns='http://jabber.org/protocol/nick'>` + nick + `</nick></presence>`
}

func presenceUnavailableStanza(id string) string {
	return `<presence from="testroom@conference.test.example.com/` + id + `" type="unavailable" xmlns="jabber:client"/>`
}

func waitPresenceEvent(t *testing.T, c *Conn) PresenceEvent {
	t.Helper()
	select {
	case ev := <-c.PresenceEvents():
		return ev
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for presence event")
		return PresenceEvent{}
	}
}

func requireNoPresenceEvent(t *testing.T, c *Conn) {
	t.Helper()
	select {
	case ev := <-c.PresenceEvents():
		t.Fatalf("unexpected presence event: %+v", ev)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestPresenceEvent_JoinedOnAvailable(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	mt.inject(presenceAvailableStanza("aaaa1111", "Alice"))

	ev := waitPresenceEvent(t, c)
	if ev.Participant != "aaaa1111" || ev.Nick != "Alice" || ev.Change != PresenceChangeJoined {
		t.Fatalf("event = %+v, want aaaa1111/Alice joined", ev)
	}
	if occs := c.Occupants(); occs["aaaa1111"] != "Alice" {
		t.Errorf("Occupants() = %#v, want aaaa1111 -> Alice", occs)
	}
}

func TestPresenceEvent_RejoinedOnNickChange(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	mt.inject(presenceAvailableStanza("aaaa1111", "Alice"))
	if ev := waitPresenceEvent(t, c); ev.Change != PresenceChangeJoined || ev.Nick != "Alice" {
		t.Fatalf("first event = %+v, want Alice joined", ev)
	}

	mt.inject(presenceAvailableStanza("aaaa1111", "Bob"))
	if ev := waitPresenceEvent(t, c); ev.Change != PresenceChangeJoined || ev.Nick != "Bob" {
		t.Fatalf("second event = %+v, want Bob joined (nick change re-emits joined)", ev)
	}
	requireNoPresenceEvent(t, c)
}

func TestPresenceEvent_LeftOnlyOnTransition(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	mt.inject(presenceAvailableStanza("aaaa1111", "Alice"))
	if ev := waitPresenceEvent(t, c); ev.Change != PresenceChangeJoined {
		t.Fatalf("event = %+v, want joined", ev)
	}

	mt.inject(presenceUnavailableStanza("aaaa1111"))
	ev := waitPresenceEvent(t, c)
	if ev.Participant != "aaaa1111" || ev.Nick != "Alice" || ev.Change != PresenceChangeLeft {
		t.Fatalf("event = %+v, want aaaa1111/Alice left with the last seen nick", ev)
	}

	// A repeated unavailable for an already-absent id must not emit left again.
	mt.inject(presenceUnavailableStanza("aaaa1111"))
	requireNoPresenceEvent(t, c)

	if occs := c.Occupants(); len(occs) != 0 {
		t.Errorf("Occupants() = %#v, want empty", occs)
	}
}

func TestPresenceEvent_SelfAndFocusExcluded(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	// newTestConn binds nick "testnick"; "focus" is the Jicofo resource.
	mt.inject(presenceAvailableStanza("focus", "Focus"))
	mt.inject(presenceAvailableStanza("testnick", "Me"))
	requireNoPresenceEvent(t, c)
	if occs := c.Occupants(); len(occs) != 0 {
		t.Errorf("Occupants() = %#v, want empty", occs)
	}

	// Sanity: a regular participant still produces an event.
	mt.inject(presenceAvailableStanza("aaaa1111", "Alice"))
	if ev := waitPresenceEvent(t, c); ev.Change != PresenceChangeJoined {
		t.Fatalf("event = %+v, want joined", ev)
	}
}

func TestPresenceEvents_DropWhenFull(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	// Presence stanzas are also fanned out to the stanzas channel; keep it
	// large so the read loop is not blocked by stanza delivery, only by the
	// presenceEvents overflow we are testing.
	c.stanzas = make(chan string, 512)
	c.debug = true
	go c.readLoop()
	defer c.Close()

	const total = 65

	old := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stderr = w
	logs := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(r)
		logs <- string(data)
	}()

	for i := 0; i < total; i++ {
		mt.inject(presenceAvailableStanza(fmt.Sprintf("p%02d", i), fmt.Sprintf("nick%02d", i)))
	}
	// The marker stanza proves the read loop kept processing after the drop.
	mt.inject(`<message from="testroom@conference.test.example.com/focus" to="testroom@conference.test.example.com/testnick" type="groupchat" xmlns="jabber:client"><body>marker</body></message>`)

	deadline := time.Now().Add(2 * time.Second)
	markerSeen := false
	for !markerSeen && time.Now().Before(deadline) {
		select {
		case s := <-c.Stanzas():
			markerSeen = strings.Contains(s, ">marker<")
		case <-time.After(100 * time.Millisecond):
		}
	}

	os.Stderr = old
	_ = w.Close()
	if !markerSeen {
		t.Fatal("read loop stopped processing stanzas while presenceEvents was full")
	}
	if captured := <-logs; !strings.Contains(captured, "dropping presence event") {
		t.Errorf("expected drop log on stderr, got: %q", captured)
	}

	// The first 64 events fit the buffer; the 65th is dropped.
	for i := 0; i < 64; i++ {
		select {
		case ev := <-c.PresenceEvents():
			if ev.Change != PresenceChangeJoined {
				t.Fatalf("event %d = %+v, want joined", i, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("timeout waiting for buffered presence event %d", i)
		}
	}
	requireNoPresenceEvent(t, c)
}

func TestPresenceEvents_Capacity(t *testing.T) {
	c := newTestConn(newMockTransport())
	if got := cap(c.PresenceEvents()); got != 64 {
		t.Errorf("presenceEvents capacity = %d, want 64", got)
	}
}
