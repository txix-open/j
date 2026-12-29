package xmpp

import (
	"testing"
)

func TestInitiate_BridgeSourceAddEvent(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	// The initiate carries a participant AND the "jvb" mix-streams key —
	// the event must carry only the participant's sources.
	injectBridgeInitiate(t, c, mt, "s1",
		`{"sources":{"33cc242e":[[],[],[{"s":3622386982,"n":"33cc242e-a0","m":"m"}]],`+
			`"jvb":[[],[],[{"s":68263839,"n":"jvb-a0","m":"mixed"}]]}}`)

	ev := waitSourceEvent(t, c)
	if ev.Action != "source-add" {
		t.Fatalf("event action = %q, want source-add", ev.Action)
	}
	if _, ok := ev.Sources["jvb"]; ok {
		t.Errorf("event must not carry the jvb mix streams: %+v", ev.Sources)
	}
	if got := ev.Sources["33cc242e"]; len(got) != 1 || got[0].SSRC != 3622386982 {
		t.Errorf("event sources = %+v", ev.Sources)
	}
	if got := c.Sources()["33cc242e"]; len(got) != 1 {
		t.Errorf("Sources()[33cc242e] = %+v, want 1 source", got)
	}
}

func TestInitiate_BridgeSwitchReEmitsSourceAdd(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	injectBridgeInitiate(t, c, mt, "s1",
		`{"sources":{"33cc242e":[[],[],[{"s":3622386982,"n":"33cc242e-a0","m":"m1"}]]}}`)
	ev := waitSourceEvent(t, c)
	if ev.Action != "source-add" || len(ev.Sources["33cc242e"]) != 1 {
		t.Fatalf("first event = %+v, want source-add with 33cc242e", ev)
	}

	// Bridge switch: the new initiate re-emits its own sources.
	injectBridgeInitiate(t, c, mt, "s2",
		`{"sources":{"bbbb2222":[[],[],[{"s":42,"n":"bbbb2222-v0","m":"m2"}]]}}`)
	ev = waitSourceEvent(t, c)
	if ev.Action != "source-add" || len(ev.Sources["bbbb2222"]) != 1 {
		t.Fatalf("switch event = %+v, want source-add with bbbb2222", ev)
	}

	// The new sid is the current bridge sid: a source-add for s2 is
	// accepted, a stale s1 stanza is ignored.
	mt.inject(sourceAddStanza("sa_sw2", "s2",
		`{"sources":{"dddd4444":[[],[],[{"s":99,"n":"dddd4444-a0","m":"m3"}]]}}`))
	ev = waitSourceEvent(t, c)
	if ev.Action != "source-add" || len(ev.Sources["dddd4444"]) != 1 {
		t.Fatalf("post-switch event = %+v, want source-add with dddd4444", ev)
	}
	mt.inject(sourceAddStanza("sa_sw1", "s1",
		`{"sources":{"eeee5555":[[],[],[{"s":100,"n":"eeee5555-a0","m":"m4"}]]}}`))
	requireNoSourceEvent(t, c)
}

func TestInitiate_P2PSessionInitiateNoEvent(t *testing.T) {
	mt := newMockTransport()
	c := newTestConn(mt)
	go c.readLoop()
	defer c.Close()

	// A P2P session-initiate from another participant carries no
	// bridge-session marker and must neither emit events nor touch sources.
	mt.inject(`<iq from="testroom@conference.test.example.com/bbbb2222" id="p2p_1" type="set" xmlns="jabber:client"><jingle xmlns="urn:xmpp:jingle:1" action="session-initiate" sid="p2p-sid"><json-message xmlns='http://jitsi.org/jitmeet'>{"sources":{"cccc3333":[[],[],[{"s":7,"n":"cccc3333-a0","m":"m"}]]}}</json-message></jingle></iq>`)

	requireNoSourceEvent(t, c)
	if got := c.Sources(); len(got) != 0 {
		t.Errorf("Sources() = %#v, want empty (P2P initiate must not touch sources)", got)
	}
	requireAcked(t, mt, "p2p_1")
}

func TestSourceEvents_Capacity(t *testing.T) {
	c := newTestConn(newMockTransport())
	if got := cap(c.SourceEvents()); got != 64 {
		t.Errorf("sourceEvents capacity = %d, want 64", got)
	}
}
