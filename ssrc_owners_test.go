package j

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/txix-open/j/internal/jingle"
)

func startSSRCPump(
	ctx context.Context, events <-chan jingle.SourceEvent, sessionClosed, connClosed <-chan struct{},
	cb func(SSRCEvent),
) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		pumpSSRCOwners(ctx, events, sessionClosed, connClosed, cb)
	}()
	return done
}

func collectSSRCEvents(t *testing.T, got <-chan SSRCEvent, n int) []SSRCEvent {
	t.Helper()
	out := make([]SSRCEvent, 0, n)
	for i := 0; i < n; i++ {
		select {
		case ev := <-got:
			out = append(out, ev)
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for SSRC event %d of %d", i, n)
		}
	}
	return out
}

func TestPumpSSRCOwners_DeliversPerSourceEvents(t *testing.T) {
	events := make(chan jingle.SourceEvent, 4)
	got := make(chan SSRCEvent, 8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := startSSRCPump(ctx, events, nil, nil, func(ev SSRCEvent) { got <- ev })

	// source-add fans out one added event per source, in list order.
	events <- jingle.SourceEvent{Action: "source-add", Sources: map[string][]jingle.SourceInfo{
		"aaaa1111": {
			{SSRC: 111, Name: "aaaa1111-a0", Kind: "audio"},
			{SSRC: 222, Name: "aaaa1111-v0", Kind: "video"},
		},
	}}
	wantAdd := []SSRCEvent{
		{SSRC: webrtc.SSRC(111), Owner: "aaaa1111", Change: SSRCChangeAdded},
		{SSRC: webrtc.SSRC(222), Owner: "aaaa1111", Change: SSRCChangeAdded},
	}
	if gotEvents := collectSSRCEvents(t, got, 2); !equalSSRCEvents(gotEvents, wantAdd) {
		t.Fatalf("add events = %+v, want %+v", gotEvents, wantAdd)
	}

	// source-remove fans out one removed event per source.
	events <- jingle.SourceEvent{Action: "source-remove", Sources: map[string][]jingle.SourceInfo{
		"bbbb2222": {{SSRC: 333, Name: "bbbb2222-v0", Kind: "video"}},
	}}
	wantRemove := []SSRCEvent{
		{SSRC: webrtc.SSRC(333), Owner: "bbbb2222", Change: SSRCChangeRemoved},
	}
	if gotEvents := collectSSRCEvents(t, got, 1); !equalSSRCEvents(gotEvents, wantRemove) {
		t.Fatalf("remove events = %+v, want %+v", gotEvents, wantRemove)
	}

	// One stanza with several endpoints delivers every source; the order
	// across endpoints is not contractual.
	events <- jingle.SourceEvent{Action: "source-add", Sources: map[string][]jingle.SourceInfo{
		"cccc3333": {{SSRC: 444}},
		"dddd4444": {{SSRC: 555}},
	}}
	gotEvents := collectSSRCEvents(t, got, 2)
	sortSSRCEvents(gotEvents)
	wantMulti := []SSRCEvent{
		{SSRC: webrtc.SSRC(444), Owner: "cccc3333", Change: SSRCChangeAdded},
		{SSRC: webrtc.SSRC(555), Owner: "dddd4444", Change: SSRCChangeAdded},
	}
	if !equalSSRCEvents(gotEvents, wantMulti) {
		t.Fatalf("multi-endpoint events = %+v, want %+v (as a set)", gotEvents, wantMulti)
	}

	cancel()
	waitPumpDone(t, done, "context cancellation")
}

func TestPumpSSRCOwners_StopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := startSSRCPump(ctx, make(chan jingle.SourceEvent), nil, nil, func(SSRCEvent) {})

	cancel()
	waitPumpDone(t, done, "context cancellation")
}

func TestPumpSSRCOwners_StopsOnSessionClose(t *testing.T) {
	sessionClosed := make(chan struct{})
	done := startSSRCPump(context.Background(), make(chan jingle.SourceEvent), sessionClosed, nil,
		func(SSRCEvent) {})

	close(sessionClosed)
	waitPumpDone(t, done, "session close")
}

func TestPumpSSRCOwners_StopsOnConnClose(t *testing.T) {
	connClosed := make(chan struct{})
	done := startSSRCPump(context.Background(), make(chan jingle.SourceEvent), nil, connClosed,
		func(SSRCEvent) {})

	close(connClosed)
	waitPumpDone(t, done, "connection close")
}

func TestOnSSRCOwners_DeliversEvents(t *testing.T) {
	sess, f := newTestSession(t)

	got := make(chan SSRCEvent, 4)
	sess.OnSSRCOwners(context.Background(), func(ev SSRCEvent) { got <- ev })

	// The bridge session-initiate registers sid s1 as the current bridge;
	// the read loop processes stanzas in order, so s1 is current by the
	// time the source-add below is handled.
	f.inject(`<iq from="testroom@conference.test.example.com/focus" id="si_s1" type="set" xmlns="jabber:client"><jingle xmlns="urn:xmpp:jingle:1" action="session-initiate" sid="s1"><bridge-session xmlns="http://jitsi.org/protocol/focus"/></jingle></iq>`)
	f.inject(`<iq from="testroom@conference.test.example.com/focus" id="sa_1" type="set" xmlns="jabber:client"><jingle xmlns="urn:xmpp:jingle:1" action="source-add" sid="s1"><json-message xmlns='http://jitsi.org/jitmeet'>{"sources":{"aaaa1111":[[],[],[{"s":3622386982,"n":"aaaa1111-a0","m":"m"}]]}}</json-message></jingle></iq>`)

	want := SSRCEvent{SSRC: webrtc.SSRC(3622386982), Owner: "aaaa1111", Change: SSRCChangeAdded}
	select {
	case ev := <-got:
		if ev != want {
			t.Fatalf("event = %+v, want %+v", ev, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for event %+v", want)
	}
}

func equalSSRCEvents(a, b []SSRCEvent) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortSSRCEvents(in []SSRCEvent) {
	sort.Slice(in, func(i, k int) bool { return in[i].SSRC < in[k].SSRC })
}
