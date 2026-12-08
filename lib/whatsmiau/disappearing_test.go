package whatsmiau

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/interfaces"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const day = uint32(86400)

var (
	timerGroup   = types.NewJID("120363000000000001", types.GroupServer)
	otherGroup   = types.NewJID("120363000000000003", types.GroupServer)
	timerUser    = types.NewJID("5511999999999", types.DefaultUserServer)
	timerChannel = types.NewJID("120363000000000002", types.NewsletterServer)
)

type fakeChat struct {
	timer   uint32
	err     error
	lookups int

	sent   []*waE2E.Message
	sentTo []types.JID
	extras int
}

func (f *fakeChat) GetGroupInfo(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
	f.lookups++
	if f.err != nil {
		return nil, f.err
	}
	return &types.GroupInfo{
		JID:            jid,
		GroupEphemeral: types.GroupEphemeral{IsEphemeral: f.timer > 0, DisappearingTimer: f.timer},
	}, nil
}

func (f *fakeChat) SendMessage(_ context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	f.sent = append(f.sent, message)
	f.sentTo = append(f.sentTo, to)
	f.extras += len(extra)
	return whatsmeow.SendResponse{ID: "SENT"}, nil
}

// heldChat holds the lookup of one group until the test answers it, the way a
// slow or rate-limited group query would. Other groups answer right away.
type heldChat struct {
	held    types.JID
	asked   chan struct{}
	answers chan heldAnswer
	timer   uint32
	lookups atomic.Int32

	mu   sync.Mutex
	sent map[types.JID]*waE2E.Message
}

type heldAnswer struct {
	timer uint32
	err   error
}

// holdLookups returns a client that holds the lookups of the given group. The
// test ends by letting any lookup still held finish, so none outlives it.
func holdLookups(t *testing.T, instanceID string, group types.JID) *heldChat {
	t.Helper()
	client := &heldChat{
		held:    group,
		asked:   make(chan struct{}, 16),
		answers: make(chan heldAnswer),
		sent:    map[types.JID]*waE2E.Message{},
	}
	t.Cleanup(func() {
		close(client.answers)
		if lookup, ok := groupTimerLookups.Load(groupTimerKey{instance: instanceID, group: group}); ok {
			<-lookup.done
		}
	})
	return client
}

func (h *heldChat) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	h.lookups.Add(1)
	timer := h.timer
	if jid == h.held {
		h.asked <- struct{}{}
		select {
		case answer := <-h.answers:
			if answer.err != nil {
				return nil, answer.err
			}
			timer = answer.timer
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &types.GroupInfo{
		JID:            jid,
		GroupEphemeral: types.GroupEphemeral{IsEphemeral: timer > 0, DisappearingTimer: timer},
	}, nil
}

func (h *heldChat) SendMessage(_ context.Context, to types.JID, message *waE2E.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sent[to] = message
	return whatsmeow.SendResponse{ID: "SENT"}, nil
}

func (h *heldChat) sentTo(to types.JID) *waE2E.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sent[to]
}

// waitFor fails the test instead of hanging when something never happens.
func waitFor[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// timerInstance gives each test its own instance in the shared timer cache.
func timerInstance(t *testing.T) string {
	t.Helper()
	id := t.Name()
	forgetGroupTimers(id)
	t.Cleanup(func() { forgetGroupTimers(id) })
	return id
}

func expireGroupTimer(t *testing.T, instanceID string, group types.JID) {
	t.Helper()
	key := groupTimerKey{instance: instanceID, group: group}
	cached, ok := groupTimers.Load(key)
	if !ok {
		t.Fatalf("no cached timer for %s", group)
	}
	cached.expiresAt = time.Now().Add(-time.Second)
	groupTimers.Store(key, cached)
}

// contentTypes holds one message of each type the API sends to a chat, with a
// getter for the ContextInfo the receiving client reads the timer from.
var contentTypes = []struct {
	name    string
	message func() *waE2E.Message
	context func(*waE2E.Message) *waE2E.ContextInfo
}{
	{"text", func() *waE2E.Message { return &waE2E.Message{Conversation: proto.String("hi")} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetExtendedTextMessage().GetContextInfo() }},
	{"text with link preview", func() *waE2E.Message {
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("https://example.com"), MatchedText: proto.String("https://example.com")}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetExtendedTextMessage().GetContextInfo() }},
	{"image", func() *waE2E.Message { return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetImageMessage().GetContextInfo() }},
	{"video", func() *waE2E.Message { return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetVideoMessage().GetContextInfo() }},
	{"video note", func() *waE2E.Message { return &waE2E.Message{PtvMessage: &waE2E.VideoMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetPtvMessage().GetContextInfo() }},
	{"audio", func() *waE2E.Message { return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetAudioMessage().GetContextInfo() }},
	{"document", func() *waE2E.Message { return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetDocumentMessage().GetContextInfo() }},
	{"sticker", func() *waE2E.Message { return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetStickerMessage().GetContextInfo() }},
	{"location", func() *waE2E.Message { return &waE2E.Message{LocationMessage: &waE2E.LocationMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetLocationMessage().GetContextInfo() }},
	{"contact", func() *waE2E.Message { return &waE2E.Message{ContactMessage: &waE2E.ContactMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetContactMessage().GetContextInfo() }},
	{"contacts", func() *waE2E.Message {
		return &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: []*waE2E.ContactMessage{{}, {}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetContactsArrayMessage().GetContextInfo() }},
	{"poll", func() *waE2E.Message {
		return &waE2E.Message{
			PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("?")},
			MessageContextInfo:  &waE2E.MessageContextInfo{MessageSecret: []byte{1}},
		}
	}, func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetPollCreationMessage().GetContextInfo() }},
	{"list", func() *waE2E.Message {
		return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ListMessage: &waE2E.ListMessage{}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo {
		return m.GetDocumentWithCaptionMessage().GetMessage().GetListMessage().GetContextInfo()
	}},
	{"buttons", func() *waE2E.Message {
		return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{}}}}
	}, func(m *waE2E.Message) *waE2E.ContextInfo {
		return m.GetDocumentWithCaptionMessage().GetMessage().GetButtonsMessage().GetContextInfo()
	}},
	{"url buttons and pix", func() *waE2E.Message { return &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}} },
		func(m *waE2E.Message) *waE2E.ContextInfo { return m.GetInteractiveMessage().GetContextInfo() }},
}

func TestStampExpirationMarksEveryContentType(t *testing.T) {
	for _, tc := range contentTypes {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.message()
			stampExpiration(msg, day)
			if got := tc.context(msg).GetExpiration(); got != day {
				t.Fatalf("expiration = %d, want %d", got, day)
			}
		})
	}
}

func TestStampExpirationWithoutTimerChangesNothing(t *testing.T) {
	for _, tc := range contentTypes {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.message()
			stampExpiration(msg, 0)
			if !proto.Equal(msg, tc.message()) {
				t.Fatalf("message changed without a timer: %v", msg)
			}
		})
	}
}

func TestStampExpirationTurnsPlainTextIntoExtendedText(t *testing.T) {
	msg := &waE2E.Message{Conversation: proto.String("hello")}
	stampExpiration(msg, day)

	if msg.Conversation != nil {
		t.Fatalf("plain text has no ContextInfo, expected it to be converted, got %v", msg)
	}
	if got := msg.GetExtendedTextMessage().GetText(); got != "hello" {
		t.Fatalf("text = %q, want %q", got, "hello")
	}
}

func TestStampExpirationKeepsQuoteAndMentions(t *testing.T) {
	quote := &Quote{MessageID: "ABC123", Message: "original"}
	msg := buildSendTextMessage(&SendText{Text: "reply", Quote: quote}, []string{timerUser.String()}, true)
	stampExpiration(msg, day)

	ci := msg.GetExtendedTextMessage().GetContextInfo()
	if ci.GetExpiration() != day {
		t.Fatalf("expiration = %d, want %d", ci.GetExpiration(), day)
	}
	if ci.GetStanzaID() != "ABC123" || ci.GetQuotedMessage().GetConversation() != "original" {
		t.Fatalf("quote was lost: %v", ci)
	}
	if len(ci.GetMentionedJID()) != 1 || ci.GetNonJIDMentions() != 1 {
		t.Fatalf("mentions were lost: %v", ci)
	}
}

func TestStampExpirationLeavesThePollSecretAlone(t *testing.T) {
	msg := &waE2E.Message{
		PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("?")},
		MessageContextInfo:  &waE2E.MessageContextInfo{MessageSecret: []byte{1, 2, 3}},
	}
	want := proto.Clone(msg.MessageContextInfo)
	stampExpiration(msg, day)

	if !proto.Equal(msg.MessageContextInfo, want) {
		t.Fatalf("MessageContextInfo changed: %v", msg.MessageContextInfo)
	}
}

// Reactions, edits and revokes carry no ContextInfo: they follow the message
// they refer to.
func TestStampExpirationSkipsMessagesWithoutContextInfo(t *testing.T) {
	key := &waCommon.MessageKey{RemoteJID: proto.String(timerGroup.String()), FromMe: proto.Bool(true), ID: proto.String("ABC123")}
	cases := map[string]*waE2E.Message{
		"reaction": {ReactionMessage: &waE2E.ReactionMessage{Key: key, Text: proto.String("👍")}},
		"revoke":   {ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}},
		"edit": {EditedMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			Key:           key,
			EditedMessage: &waE2E.Message{Conversation: proto.String("edited")},
		}}}},
	}
	for name, msg := range cases {
		t.Run(name, func(t *testing.T) {
			want := proto.Clone(msg)
			stampExpiration(msg, day)
			if !proto.Equal(msg, want) {
				t.Fatalf("message changed: %v", msg)
			}
		})
	}
}

func TestGroupExpirationOnlyAppliesToGroups(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: day}

	for _, to := range []types.JID{timerUser, timerChannel, types.StatusBroadcastJID} {
		if got := groupExpiration(context.Background(), id, client, to); got != 0 {
			t.Fatalf("%s: expiration = %d, want 0", to, got)
		}
	}
	if client.lookups != 0 {
		t.Fatalf("lookups = %d, want none outside groups", client.lookups)
	}
}

func TestGroupExpirationLooksTheTimerUpOnce(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: day}

	for i := 0; i < 3; i++ {
		if got := groupExpiration(context.Background(), id, client, timerGroup); got != day {
			t.Fatalf("expiration = %d, want %d", got, day)
		}
	}
	if client.lookups != 1 {
		t.Fatalf("lookups = %d, want 1", client.lookups)
	}
}

func TestGroupExpirationRemembersGroupsWithoutTimer(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: 0}

	for i := 0; i < 3; i++ {
		if got := groupExpiration(context.Background(), id, client, timerGroup); got != 0 {
			t.Fatalf("expiration = %d, want 0", got)
		}
	}
	if client.lookups != 1 {
		t.Fatalf("lookups = %d, want 1", client.lookups)
	}
}

func TestGroupExpirationIsKeptPerInstance(t *testing.T) {
	id := timerInstance(t)
	other := id + "/other"
	t.Cleanup(func() { forgetGroupTimers(other) })

	rememberGroupTimer(id, timerGroup, day)
	client := &fakeChat{timer: 0}
	if got := groupExpiration(context.Background(), other, client, timerGroup); got != 0 {
		t.Fatalf("expiration = %d, want the other instance to look its own timer up", got)
	}
	if client.lookups != 1 {
		t.Fatalf("lookups = %d, want 1", client.lookups)
	}
}

func TestGroupExpirationRefreshesAfterTheTTL(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: day}
	groupExpiration(context.Background(), id, client, timerGroup)

	client.timer = 7 * day
	expireGroupTimer(t, id, timerGroup)
	if got := groupExpiration(context.Background(), id, client, timerGroup); got != 7*day {
		t.Fatalf("expiration = %d, want %d", got, 7*day)
	}
	if client.lookups != 2 {
		t.Fatalf("lookups = %d, want 2", client.lookups)
	}
}

func TestGroupExpirationKeepsTheLastTimerWhenTheLookupFails(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: day}
	groupExpiration(context.Background(), id, client, timerGroup)

	client.err = errors.New("rate-overlimit")
	expireGroupTimer(t, id, timerGroup)
	for i := 0; i < 3; i++ {
		if got := groupExpiration(context.Background(), id, client, timerGroup); got != day {
			t.Fatalf("expiration = %d, want the last known %d", got, day)
		}
	}
	if client.lookups != 2 {
		t.Fatalf("lookups = %d, want a failed lookup to wait before retrying", client.lookups)
	}
}

func TestGroupExpirationIsZeroWhenTheTimerWasNeverKnown(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{err: errors.New("timeout")}

	if got := groupExpiration(context.Background(), id, client, timerGroup); got != 0 {
		t.Fatalf("expiration = %d, want 0", got)
	}
}

// A timer learned from an event while a lookup is in flight is newer than
// whatever the lookup ends with: its answer, or the timer it falls back to.
func TestGroupExpirationKeepsATimerLearnedDuringTheLookup(t *testing.T) {
	for name, answer := range map[string]heldAnswer{
		"lookup fails":                      {err: errors.New("rate-overlimit")},
		"lookup answers with the old timer": {timer: 0},
	} {
		t.Run(name, func(t *testing.T) {
			id := timerInstance(t)
			client := holdLookups(t, id, timerGroup)
			// The group is known to have no timer, and it is time to ask again.
			rememberGroupTimer(id, timerGroup, 0)
			expireGroupTimer(t, id, timerGroup)

			got := make(chan uint32, 1)
			go func() { got <- groupExpiration(context.Background(), id, client, timerGroup) }()
			waitFor(t, "the lookup to start", client.asked)

			// Someone turns the 24-hour timer on before the lookup comes back.
			rememberGroupTimerFromEvent(id, &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: day}})
			client.answers <- answer

			if seconds := waitFor(t, "the send that was waiting", got); seconds != day {
				t.Fatalf("expiration = %d, want the %d learned during the lookup", seconds, day)
			}
			// The event stays in the cache, with its own lifetime: no retry.
			for i := 0; i < 3; i++ {
				if seconds := groupExpiration(context.Background(), id, client, timerGroup); seconds != day {
					t.Fatalf("next send: expiration = %d, want %d", seconds, day)
				}
			}
			if lookups := client.lookups.Load(); lookups != 1 {
				t.Fatalf("lookups = %d, want 1", lookups)
			}
		})
	}
}

func TestGroupExpirationSharesOneLookupPerGroup(t *testing.T) {
	id := timerInstance(t)
	client := holdLookups(t, id, timerGroup)

	const sends = 8
	got := make(chan uint32, sends)
	for i := 0; i < sends; i++ {
		go func() { got <- groupExpiration(context.Background(), id, client, timerGroup) }()
	}
	waitFor(t, "the lookup to start", client.asked)
	client.answers <- heldAnswer{timer: day}

	for i := 0; i < sends; i++ {
		if seconds := waitFor(t, "a concurrent send", got); seconds != day {
			t.Fatalf("expiration = %d, want %d", seconds, day)
		}
	}
	if lookups := client.lookups.Load(); lookups != 1 {
		t.Fatalf("lookups = %d, want the concurrent sends to share one", lookups)
	}
}

func TestGroupExpirationDoesNotWaitForAnotherGroup(t *testing.T) {
	id := timerInstance(t)
	client := holdLookups(t, id, timerGroup)
	client.timer = 7 * day

	go groupExpiration(context.Background(), id, client, timerGroup)
	waitFor(t, "the slow lookup to start", client.asked)

	got := make(chan uint32, 1)
	go func() { got <- groupExpiration(context.Background(), id, client, otherGroup) }()
	if seconds := waitFor(t, "the send to the other group", got); seconds != 7*day {
		t.Fatalf("expiration = %d, want %d", seconds, 7*day)
	}
}

// A send waits for the lookup only while its own context lasts, whether it
// started the lookup or joined one. The lookup goes on for the next sends.
func TestGroupExpirationGivesUpWithTheSendContext(t *testing.T) {
	id := timerInstance(t)
	client := holdLookups(t, id, timerGroup)
	rememberGroupTimer(id, timerGroup, day)
	expireGroupTimer(t, id, timerGroup)

	const sends = 4
	got := make(chan uint32, sends)
	for i := 0; i < sends; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			got <- groupExpiration(ctx, id, client, timerGroup)
		}()
	}
	for i := 0; i < sends; i++ {
		if seconds := waitFor(t, "a send to give up", got); seconds != day {
			t.Fatalf("expiration = %d, want the last known %d", seconds, day)
		}
	}

	lookup, running := groupTimerLookups.Load(groupTimerKey{instance: id, group: timerGroup})
	if !running {
		t.Fatal("the lookup ended with the sends that gave up")
	}
	client.answers <- heldAnswer{timer: 7 * day}
	waitFor(t, "the lookup to finish", lookup.done)

	if seconds := groupExpiration(context.Background(), id, client, timerGroup); seconds != 7*day {
		t.Fatalf("next send: expiration = %d, want %d", seconds, 7*day)
	}
	if lookups := client.lookups.Load(); lookups != 1 {
		t.Fatalf("lookups = %d, want 1", lookups)
	}
}

// Removing an instance drops its timers for good: a lookup that was in flight
// answers the sends waiting for it, and leaves nothing behind.
func TestForgetGroupTimersIsNotUndoneByALookupInFlight(t *testing.T) {
	id := timerInstance(t)
	client := holdLookups(t, id, timerGroup)

	got := make(chan uint32, 1)
	go func() { got <- groupExpiration(context.Background(), id, client, timerGroup) }()
	waitFor(t, "the lookup to start", client.asked)

	forgetGroupTimers(id)
	client.answers <- heldAnswer{timer: day}

	if seconds := waitFor(t, "the send that was waiting", got); seconds != day {
		t.Fatalf("expiration = %d, want %d", seconds, day)
	}
	if _, ok := groupTimers.Load(groupTimerKey{instance: id, group: timerGroup}); ok {
		t.Fatal("the lookup brought back a timer of the removed instance")
	}
}

func TestGroupTimerFollowsGroupEvents(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: 7 * day}
	expiration := func() uint32 { return groupExpiration(context.Background(), id, client, timerGroup) }

	rememberGroupTimerFromEvent(id, &events.JoinedGroup{GroupInfo: types.GroupInfo{
		JID:            timerGroup,
		GroupEphemeral: types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: day},
	}})
	if got := expiration(); got != day {
		t.Fatalf("after joining: expiration = %d, want %d", got, day)
	}

	rememberGroupTimerFromEvent(id, &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: 90 * day}})
	if got := expiration(); got != 90*day {
		t.Fatalf("after a timer change: expiration = %d, want %d", got, 90*day)
	}

	// A change to anything else says nothing about the timer.
	rememberGroupTimerFromEvent(id, &events.GroupInfo{JID: timerGroup, Name: &types.GroupName{Name: "renamed"}})
	if got := expiration(); got != 90*day {
		t.Fatalf("after a rename: expiration = %d, want %d", got, 90*day)
	}

	rememberGroupTimerFromEvent(id, &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: false}})
	if got := expiration(); got != 0 {
		t.Fatalf("after turning it off: expiration = %d, want 0", got)
	}

	if client.lookups != 0 {
		t.Fatalf("lookups = %d, want events to keep the timer current", client.lookups)
	}
}

// slowInstanceRepo holds the instance lookup of the first event handler until
// the test releases it, the way a slow Redis would. Later lookups answer at
// once.
type slowInstanceRepo struct {
	stubInstanceRepo
	calls   atomic.Int32
	asked   chan struct{}
	release chan struct{}
}

func (r *slowInstanceRepo) List(_ context.Context, id string) ([]models.Instance, error) {
	if r.calls.Add(1) == 1 {
		r.asked <- struct{}{}
		<-r.release
	}
	return []models.Instance{{ID: id}}, nil
}

func newEventTestInstance(repo interfaces.InstanceRepository) *Whatsmiau {
	return &Whatsmiau{
		clients:          xsync.NewMap[string, *whatsmeow.Client](),
		instanceCache:    xsync.NewMap[string, models.Instance](),
		handlerSemaphore: make(chan struct{}, 4),
		repo:             repo,
	}
}

// waitForHandlers waits until only the given number of event handlers is
// still running.
func waitForHandlers(t *testing.T, s *Whatsmiau, running int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(s.handlerSemaphore) != running {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d event handlers, %d running", running, len(s.handlerSemaphore))
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGroupTimerEventsApplyInTheOrderTheyArrive(t *testing.T) {
	on := &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: day}}
	off := &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: false}}

	for _, tc := range []struct {
		name          string
		first, second *events.GroupInfo
		want          uint32
	}{
		{"turned on, then off", on, off, 0},
		{"turned off, then on", off, on, day},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := timerInstance(t)
			repo := &slowInstanceRepo{asked: make(chan struct{}, 1), release: make(chan struct{})}
			s := newEventTestInstance(repo)
			source := &whatsmeow.Client{}
			s.clients.Store(id, source)
			handle := s.handleClient(id, source)

			// The handler of the first event is held before it reaches the
			// rest of the dispatch, and the second one finishes first.
			handle(tc.first)
			waitFor(t, "the first handler to look the instance up", repo.asked)
			handle(tc.second)
			waitForHandlers(t, s, 1)
			close(repo.release)
			waitForHandlers(t, s, 0)

			client := &fakeChat{timer: 7 * day}
			if got := groupExpiration(context.Background(), id, client, timerGroup); got != tc.want {
				t.Fatalf("expiration = %d, want %d from the last event", got, tc.want)
			}
			if client.lookups != 0 {
				t.Fatalf("lookups = %d, want the events to set the timer", client.lookups)
			}
		})
	}
}

func TestGroupTimerEventsOfAReplacedClientAreIgnored(t *testing.T) {
	id := timerInstance(t)
	s := newEventTestInstance(stubInstanceRepo{instances: []models.Instance{{ID: id}}})
	replaced, current := &whatsmeow.Client{}, &whatsmeow.Client{}
	s.clients.Store(id, current)

	s.handleClient(id, replaced)(&events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: true, DisappearingTimer: day}})
	waitForHandlers(t, s, 0)

	if cached, ok := groupTimers.Load(groupTimerKey{instance: id, group: timerGroup}); ok {
		t.Fatalf("a replaced client set the timer to %d", cached.seconds)
	}
}

func TestARequestKeepsATimerLearnedWhileItWasInFlight(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: 7 * day}
	expiration := func() uint32 { return groupExpiration(context.Background(), id, client, timerGroup) }

	// Nothing else heard while in flight: the answer is remembered.
	rememberGroupTimerAsOf(id, timerGroup, day, groupTimerMark())
	if got := expiration(); got != day {
		t.Fatalf("expiration = %d, want %d from the request", got, day)
	}

	// The timer is turned off while a request that still saw it on is in
	// flight (a group listing, or the answer to turning it on).
	mark := groupTimerMark()
	rememberGroupTimerFromEvent(id, &events.GroupInfo{JID: timerGroup, Ephemeral: &types.GroupEphemeral{IsEphemeral: false}})
	rememberGroupTimerAsOf(id, timerGroup, day, mark)
	if got := expiration(); got != 0 {
		t.Fatalf("expiration = %d, want 0 from the event received during the request", got)
	}

	// A request that starts after the event is newer.
	rememberGroupTimerAsOf(id, timerGroup, 90*day, groupTimerMark())
	if got := expiration(); got != 90*day {
		t.Fatalf("expiration = %d, want %d from the later request", got, 90*day)
	}

	if client.lookups != 0 {
		t.Fatalf("lookups = %d, want none", client.lookups)
	}
}

// Only events, applied in the order they arrive, may set a timer without
// checking what was learned in the meantime. Requests go through
// rememberGroupTimerAsOf.
func TestOnlyEventsSetTheTimerUnconditionally(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || fn.Name.Name == "rememberGroupTimerFromEvent" {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "rememberGroupTimer" {
						t.Errorf("%s: %s calls rememberGroupTimer; use rememberGroupTimerAsOf", file, fn.Name.Name)
					}
				}
				return true
			})
		}
	}
}

func TestForgetGroupTimersDropsOnlyThatInstance(t *testing.T) {
	id := timerInstance(t)
	other := id + "/other"
	t.Cleanup(func() { forgetGroupTimers(other) })
	rememberGroupTimer(id, timerGroup, day)
	rememberGroupTimer(other, timerGroup, day)

	forgetGroupTimers(id)

	if _, ok := groupTimers.Load(groupTimerKey{instance: id, group: timerGroup}); ok {
		t.Fatal("timer of the removed instance is still cached")
	}
	if _, ok := groupTimers.Load(groupTimerKey{instance: other, group: timerGroup}); !ok {
		t.Fatal("timer of another instance was dropped")
	}
}

func TestSendChatMessageMarksMessagesToGroupsWithTimer(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{timer: day}
	extra := whatsmeow.SendRequestExtra{ID: "CUSTOM"}

	res, err := sendChatMessage(context.Background(), id, client, timerGroup, &waE2E.Message{Conversation: proto.String("offer")}, extra)
	if err != nil || res.ID != "SENT" {
		t.Fatalf("unexpected result: %v, %v", res, err)
	}
	if len(client.sent) != 1 || client.sentTo[0] != timerGroup || client.extras != 1 {
		t.Fatalf("message was not sent as given: to=%v extras=%d", client.sentTo, client.extras)
	}
	ext := client.sent[0].GetExtendedTextMessage()
	if ext.GetText() != "offer" || ext.GetContextInfo().GetExpiration() != day {
		t.Fatalf("expected the text marked to disappear in %d seconds, got %v", day, client.sent[0])
	}
}

func TestSendChatMessageLeavesOtherChatsAlone(t *testing.T) {
	id := timerInstance(t)
	for name, tc := range map[string]struct {
		client *fakeChat
		to     types.JID
	}{
		"group without timer": {&fakeChat{timer: 0}, timerGroup},
		"private chat":        {&fakeChat{timer: day}, timerUser},
		"channel":             {&fakeChat{timer: day}, timerChannel},
	} {
		t.Run(name, func(t *testing.T) {
			forgetGroupTimers(id)
			if _, err := sendChatMessage(context.Background(), id, tc.client, tc.to, &waE2E.Message{Conversation: proto.String("hi")}); err != nil {
				t.Fatal(err)
			}
			if got := tc.client.sent[0]; got.GetConversation() != "hi" || got.ExtendedTextMessage != nil {
				t.Fatalf("message changed: %v", got)
			}
		})
	}
}

func TestSendChatMessageStillSendsWhenTheLookupFails(t *testing.T) {
	id := timerInstance(t)
	client := &fakeChat{err: errors.New("timeout")}

	if _, err := sendChatMessage(context.Background(), id, client, timerGroup, &waE2E.Message{Conversation: proto.String("hi")}); err != nil {
		t.Fatal(err)
	}
	if len(client.sent) != 1 || client.sent[0].GetConversation() != "hi" {
		t.Fatalf("expected the message to go out unchanged, got %v", client.sent)
	}
}

// A slow lookup holds back neither the sends to other groups nor, past its
// deadline, a send to the same group.
func TestSendChatMessageDoesNotWaitBeyondItsContext(t *testing.T) {
	id := timerInstance(t)
	client := holdLookups(t, id, timerGroup)
	client.timer = 7 * day
	rememberGroupTimer(id, timerGroup, day)
	expireGroupTimer(t, id, timerGroup)

	go groupExpiration(context.Background(), id, client, timerGroup)
	waitFor(t, "the slow lookup to start", client.asked)

	done := make(chan error, 2)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := sendChatMessage(ctx, id, client, timerGroup, &waE2E.Message{Conversation: proto.String("slow group")})
		done <- err
	}()
	go func() {
		_, err := sendChatMessage(context.Background(), id, client, otherGroup, &waE2E.Message{Conversation: proto.String("other group")})
		done <- err
	}()
	for i := 0; i < 2; i++ {
		if err := waitFor(t, "the sends", done); err != nil {
			t.Fatal(err)
		}
	}

	if got := client.sentTo(timerGroup).GetExtendedTextMessage().GetContextInfo().GetExpiration(); got != day {
		t.Fatalf("slow group: expiration = %d, want the last known %d", got, day)
	}
	if got := client.sentTo(otherGroup).GetExtendedTextMessage().GetContextInfo().GetExpiration(); got != 7*day {
		t.Fatalf("other group: expiration = %d, want %d", got, 7*day)
	}
	if lookups := client.lookups.Load(); lookups != 2 {
		t.Fatalf("lookups = %d, want one per group", lookups)
	}
}

// Each content endpoint has to go through sendChatMessage: a direct
// client.SendMessage would send to groups without the timer again.
func TestContentSendsGoThroughSendChatMessage(t *testing.T) {
	want := map[string]bool{
		"SendText": false, "SendAudio": false, "SendDocument": false, "SendImage": false,
		"SendVideo": false, "SendPtv": false, "SendSticker": false, "SendLocation": false,
		"SendContact": false, "SendPoll": false, "SendList": false, "SendButtons": false,
		"SendURLButtons": false, "SendPixPayment": false,
	}

	for _, file := range []string{"send.go", "send_more.go"} {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if _, tracked := want[fn.Name.Name]; !tracked {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "sendChatMessage" {
						want[fn.Name.Name] = true
					}
				}
				return true
			})
		}
	}

	for name, found := range want {
		if !found {
			t.Errorf("%s does not send through sendChatMessage", name)
		}
	}
}
