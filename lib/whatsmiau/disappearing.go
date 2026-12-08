package whatsmiau

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Disappearing messages are enforced by the receiving clients, and only for the
// messages that carry the chat timer in ContextInfo.Expiration. The server does
// not add it: the sender has to. The official apps do it on every message, so a
// message sent without it to a group that has the timer on never disappears.

const (
	// groupTimerTTL bounds how long a timer is trusted without hearing from the
	// group. Changes arrive as events, so this only covers a missed one.
	groupTimerTTL = time.Hour
	// groupTimerRetry is how long a failed lookup waits before trying again.
	groupTimerRetry = time.Minute
	// groupTimerLookupTimeout is the longest a group query runs, and the longest
	// a send waits for one.
	groupTimerLookupTimeout = 10 * time.Second
)

type groupTimerKey struct {
	instance string
	group    types.JID
}

type groupTimer struct {
	seconds   uint32
	expiresAt time.Time
	// revision changes every time the timer is learned. A lookup compares it to
	// tell that the entry was updated while its query was in flight.
	revision uint64
}

// groupTimerLookup is a group query in flight, shared by the sends waiting for
// that group.
type groupTimerLookup struct {
	done chan struct{}
	// seconds is the answer. It is written before done is closed.
	seconds uint32
	// abandoned is set when the instance is removed with the query in flight:
	// the answer still serves the sends waiting for it, but is not remembered.
	abandoned atomic.Bool
}

var (
	// groupTimers remembers the disappearing-message timer of each group.
	groupTimers        = xsync.NewMap[groupTimerKey, groupTimer]()
	groupTimerRevision atomic.Uint64
	// groupTimerLookups holds the query in flight of each group, so concurrent
	// sends to a group that is not cached yet share a single query. Groups do
	// not wait for each other.
	groupTimerLookups = xsync.NewMap[groupTimerKey, *groupTimerLookup]()
)

type groupInfoGetter interface {
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
}

type chatMessageSender interface {
	groupInfoGetter
	SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
}

// sendChatMessage sends a chat message, marked as disappearing when it goes to
// a group that has the timer on.
func sendChatMessage(ctx context.Context, instanceID string, client chatMessageSender, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	stampExpiration(message, groupExpiration(ctx, instanceID, client, to))
	return client.SendMessage(ctx, to, message, extra...)
}

// groupExpiration returns the disappearing-message timer of a group, in
// seconds, or 0 when the chat is not a group or has no timer. It never fails
// the send and never holds it past its context: without an answer, the last
// known timer is used.
func groupExpiration(ctx context.Context, instanceID string, client groupInfoGetter, to types.JID) uint32 {
	if to.Server != types.GroupServer {
		return 0
	}
	key := groupTimerKey{instance: instanceID, group: to.ToNonAD()}
	if cached, ok := groupTimers.Load(key); ok && time.Now().Before(cached.expiresAt) {
		return cached.seconds
	}

	lookup, running := groupTimerLookups.LoadOrStore(key, &groupTimerLookup{done: make(chan struct{})})
	if !running {
		// The query does not end with the send that started it: the sends
		// waiting with it, and the next ones, still need the answer.
		go lookup.run(context.WithoutCancel(ctx), key, client)
	}

	// The wait counts from here, whoever started the query.
	timeout := time.NewTimer(groupTimerLookupTimeout)
	defer timeout.Stop()
	select {
	case <-lookup.done:
		return lookup.seconds
	case <-ctx.Done():
	case <-timeout.C:
	}
	cached, _ := groupTimers.Load(key)
	return cached.seconds
}

func (l *groupTimerLookup) run(ctx context.Context, key groupTimerKey, client groupInfoGetter) {
	defer func() {
		groupTimerLookups.Delete(key)
		close(l.done)
	}()
	l.seconds = l.query(ctx, key, client)
}

// query asks WhatsApp for the timer of a group and remembers the answer,
// unless the timer was learned from somewhere else in the meantime.
func (l *groupTimerLookup) query(ctx context.Context, key groupTimerKey, client groupInfoGetter) uint32 {
	before, known := groupTimers.Load(key)
	if known && time.Now().Before(before.expiresAt) {
		// Answered between the check of the send and the start of this lookup.
		return before.seconds
	}

	// This is the query whatsmeow makes on the first send to a group to learn
	// its participants, and it fills that cache too.
	ctx, cancel := context.WithTimeout(ctx, groupTimerLookupTimeout)
	defer cancel()
	info, err := client.GetGroupInfo(ctx, key.group)
	failed := err != nil || info == nil

	var seconds uint32
	groupTimers.Compute(key, func(current groupTimer, loaded bool) (groupTimer, xsync.ComputeOp) {
		if loaded && (!known || current.revision != before.revision) {
			// An event or another request learned the timer while the query
			// was in flight. That is newer than the answer, and than the
			// timer a failed query would fall back to.
			seconds = current.seconds
			return current, xsync.CancelOp
		}

		next := groupTimer{seconds: before.seconds, expiresAt: time.Now().Add(groupTimerRetry), revision: before.revision}
		if !failed {
			next = groupTimer{seconds: info.DisappearingTimer, expiresAt: time.Now().Add(groupTimerTTL), revision: groupTimerRevision.Add(1)}
		}
		seconds = next.seconds
		if l.abandoned.Load() {
			return current, xsync.CancelOp
		}
		return next, xsync.UpdateOp
	})

	if failed {
		zap.L().Warn("disappearing timer lookup failed, using the last known timer",
			zap.String("instance", key.instance), zap.Stringer("group", key.group),
			zap.Uint32("timer", seconds), zap.Error(err))
	}
	return seconds
}

func rememberGroupTimer(instanceID string, group types.JID, seconds uint32) {
	if group.Server != types.GroupServer {
		return
	}
	groupTimers.Store(groupTimerKey{instance: instanceID, group: group.ToNonAD()},
		groupTimer{seconds: seconds, expiresAt: time.Now().Add(groupTimerTTL), revision: groupTimerRevision.Add(1)})
}

// groupTimerMark is taken before a request that reads or sets a group timer,
// to tell afterwards whether the timer was learned again while it was in
// flight.
func groupTimerMark() uint64 {
	return groupTimerRevision.Load()
}

// rememberGroupTimerAsOf remembers a timer that a request started at mark
// returned or set. A timer learned after the mark, from an event or another
// request, is newer than that answer and is kept.
func rememberGroupTimerAsOf(instanceID string, group types.JID, seconds uint32, mark uint64) {
	if group.Server != types.GroupServer {
		return
	}
	groupTimers.Compute(groupTimerKey{instance: instanceID, group: group.ToNonAD()},
		func(current groupTimer, loaded bool) (groupTimer, xsync.ComputeOp) {
			if loaded && current.revision > mark {
				return current, xsync.CancelOp
			}
			return groupTimer{seconds: seconds, expiresAt: time.Now().Add(groupTimerTTL), revision: groupTimerRevision.Add(1)}, xsync.UpdateOp
		})
}

// rememberGroupTimerFromEvent keeps the timer current when someone changes it,
// and learns it when the instance joins a group. It runs in the order the
// events arrive (see handleClient), so the last event is the current timer.
func rememberGroupTimerFromEvent(instanceID string, evt any) {
	switch e := evt.(type) {
	case *events.GroupInfo:
		if e.Ephemeral == nil {
			return
		}
		var seconds uint32
		if e.Ephemeral.IsEphemeral {
			seconds = e.Ephemeral.DisappearingTimer
		}
		rememberGroupTimer(instanceID, e.JID, seconds)
	case *events.JoinedGroup:
		rememberGroupTimer(instanceID, e.JID, e.DisappearingTimer)
	}
}

func forgetGroupTimers(instanceID string) {
	// First the queries in flight, so that none of them brings an entry back.
	groupTimerLookups.Range(func(key groupTimerKey, lookup *groupTimerLookup) bool {
		if key.instance == instanceID {
			lookup.abandoned.Store(true)
		}
		return true
	})
	groupTimers.Range(func(key groupTimerKey, _ groupTimer) bool {
		if key.instance == instanceID {
			groupTimers.Delete(key)
		}
		return true
	})
}

var (
	futureProofMessageName = (&waE2E.FutureProofMessage{}).ProtoReflect().Descriptor().FullName()
	contextInfoName        = (&waE2E.ContextInfo{}).ProtoReflect().Descriptor().FullName()
)

// stampExpiration marks a message as disappearing after the given seconds.
//
// Every content type keeps the timer in its own ContextInfo, so the field is
// looked up instead of listing the types. Types without a ContextInfo are left
// alone: reactions, edits, revokes and poll votes follow the message they
// refer to.
func stampExpiration(message *waE2E.Message, seconds uint32) {
	if message == nil || seconds == 0 {
		return
	}
	// Plain text has no ContextInfo: the extended form renders the same.
	if message.Conversation != nil {
		message.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: message.Conversation}
		message.Conversation = nil
	}

	message.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Message() == nil || field.IsList() || field.IsMap() {
			return true
		}
		content := value.Message()
		// Wrappers (document with caption, view once) hold the real message.
		if field.Message().FullName() == futureProofMessageName {
			if wrapped, ok := content.Interface().(*waE2E.FutureProofMessage); ok {
				stampExpiration(wrapped.GetMessage(), seconds)
			}
			return true
		}
		contextField := field.Message().Fields().ByName("contextInfo")
		if contextField == nil || contextField.Message() == nil || contextField.Message().FullName() != contextInfoName {
			return true
		}
		if info, ok := content.Mutable(contextField).Message().Interface().(*waE2E.ContextInfo); ok {
			info.Expiration = proto.Uint32(seconds)
		}
		return true
	})
}
