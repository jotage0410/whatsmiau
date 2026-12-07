package whatsmiau

import (
	"context"
	"sync"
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
	// groupTimerLookupTimeout keeps a slow group query from holding a send back.
	groupTimerLookupTimeout = 10 * time.Second
)

type groupTimerKey struct {
	instance string
	group    types.JID
}

type groupTimer struct {
	seconds   uint32
	expiresAt time.Time
}

var (
	// groupTimers remembers the disappearing-message timer of each group.
	groupTimers = xsync.NewMap[groupTimerKey, groupTimer]()
	// groupTimerLookups serializes the group queries of one instance, so
	// concurrent sends to a group that is not cached yet share a single query.
	groupTimerLookups = xsync.NewMap[string, *sync.Mutex]()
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
// seconds, or 0 when the chat is not a group or has no timer. A failed lookup
// never fails the send: the last known timer is used instead.
func groupExpiration(ctx context.Context, instanceID string, client groupInfoGetter, to types.JID) uint32 {
	if to.Server != types.GroupServer {
		return 0
	}
	key := groupTimerKey{instance: instanceID, group: to.ToNonAD()}
	if cached, ok := groupTimers.Load(key); ok && time.Now().Before(cached.expiresAt) {
		return cached.seconds
	}

	lock, _ := groupTimerLookups.LoadOrStore(instanceID, &sync.Mutex{})
	lock.Lock()
	defer lock.Unlock()

	cached, known := groupTimers.Load(key)
	if known && time.Now().Before(cached.expiresAt) {
		return cached.seconds
	}

	// This is the query whatsmeow makes on the first send to a group to learn
	// its participants, and it fills that cache too.
	lookupCtx, cancel := context.WithTimeout(ctx, groupTimerLookupTimeout)
	defer cancel()
	info, err := client.GetGroupInfo(lookupCtx, key.group)
	if err != nil || info == nil {
		zap.L().Warn("disappearing timer lookup failed, using the last known timer",
			zap.String("instance", instanceID), zap.Stringer("group", key.group),
			zap.Uint32("timer", cached.seconds), zap.Error(err))
		groupTimers.Store(key, groupTimer{seconds: cached.seconds, expiresAt: time.Now().Add(groupTimerRetry)})
		return cached.seconds
	}

	rememberGroupTimer(instanceID, key.group, info.DisappearingTimer)
	return info.DisappearingTimer
}

func rememberGroupTimer(instanceID string, group types.JID, seconds uint32) {
	if group.Server != types.GroupServer {
		return
	}
	groupTimers.Store(groupTimerKey{instance: instanceID, group: group.ToNonAD()},
		groupTimer{seconds: seconds, expiresAt: time.Now().Add(groupTimerTTL)})
}

// rememberGroupTimerFromEvent keeps the timer current when someone changes it,
// and learns it when the instance joins a group.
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
	groupTimers.Range(func(key groupTimerKey, _ groupTimer) bool {
		if key.instance == instanceID {
			groupTimers.Delete(key)
		}
		return true
	})
	groupTimerLookups.Delete(instanceID)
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
