package whatsmiau

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/verbeux-ai/whatsmiau/models"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func undecryptableTestService() *Whatsmiau {
	service := &Whatsmiau{
		clients: xsync.NewMap[string, *whatsmeow.Client](),
		emitter: make(chan emitter, 1),
	}
	service.clients.Store("instance-1", &whatsmeow.Client{})
	return service
}

func undecryptableGroupEvent() *events.UndecryptableMessage {
	return &events.UndecryptableMessage{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    types.NewJID("120363000000000001", types.GroupServer),
				Sender:  types.NewJID("5511888888888", types.DefaultUserServer),
				IsGroup: true,
			},
			ID:        "3EB0UNREADABLE",
			PushName:  "Member",
			Timestamp: time.Unix(1764720000, 0),
		},
		IsUnavailable:   true,
		DecryptFailMode: events.DecryptFailHide,
	}
}

func TestUndecryptableMessageWebhookIsOptIn(t *testing.T) {
	for _, configuredEvent := range []string{"MESSAGES_UNDECRYPTABLE", "messages.undecryptable"} {
		t.Run(configuredEvent, func(t *testing.T) {
			service := undecryptableTestService()
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example/messages", Events: []string{configuredEvent}}}

			service.handleUndecryptableMessageEvent("instance-1", instance, undecryptableGroupEvent(), webhookEventMap(instance.Webhook.Events))

			select {
			case emitted := <-service.emitter:
				payload, ok := emitted.data.(*WookEvent[WookMessageUndecryptableData])
				if !ok {
					t.Fatalf("unexpected emitted data type %T", emitted.data)
				}
				if payload.Event != WookMessagesUndecryptable || payload.Instance != "instance-1" {
					t.Fatalf("unexpected envelope: event=%q instance=%q", payload.Event, payload.Instance)
				}
				key := payload.Data.Key
				if key == nil || key.RemoteJid != "120363000000000001@g.us" || key.Id != "3EB0UNREADABLE" || key.Participant != "5511888888888@s.whatsapp.net" || key.FromMe {
					t.Fatalf("unexpected key: %+v", key)
				}
				if !payload.Data.IsUnavailable || payload.Data.DecryptFailMode != string(events.DecryptFailHide) || payload.Data.MessageTimestamp != 1764720000 || payload.Data.PushName != "Member" || payload.Data.InstanceId != "instance-1" {
					t.Fatalf("unexpected data: %+v", payload.Data)
				}
			case <-time.After(time.Second):
				t.Fatalf("expected undecryptable webhook for configuration %q", configuredEvent)
			}
		})
	}
}

func TestUndecryptableMessageWebhookSkips(t *testing.T) {
	ignoreGroups := true
	status := undecryptableGroupEvent()
	status.Info.Chat = types.StatusBroadcastJID
	cases := map[string]struct {
		instance *models.Instance
		event    *events.UndecryptableMessage
	}{
		"not subscribed": {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}, undecryptableGroupEvent()},
		"status":         {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, status},
		"groups ignored": {&models.Instance{ID: "instance-1", GroupsIgnore: &ignoreGroups, Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, undecryptableGroupEvent()},
		"nil event":      {&models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			service.handleUndecryptableMessageEvent("instance-1", tc.instance, tc.event, webhookEventMap(tc.instance.Webhook.Events))
			select {
			case emitted := <-service.emitter:
				t.Fatalf("unexpected webhook: %T", emitted.data)
			default:
			}
		})
	}
}

func TestUndecryptableMessageWebhookIsSentOncePerMessage(t *testing.T) {
	service := undecryptableTestService()
	service.emitter = make(chan emitter, 4)
	instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UNDECRYPTABLE"}}}
	eventMap := webhookEventMap(instance.Webhook.Events)

	// whatsmeow raises the event again on each failed retry, from any device of the sender.
	first := undecryptableGroupEvent()
	retry := undecryptableGroupEvent()
	retry.Info.Sender = types.NewADJID("5511888888888", 0, 3)
	otherChat := undecryptableGroupEvent()
	otherChat.Info.Chat = types.NewJID("120363000000000002", types.GroupServer)
	for _, event := range []*events.UndecryptableMessage{first, retry, otherChat} {
		service.handleUndecryptableMessageEvent("instance-1", instance, event, eventMap)
	}
	// The same message on another instance is that instance's own report.
	service.handleUndecryptableMessageEvent("instance-2", &models.Instance{ID: "instance-2", Webhook: instance.Webhook}, undecryptableGroupEvent(), eventMap)

	var chats []string
	for len(service.emitter) > 0 {
		emitted := <-service.emitter
		payload := emitted.data.(*WookEvent[WookMessageUndecryptableData])
		chats = append(chats, payload.Instance+" "+payload.Data.Key.RemoteJid)
	}
	want := []string{"instance-1 120363000000000001@g.us", "instance-1 120363000000000002@g.us", "instance-2 120363000000000001@g.us"}
	if fmt.Sprint(chats) != fmt.Sprint(want) {
		t.Fatalf("webhooks = %v, want %v", chats, want)
	}
}

func TestUndecryptableDedupeExpiresAndStaysBounded(t *testing.T) {
	var d undecryptableDedupe
	now := time.Date(2026, time.December, 7, 12, 0, 0, 0, time.UTC)
	if !d.first("a", now) || d.first("a", now.Add(undecryptableDedupeTTL-time.Second)) {
		t.Fatal("a key is reported once within the TTL")
	}
	if !d.first("a", now.Add(undecryptableDedupeTTL)) {
		t.Fatal("an expired key is reported again")
	}

	var full undecryptableDedupe
	for i := 0; i < undecryptableDedupeMax; i++ {
		full.first(fmt.Sprintf("k%d", i), now.Add(time.Duration(i)*time.Millisecond))
	}
	if !full.first("new", now.Add(time.Minute)) {
		t.Fatal("a new key is accepted when the cache is full")
	}
	if len(full.seen) != undecryptableDedupeMax {
		t.Fatalf("cache size = %d, want %d", len(full.seen), undecryptableDedupeMax)
	}
	if _, kept := full.seen["k0"]; kept {
		t.Fatal("the oldest key is evicted first")
	}
	if full.first("k1", now.Add(time.Minute)) {
		t.Fatal("other keys stay remembered")
	}
}

func TestMessagesUpsertMarksRecoveredMessages(t *testing.T) {
	cases := map[string]struct {
		retryCount  int
		requestID   types.MessageID
		wantPresent bool
	}{
		"first delivery":           {0, "", false},
		"after a retry receipt":    {1, "", true},
		"after a phone re-request": {0, "REQ-1", true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := undecryptableTestService()
			instance := &models.Instance{ID: "instance-1", Webhook: models.InstanceWebhook{Url: "https://webhook.example", Events: []string{"MESSAGES_UPSERT"}}}
			conversation := "hello"
			event := &events.Message{
				Info:                 undecryptableGroupEvent().Info,
				Message:              &waE2E.Message{Conversation: &conversation},
				RetryCount:           tc.retryCount,
				UnavailableRequestID: tc.requestID,
			}
			service.handleMessageEvent("instance-1", instance, event, webhookEventMap(instance.Webhook.Events))
			select {
			case emitted := <-service.emitter:
				payload := emitted.data.(*WookEvent[WookMessageData])
				wire, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				var decoded struct {
					Data map[string]any `json:"data"`
				}
				if err := json.Unmarshal(wire, &decoded); err != nil {
					t.Fatal(err)
				}
				recovered, present := decoded.Data["recovered"]
				if present != tc.wantPresent || (present && recovered != true) {
					t.Fatalf("recovered = %v (present %v), want present %v", recovered, present, tc.wantPresent)
				}
			case <-time.After(time.Second):
				t.Fatal("expected messages.upsert")
			}
		})
	}
}
