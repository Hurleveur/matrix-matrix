package connector

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	historyPage = 100
	// keyWait is how long a fetch waits once for the key of a message sent since the sign-in.
	keyWait = 5 * time.Second
	// patience is how often a request of a history read is tried: signing in reads every chat at once, which a big
	// homeserver answers with "slow down" (429).
	patience = 8
	// clockSkew is how much older than the last bridged message an event must be to end a catch-up; servers'
	// clocks differ.
	clockSkew = time.Hour
)

var historyFilter = &mautrix.FilterPart{Types: []event.Type{
	event.EventMessage, event.EventEncrypted, event.EventSticker, event.EventReaction, event.EventRedaction,
}}

func (mc *MatrixClient) backfills() bool { return mc.Main.Bridge.Config.Backfill.Enabled }

// catchUp handles what a sync says about rooms as a whole: chats to make (the first sync, a chat joined in another
// app) and gaps to fill. It runs before the sync's events are handled, and a room's gap is queued before them, so
// the gap's messages come first.
func (mc *MatrixClient) catchUp(ctx context.Context, resp *mautrix.RespSync, since string) {
	first := since == ""
	var missing []id.RoomID
	last := map[id.RoomID]int64{}
	for room, data := range resp.Rooms.Join {
		if data.UnreadNotifications != nil {
			mc.unread.Store(room, data.UnreadNotifications.NotificationCount)
		}
		for _, evt := range data.Timeline.Events {
			last[room] = max(last[room], evt.Timestamp)
		}
		if first {
			// What was there before the sign-in comes as history. Left in, each old encrypted message would hold
			// the sync for seconds, waiting for a key that never comes.
			data.Timeline.Events = slices.DeleteFunc(data.Timeline.Events, func(evt *event.Event) bool {
				return evt.StateKey == nil && evt.Timestamp < mc.meta().Since
			})
			data.Ephemeral.Events = nil // receipts of chats that are not here yet
		}
		if !first && !data.Timeline.Limited && !mc.joins(data) {
			continue
		}
		portal, err := mc.Main.Bridge.GetExistingPortalByKey(ctx, portalKey(room, mc.UserLogin))
		if err != nil || portal == nil || portal.MXID == "" {
			missing = append(missing, room)
			continue
		}
		mc.UserLogin.QueueRemoteEvent(&simplevent.ChatResync{
			EventMeta:              simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: portal.PortalKey},
			GetChatInfoFunc:        mc.GetChatInfo,
			CheckNeedsBackfillFunc: func(context.Context, *database.Message) (bool, error) { return true, nil },
		})
	}
	switch {
	case !mc.meta().Populated && !mc.populating:
		mc.populating = true
		go mc.populate(ctx, last)
	case len(missing) > 0:
		go mc.makeRooms(ctx, missing)
	}
}

// joins: the account just joined the room.
func (mc *MatrixClient) joins(data *mautrix.SyncJoinedRoom) bool {
	own := func(evt *event.Event) bool {
		return evt.Type.Type == event.StateMember.Type && evt.StateKey != nil && *evt.StateKey == string(mc.meta().UserID) &&
			evt.Content.Raw["membership"] == string(event.MembershipJoin)
	}
	return slices.ContainsFunc(data.State.Events, own) || slices.ContainsFunc(data.Timeline.Events, own)
}

// populate makes every chat the account is in, the latest first. A bridge stopped halfway goes on at its next start.
func (mc *MatrixClient) populate(ctx context.Context, last map[id.RoomID]int64) {
	log := zerolog.Ctx(ctx)
	client, err := mc.remote()
	if err != nil {
		return
	}
	joined, err := client.JoinedRooms(ctx)
	if err != nil {
		log.Err(err).Msg("Failed to list the account's chats; the next start tries again")
		return
	}
	slices.SortStableFunc(joined.JoinedRooms, func(a, b id.RoomID) int { return cmp.Compare(last[b], last[a]) })
	if !mc.makeRooms(ctx, joined.JoinedRooms) {
		log.Warn().Msg("Some chats could not be made; the next start tries again")
		return
	}
	mc.meta().Populated = true
	if err = mc.UserLogin.Save(ctx); err != nil {
		log.Err(err).Msg("Failed to save that the chats were made")
	}
}

// makeRooms makes the rooms of chats that have none here; it says whether all of them worked.
func (mc *MatrixClient) makeRooms(ctx context.Context, rooms []id.RoomID) bool {
	ok := true
	ctx = mautrix.WithMaxRetries(ctx, patience)
	for _, room := range rooms {
		if ctx.Err() != nil {
			return false
		}
		if mc.isBridge(ctx, room) {
			continue
		}
		if _, idle := mc.idle.Load(room); idle {
			continue
		}
		ok = mc.ensureRoom(ctx, portalKey(room, mc.UserLogin)) == nil && ok
	}
	return ok
}

var _ bridgev2.BackfillingNetworkAPI = (*MatrixClient)(nil)

// FetchMessages reads a chat's latest messages there, back to the last one that is here. Edits and reactions are
// applied to their message; in a catch-up, those of messages that were here already are sent on as they are.
func (mc *MatrixClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if !params.Forward || params.ThreadRoot != "" {
		return &bridgev2.FetchMessagesResponse{}, nil // older history is not fetched, and threads come with the rest
	}
	client, err := mc.remote()
	if err != nil {
		return nil, err
	}
	ctx = mautrix.WithMaxRetries(ctx, patience)
	room := id.RoomID(params.Portal.ID)
	var (
		found     []*event.Event // newest first
		edits     = map[id.EventID]*event.Event{}
		reactions = map[id.EventID][]*event.Event{}
		late      []*event.Event // newest first: about messages of before
		reached   = params.AnchorMessage == nil
		waited    bool
		from      string
	)
pages:
	// A room with many edits and reactions must not be read to its beginning for the messages it lacks.
	for page := 0; page < params.Count/historyPage+10; page++ {
		resp, err := client.Messages(ctx, room, from, "", mautrix.DirectionBackward, historyFilter, historyPage)
		if err != nil {
			return nil, fmt.Errorf("failed to read the chat's history: %w", err)
		}
		for _, evt := range resp.Chunk {
			if a := params.AnchorMessage; a != nil && (messageID(evt.ID) == a.ID || evt.Timestamp < a.Timestamp.Add(-clockSkew).UnixMilli()) {
				reached = true
				break pages
			}
			if evt.Unsigned.RedactedBecause != nil {
				continue
			}
			evt.RoomID = room
			evt = mc.readable(ctx, client, evt, &waited)
			switch evt.Type {
			case event.EventMessage, event.EventSticker:
				content := evt.Content.AsMessage()
				if content.MsgType == "" && evt.Type == event.EventMessage {
					continue // redacted, on a server that does not say so
				}
				if rel := content.RelatesTo; rel != nil && rel.Type == event.RelReplace && content.NewContent != nil {
					if edits[rel.EventID] == nil {
						edits[rel.EventID] = evt
					}
					continue
				}
				found = append(found, evt)
			case event.EventEncrypted:
				found = append(found, evt)
			case event.EventReaction:
				if rel := evt.Content.AsReaction().RelatesTo; rel.EventID != "" && rel.Key != "" {
					reactions[rel.EventID] = append(reactions[rel.EventID], evt)
				}
			case event.EventRedaction:
				late = append(late, evt)
			}
			if len(found) >= params.Count {
				break pages
			}
		}
		if resp.End == "" || len(resp.Chunk) == 0 {
			reached = true
			break
		}
		from = resp.End
	}
	if !reached {
		mc.notice(ctx, room, "Some messages of this chat did not come across while the bridge was away; another Matrix app shows them.")
	}
	slices.Reverse(found)
	out := &bridgev2.FetchMessagesResponse{AggressiveDeduplication: true, Forward: true}
	for i := 0; i < len(found); i++ {
		evt := found[i]
		sender := mc.sender(evt.Sender)
		msg := &bridgev2.BackfillMessage{Sender: sender, ID: messageID(evt.ID), Timestamp: time.UnixMilli(evt.Timestamp)}
		if evt.Type == event.EventEncrypted {
			n := 1
			for i+1 < len(found) && found[i+1].Type == event.EventEncrypted {
				n, i = n+1, i+1
			}
			msg.ConvertedMessage = unreadable(n)
			out.Messages = append(out.Messages, msg)
			continue
		}
		if edit := edits[evt.ID]; edit != nil && edit.Sender == evt.Sender {
			content := *edit.Content.AsMessage().NewContent
			content.RelatesTo = evt.Content.AsMessage().RelatesTo
			evt.Content.Parsed = &content
		}
		delete(edits, evt.ID)
		intent, ok := params.Portal.GetIntentFor(ctx, sender, mc.UserLogin, bridgev2.RemoteEventMessage)
		if !ok {
			continue
		}
		if msg.ConvertedMessage, err = mc.convertMessage(ctx, params.Portal, intent, evt); err != nil {
			return nil, err
		}
		for _, r := range slices.Backward(reactions[evt.ID]) {
			key := r.Content.AsReaction().RelatesTo.Key
			msg.Reactions = append(msg.Reactions, &bridgev2.BackfillReaction{
				Timestamp: time.UnixMilli(r.Timestamp), Sender: mc.sender(r.Sender), EmojiID: networkid.EmojiID(key), Emoji: key,
				DBMetadata: &ReactionMetadata{EventID: r.ID},
			})
		}
		delete(reactions, evt.ID)
		out.Messages = append(out.Messages, msg)
	}
	if len(out.Messages) > 0 {
		unread, known := mc.unread.Load(room)
		out.MarkRead = found[len(found)-1].Sender == mc.meta().UserID || (known && unread.(int) == 0)
	}
	if params.AnchorMessage != nil {
		for _, evt := range edits {
			late = append(late, evt)
		}
		for _, evts := range reactions {
			late = append(late, evts...)
		}
		slices.SortFunc(late, func(a, b *event.Event) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
		for _, evt := range late {
			mc.pass(ctx, evt)
		}
	}
	return out, nil
}

// readable is the event decrypted, or the event itself when it was not encrypted or cannot be read.
func (mc *MatrixClient) readable(ctx context.Context, client *mautrix.Client, evt *event.Event, waited *bool) *event.Event {
	if evt.Type.Type == event.EventEncrypted.Type {
		evt.Type = event.EventEncrypted
	}
	if evt.StateKey != nil || evt.Content.ParseRaw(evt.Type) != nil || evt.Type != event.EventEncrypted {
		return evt
	}
	plain, err := client.Crypto.Decrypt(ctx, evt)
	if err != nil && evt.Timestamp >= mc.meta().Since && !*waited {
		// The key of a message sent while the bridge was away is on its way with the sync that asked for this.
		*waited = true
		content := evt.Content.AsEncrypted()
		if client.Crypto.WaitForSession(ctx, evt.RoomID, content.SenderKey, content.SessionID, keyWait) {
			plain, err = client.Crypto.Decrypt(ctx, evt)
		}
	}
	if err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Stringer("event_id", evt.ID).Msg("Undecryptable message in the history")
		return evt
	}
	plain.RoomID = evt.RoomID
	return plain
}

func unreadable(n int) *bridgev2.ConvertedMessage {
	body := "An encrypted message cannot be read here: the bridge has no key for it. Another Matrix app shows it."
	if n > 1 {
		body = fmt.Sprintf("%d encrypted messages cannot be read here: the bridge has no keys for them. Another Matrix app shows them.", n)
	}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgNotice, Body: body},
	}}}
}
