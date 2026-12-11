package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// acceptsInvites: the login's homeserver is one of accept_invites_on, a server that itself lets only people the
// owner chose reach the account (Weft Priamo's allowlist), so every invitation there is one to take.
func (mc *MatrixClient) acceptsInvites() bool {
	home := strings.TrimRight(mc.meta().Homeserver, "/")
	for _, hs := range mc.Main.Config.AcceptInvitesOn {
		if strings.TrimRight(hs, "/") == home {
			return true
		}
	}
	return false
}

// onInvites: on a homeserver of accept_invites_on an invitation is taken, and the room comes across like every
// other. Elsewhere it becomes a chat here that says who invites; the account joins when the user writes there.
func (mc *MatrixClient) onInvites(ctx context.Context, rooms map[id.RoomID]*mautrix.SyncInvitedRoom) {
	for room, data := range rooms {
		if !mc.acceptsInvites() {
			go mc.showInvite(ctx, room, data.State.Events)
			continue
		}
		client, err := mc.remote()
		if err != nil {
			return
		}
		go func() {
			if _, err := client.JoinRoomByID(ctx, room); err != nil {
				zerolog.Ctx(ctx).Warn().Err(err).Stringer("room_id", room).Msg("Failed to accept an invitation")
			}
		}()
	}
}

// showInvite makes the chat of an invitation. A stranger chooses the room's name and picture, so the picture stays there.
func (mc *MatrixClient) showInvite(ctx context.Context, room id.RoomID, state []*event.Event) {
	log := zerolog.Ctx(ctx).With().Stringer("room_id", room).Logger()
	me := mc.meta().UserID
	var inviter id.UserID
	var direct bool
	var roomName, inviterName string
	for _, evt := range state {
		if evt.StateKey == nil {
			continue
		}
		switch key := *evt.StateKey; {
		case evt.Type.Type == event.StateMember.Type && key == string(me) && evt.Content.Raw["membership"] == string(event.MembershipInvite):
			inviter = evt.Sender
			direct, _ = evt.Content.Raw["is_direct"].(bool)
		case evt.Type.Type == event.StateRoomName.Type && key == "":
			roomName, _ = evt.Content.Raw["name"].(string)
		}
	}
	if inviter == "" || inviter == me {
		return
	}
	for _, evt := range state {
		if evt.Type.Type == event.StateMember.Type && evt.StateKey != nil && *evt.StateKey == string(inviter) {
			inviterName, _ = evt.Content.Raw["displayname"].(string)
		}
	}
	members := &bridgev2.ChatMemberList{IsFull: true, TotalMemberCount: 2, MemberMap: bridgev2.ChatMemberMap{}}
	members.MemberMap.Set(bridgev2.ChatMember{EventSender: mc.sender(me), Membership: event.MembershipJoin})
	who := bridgev2.ChatMember{EventSender: mc.sender(inviter), Membership: event.MembershipJoin}
	if inviterName != "" {
		who.UserInfo = &bridgev2.UserInfo{Name: ptr.Ptr(inviterName)}
	}
	members.MemberMap.Set(who)
	info := &bridgev2.ChatInfo{Members: members, MessageRequest: ptr.Ptr(true), Type: ptr.Ptr(database.RoomTypeDefault)}
	what := "a chat"
	if direct && roomName == "" {
		info.Type, members.OtherUserID = ptr.Ptr(database.RoomTypeDM), userID(inviter)
	} else {
		info.Name = ptr.Ptr(cmpOr(roomName, cmpOr(inviterName, string(inviter))))
		if roomName != "" {
			what = fmt.Sprintf("“%s”", roomName)
		}
	}
	from := string(inviter)
	if inviterName != "" {
		from = fmt.Sprintf("%s (%s)", inviterName, inviter)
	}

	mc.roomMu.Lock()
	portal, err := mc.Main.Bridge.GetPortalByKey(ctx, portalKey(room, mc.UserLogin))
	if err == nil && portal.MXID == "" {
		err = portal.CreateMatrixRoom(ctx, mc.UserLogin, info)
	} else if err == nil {
		portal.UpdateInfo(ctx, info, mc.UserLogin, nil, time.Time{})
	}
	mc.roomMu.Unlock()
	if err != nil {
		log.Warn().Err(err).Msg("Failed to show an invitation")
		return
	}
	// A text and not a notice: servers notify nobody of a notice.
	mc.say(ctx, room, event.MsgText, fmt.Sprintf("%s invites %s to %s. Write here to accept; leave this room to decline.", from, me, what))
}

// endInvites takes away the chats of invitations that were declined in another app or taken back.
func (mc *MatrixClient) endInvites(ctx context.Context, rooms map[id.RoomID]*mautrix.SyncLeftRoom) {
	for room := range rooms {
		portal, err := mc.Main.Bridge.GetExistingPortalByKey(ctx, portalKey(room, mc.UserLogin))
		if err == nil && portal != nil && portal.MessageRequest {
			mc.removeChat(room)
		}
	}
}

// removeChat takes a chat's room here away.
func (mc *MatrixClient) removeChat(room id.RoomID) {
	mc.UserLogin.QueueRemoteEvent(&simplevent.ChatDelete{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatDelete, PortalKey: portalKey(room, mc.UserLogin)},
		OnlyForMe: true,
	})
}

var (
	_ bridgev2.MessageRequestAcceptingNetworkAPI = (*MatrixClient)(nil)
	_ bridgev2.MembershipHandlingNetworkAPI      = (*MatrixClient)(nil)
)

// HandleMatrixAcceptMessageRequest: the user wrote into an invitation's chat, so the account joins there. It runs
// before the message is sent, and what was said there before comes first.
func (mc *MatrixClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	client, err := mc.remote()
	if err != nil {
		return err
	}
	room := id.RoomID(msg.Portal.ID)
	if _, err = client.JoinRoomByID(ctx, room); err != nil {
		return failed(fmt.Errorf("the invitation could not be accepted: %s", errorText(err)))
	}
	// The sync has not told who is in the room yet, and only they get the message's key.
	if _, err = client.State(ctx, room); err != nil {
		return failed(fmt.Errorf("the chat's members could not be read: %s", errorText(err)))
	}
	if mc.backfills() {
		//lint:ignore SA1019 a resync would fill the gap only after the message being sent here
		msg.Portal.Internal().DoForwardBackfill(ctx, mc.UserLogin, nil, nil)
	}
	return nil
}

// HandleMatrixMembership: leaving a chat here leaves it there, which also declines an invitation. The bridge asks
// for it only with bridge_matrix_leave on.
func (mc *MatrixClient) HandleMatrixMembership(ctx context.Context, msg *bridgev2.MatrixMembershipChange) (*bridgev2.MatrixMembershipResult, error) {
	if !msg.Type.IsSelf {
		return nil, bridgev2.ErrMembershipNotSupported
	}
	if msg.Type.To != event.MembershipLeave {
		return nil, nil
	}
	client, err := mc.remote()
	if err != nil {
		return nil, err
	}
	room := id.RoomID(msg.Portal.ID)
	if _, err = client.LeaveRoom(ctx, room); err != nil && !errors.Is(err, mautrix.MNotFound) && !errors.Is(err, mautrix.MForbidden) {
		return nil, failed(fmt.Errorf("the chat could not be left there: %s", errorText(err)))
	}
	mc.removeChat(room)
	return nil, nil
}
