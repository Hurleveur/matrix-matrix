package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const withBackfill = "backfill:\n    enabled: true\n    max_initial_messages: 50\n    max_catchup_messages: 500\n"

func encryptedRoom() []*event.Event {
	return []*event.Event{{Type: event.StateEncryption, Content: event.Content{Parsed: &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1}}}}
}

func text(body string) *event.MessageEventContent {
	return &event.MessageEventContent{MsgType: event.MsgText, Body: body}
}

// secure sets an account up like Element does: cross-signing keys and a key backup behind one recovery key.
func (f *friend) secure(password string) (recoveryKey string) {
	ctx := context.Background()
	recoveryKey, _, err := f.mach.GenerateAndUploadCrossSigningKeysWithPassword(ctx, password, "")
	must(f.t, err)
	must(f.t, f.mach.SignOwnDevice(ctx, f.mach.OwnIdentity()))
	must(f.t, f.mach.SignOwnMasterKey(ctx))
	keyID, data, err := f.mach.SSSS.GetDefaultKeyData(ctx)
	must(f.t, err)
	key, err := data.VerifyRecoveryKey(keyID, recoveryKey)
	must(f.t, err)
	backupKey, err := backup.NewMegolmBackupKey()
	must(f.t, err)
	must(f.t, f.mach.SSSS.SetEncryptedAccountData(ctx, event.AccountDataMegolmBackupKey, backupKey.Bytes(), key))
	pub := id.Ed25519(b64(backupKey.PublicKey().Bytes()))
	version, err := f.client.CreateKeyBackupVersion(ctx, &mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData]{
		Algorithm: id.KeyBackupAlgorithmMegolmBackupV1, AuthData: backup.MegolmAuthData{PublicKey: pub},
	})
	must(f.t, err)
	sessions, err := f.mach.CryptoStore.GetAllGroupSessions(ctx).AsList()
	must(f.t, err)
	if len(sessions) == 0 {
		f.t.Fatal("no keys to back up")
	}
	for _, s := range sessions {
		exported, err := s.Internal.Export(s.Internal.FirstKnownIndex())
		must(f.t, err)
		enc, err := backup.EncryptSessionData(backupKey, backup.MegolmSessionData{
			Algorithm: id.AlgorithmMegolmV1, ForwardingKeyChain: []string{}, SenderKey: s.SenderKey,
			SenderClaimedKeys: backup.SenderClaimedKeys{Ed25519: s.SigningKey}, SessionKey: string(exported),
		})
		must(f.t, err)
		raw, _ := json.Marshal(enc)
		_, err = f.client.PutKeysInBackupForRoomAndSession(ctx, version.Version, s.RoomID, s.ID(), &mautrix.ReqKeyBackupData{SessionData: raw})
		must(f.t, err)
	}
	return recoveryKey
}

// submit answers the step a sign-in is at.
func (e *env) submit(at *loginStep, input map[string]string) (*loginStep, error) {
	next := &loginStep{}
	err := e.provision("POST", "/v3/login/step/"+at.LoginID+"/"+at.StepID+"/user_input", input, next)
	return next, err
}

// bodies are the messages of a room here, in order, without the bridge's notices.
func (c *mx) bodies(room string) (out []string) {
	for _, evt := range c.roomEvents(room) {
		if evt["type"] == "m.room.message" && str(evt, "content", "msgtype") == "m.text" && str(evt, "content", "m.relates_to", "rel_type") != "m.replace" {
			out = append(out, str(evt, "content", "body"))
		}
	}
	return out
}

// portal is the room here of a room there, or "".
func (e *env) portal(room id.RoomID) string {
	return e.query("SELECT COALESCE(MAX(mxid), '') FROM portal WHERE id=?", string(room))
}

func (e *env) portalCount(room id.RoomID) string {
	return e.query("SELECT COUNT(*) FROM portal WHERE id=? AND mxid IS NOT NULL AND mxid<>''", string(room))
}

func (e *env) connected(t *testing.T) {
	t.Helper()
	if !until(wait, func() bool { _, s := e.state(); return s == "CONNECTED" }) {
		t.Fatal("not connected")
	}
}

func (f *friend) membership(room id.RoomID, user id.UserID) event.Membership {
	var content event.MemberEventContent
	_ = f.client.StateEvent(context.Background(), room, event.StateMember, string(user), &content)
	return content.Membership
}

// TestHistory: an account that was used for a while is signed in with its recovery key. Its device is verified, every
// chat is here with its last messages, encrypted ones too, and a gap while the bridge was away is filled.
func TestHistory(t *testing.T) {
	e := setupWith(t, func(string) string { return withBackfill })
	c, bea, ctx := e.c, e.bea, context.Background()
	alexThere := id.UserID("@alex:" + remote)
	phone := newDevice(t, e.dir, e.remoteURL, "alex")

	room := func(req *mautrix.ReqCreateRoom) id.RoomID {
		req.Preset, req.Invite = "trusted_private_chat", []id.UserID{alexThere}
		created, err := bea.client.CreateRoom(ctx, req)
		must(t, err)
		if !until(wait, func() bool { return bea.membership(created.RoomID, alexThere) == event.MembershipJoin }) {
			t.Fatal("the account never joined there")
		}
		return created.RoomID
	}
	dm := room(&mautrix.ReqCreateRoom{IsDirect: true, InitialState: encryptedRoom()})
	project := room(&mautrix.ReqCreateRoom{Name: "Project"})
	quiet := room(&mautrix.ReqCreateRoom{Name: "Quiet"})
	space := room(&mautrix.ReqCreateRoom{Name: "Space", CreationContent: map[string]any{"type": "m.space"}})
	bridgeKey := "x"
	bridged := room(&mautrix.ReqCreateRoom{Name: "Bridged", InitialState: []*event.Event{{Type: event.StateBridge, StateKey: &bridgeKey,
		Content: event.Content{Raw: map[string]any{"protocol": map[string]any{"id": "whatsapp"}}}}}})

	first := bea.send(dm, event.EventMessage, text("one"))
	second := bea.send(dm, event.EventMessage, text("two"))
	gone := bea.send(dm, event.EventMessage, text("taken back"))
	bea.send(dm, event.EventMessage, text("three"))
	bea.send(dm, event.EventMessage, &event.MessageEventContent{MsgType: event.MsgText, Body: "* two, corrected",
		NewContent: text("two, corrected"), RelatesTo: (&event.RelatesTo{}).SetReplace(second)})
	bea.send(dm, event.EventReaction, &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: first, Key: "👍"}})
	_, err := bea.client.RedactEvent(ctx, dm, gone)
	must(t, err)
	bea.send(project, event.EventMessage, text("project news"))
	if !until(wait, func() bool { return phone.find(body("three")) != nil }) {
		t.Fatal("the phone there cannot read the messages")
	}
	recoveryKey := phone.secure("test-password-alex")
	time.Sleep(1100 * time.Millisecond) // the sign-in is clearly later than the history

	t.Run("the recovery key verifies the device", func(t *testing.T) {
		_, step, err := e.login()
		must(t, err)
		if step.Type != "user_input" || len(step.Input.Fields) != 1 || step.Input.Fields[0].ID != "recovery_key" {
			t.Fatalf("the sign-in does not ask for the recovery key: %+v", step)
		}
		time.Sleep(2 * time.Second)
		if e.portal(dm) != "" {
			t.Error("chats came before the recovery key was answered")
		}
		again, err := e.submit(step, map[string]string{"recovery_key": "EsTc wrong key"})
		if err != nil || again.StepID != step.StepID {
			t.Fatalf("a wrong key does not ask again: %v %+v", err, again)
		}
		done, err := e.submit(again, map[string]string{"recovery_key": recoveryKey})
		if err != nil || done.Type != "complete" {
			t.Fatalf("sign-in did not complete: %v %+v", err, done)
		}
		e.connected(t)
		var devices struct {
			Devices []struct {
				ID   id.DeviceID `json:"device_id"`
				Name string      `json:"display_name"`
			} `json:"devices"`
		}
		must(t, e.there.call("GET", "/_matrix/client/v3/devices", nil, &devices))
		keys, err := phone.client.QueryKeys(ctx, &mautrix.ReqQueryKeys{DeviceKeys: mautrix.DeviceKeysRequest{alexThere: {}}})
		must(t, err)
		selfSigning := id.KeyID("")
		for k := range keys.SelfSigningKeys[alexThere].Keys {
			selfSigning = k
		}
		checked := false
		for _, d := range devices.Devices {
			if d.Name == "Matrix bridge" {
				checked = true
				if _, ok := keys.DeviceKeys[alexThere][d.ID].Signatures[alexThere][selfSigning]; !ok || selfSigning == "" {
					t.Error("the bridge's device is not signed by the account's self-signing key")
				}
			}
		}
		if !checked {
			t.Error("no device of the bridge there")
		}
		if strings.Contains(e.query("SELECT group_concat(metadata) FROM user_login"), recoveryKey[:9]) {
			t.Error("the recovery key was stored")
		}
	})

	t.Run("every chat is here with its last messages", func(t *testing.T) {
		if !until(wait, func() bool {
			return e.query("SELECT metadata FROM user_login") != "" && strings.Contains(e.query("SELECT metadata FROM user_login"), `"populated":true`)
		}) {
			t.Fatal("the chats were never all made")
		}
		here := e.portal(dm)
		if here == "" || !until(wait, func() bool { return len(c.bodies(here)) >= 3 }) {
			t.Fatalf("the DM's history did not come: %v", c.bodies(here))
		}
		if got := c.bodies(here); !slices.Equal(got, []string{"one", "two, corrected", "three"}) {
			t.Errorf("history here: %v", got)
		}
		one := c.find(here, isBody("one"))
		if one["sender"] != ghost(string(bea.client.UserID)) {
			t.Errorf("sender %v", one["sender"])
		}
		there := bea.find(body("one"))
		if ts, _ := one["origin_server_ts"].(float64); int64(ts) != there.Timestamp {
			t.Errorf("sent at %v there, %v here", there.Timestamp, one["origin_server_ts"])
		}
		if !until(wait, func() bool {
			return c.find(here, func(evt map[string]any) bool {
				return evt["type"] == "m.reaction" && str(evt, "content", "m.relates_to", "event_id") == one["event_id"]
			}) != nil
		}) {
			t.Error("the reaction did not come")
		}
		if got := c.bodies(e.portal(project)); !slices.Equal(got, []string{"project news"}) {
			t.Errorf("project here: %v", got)
		}
		if e.portalCount(quiet) != "1" {
			t.Error("a chat without messages is missing")
		}
		if e.portalCount(space) != "0" || e.portalCount(bridged) != "0" {
			t.Error("a space or a room that is a bridge there came across")
		}
	})

	t.Run("a gap is filled", func(t *testing.T) {
		here := e.portal(dm)
		e.stopBridge()
		want := c.bodies(here)
		for i := range 35 { // more than the 20 one sync carries
			bea.send(dm, event.EventMessage, text(fmt.Sprintf("while away %d", i)))
			want = append(want, fmt.Sprintf("while away %d", i))
		}
		bea.send(dm, event.EventReaction, &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: second, Key: "🎉"}})
		e.startBridge()
		if !until(wait, func() bool { return len(c.bodies(here)) >= len(want) }) {
			t.Errorf("%d messages here, want %d", len(c.bodies(here)), len(want))
		}
		time.Sleep(2 * time.Second) // what would come twice comes now
		if got := c.bodies(here); !slices.Equal(got, want) {
			t.Errorf("after the gap: %v", got)
		}
		if c.find(here, isBody("did not come across")) != nil {
			t.Error("a filled gap still says messages are missing")
		}
		if !until(wait, func() bool {
			return c.find(here, func(evt map[string]any) bool { return str(evt, "content", "m.relates_to", "key") == "🎉" }) != nil
		}) {
			t.Error("a reaction to an older message was lost in the gap")
		}
	})

	t.Run("a chat joined from another app comes too", func(t *testing.T) {
		later := room(&mautrix.ReqCreateRoom{Name: "Later"})
		if !until(wait, func() bool { return e.portalCount(later) == "1" }) {
			t.Error("the chat is not here")
		}
	})

	t.Run("signing out leaves the chats there", func(t *testing.T) {
		login, _ := e.state()
		must(t, e.provision("POST", "/v3/logout/"+url.PathEscape(login), map[string]any{}, nil))
		if !until(wait, func() bool { return !c.joined(e.portal(dm)) }) {
			t.Error("the room here stayed")
		}
		time.Sleep(time.Second)
		for _, r := range []id.RoomID{dm, project, quiet} {
			if bea.membership(r, alexThere) != event.MembershipJoin {
				t.Error("signing out of the bridge left a chat there")
			}
		}
	})
}

// TestNoRecoveryKey: the recovery key is skipped. The chats still come; what cannot be read is one note, not fifty.
func TestNoRecoveryKey(t *testing.T) {
	e := setupWith(t, func(string) string { return withBackfill })
	bea, ctx := e.bea, context.Background()
	alexThere := id.UserID("@alex:" + remote)
	phone := newDevice(t, e.dir, e.remoteURL, "alex")
	created, err := bea.client.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "trusted_private_chat", IsDirect: true,
		Invite: []id.UserID{alexThere}, InitialState: encryptedRoom()})
	must(t, err)
	if !until(wait, func() bool { return bea.membership(created.RoomID, alexThere) == event.MembershipJoin }) {
		t.Fatal("the account never joined there")
	}
	for i := range 5 {
		bea.send(created.RoomID, event.EventMessage, text(fmt.Sprintf("old %d", i)))
	}
	if !until(wait, func() bool { return phone.find(body("old 4")) != nil }) {
		t.Fatal("the phone there cannot read the messages")
	}
	phone.secure("test-password-alex")
	time.Sleep(1100 * time.Millisecond)
	_, step, err := e.login()
	must(t, err)
	done, err := e.submit(step, map[string]string{"recovery_key": ""})
	if err != nil || done.Type != "complete" {
		t.Fatalf("the recovery key cannot be skipped: %v %+v", err, done)
	}
	e.connected(t)
	if !until(wait, func() bool { return e.portalCount(created.RoomID) == "1" }) {
		t.Fatal("the chat is not here")
	}
	bea.send(created.RoomID, event.EventMessage, text("new and readable"))
	if !until(wait, func() bool { return slices.Equal(e.c.bodies(e.portal(created.RoomID)), []string{"new and readable"}) }) {
		t.Errorf("messages here: %v", e.c.bodies(e.portal(created.RoomID)))
	}
	notes := countWhere(e.c.roomEvents(e.portal(created.RoomID)), isBody("cannot be read here"))
	if notes != 1 {
		t.Errorf("%d notes about unreadable messages, want 1", notes)
	}
}

// TestInvitationsShown: off the accept list an invitation is a chat here; writing accepts it, leaving declines it.
func TestInvitationsShown(t *testing.T) {
	e := setupWith(t, func(string) string { return withBackfill })
	c, bea, ctx := e.c, e.bea, context.Background()
	alexThere := id.UserID("@alex:" + remote)
	e.there.noJoin.Store(true)
	invite := func(req *mautrix.ReqCreateRoom) id.RoomID {
		req.Preset, req.Invite = "private_chat", []id.UserID{alexThere}
		created, err := bea.client.CreateRoom(ctx, req)
		must(t, err)
		return created.RoomID
	}
	note := func(t *testing.T, room id.RoomID) string {
		t.Helper()
		if !until(wait, func() bool { p := e.portal(room); return p != "" && c.find(p, isBody("invite")) != nil }) {
			t.Fatal("the invitation is not here")
		}
		return e.portal(room)
	}
	dm := invite(&mautrix.ReqCreateRoom{IsDirect: true, InitialState: encryptedRoom()}) // waiting since before the sign-in
	if _, done, err := e.login(); err != nil || done.Type != "complete" {
		t.Fatalf("login: %v %+v", err, done)
	}
	e.connected(t)

	t.Run("writing accepts", func(t *testing.T) {
		here := note(t, dm)
		if bea.membership(dm, alexThere) != event.MembershipInvite {
			t.Fatal("the invitation was accepted on its own")
		}
		said := c.find(here, isBody("invite"))
		if !strings.Contains(str(said, "content", "body"), string(bea.client.UserID)) {
			t.Error("the note does not name who invites")
		}
		if str(said, "content", "msgtype") != "m.text" {
			t.Error("a notice notifies nobody")
		}
		bea.send(dm, event.EventMessage, text("are you there?"))
		c.send(here, "m.room.message", map[string]any{"msgtype": "m.text", "body": "yes, hello"})
		var got *event.Event
		if !until(wait, func() bool { got = bea.find(body("yes, hello")); return got != nil }) {
			t.Fatal("the answer never arrived there")
		}
		if !got.Mautrix.WasEncrypted {
			t.Error("the answer went out unencrypted")
		}
		if bea.membership(dm, alexThere) != event.MembershipJoin {
			t.Error("not joined there")
		}
		if !until(wait, func() bool { return c.find(here, isBody("are you there?")) != nil }) {
			t.Error("what was written before accepting did not come")
		}
		bea.send(dm, event.EventMessage, text("good"))
		if !until(wait, func() bool { return c.find(here, isBody("good")) != nil }) {
			t.Error("the chat does not go on")
		}
		if n := countWhere(c.roomEvents(here), isBody("yes, hello")); n != 1 {
			t.Errorf("the answer is here %d times", n)
		}
		if !until(wait, func() bool { return e.query("SELECT message_request FROM portal WHERE id=?", string(dm)) == "false" }) {
			t.Error("still marked as an invitation")
		}
	})

	t.Run("leaving declines", func(t *testing.T) {
		room := invite(&mautrix.ReqCreateRoom{Name: "Spam"})
		here := note(t, room)
		must(t, c.call("POST", "/_matrix/client/v3/rooms/"+url.PathEscape(here)+"/leave", map[string]any{}, nil))
		if !until(wait, func() bool { return bea.membership(room, alexThere) == event.MembershipLeave }) {
			t.Error("the invitation was not declined there")
		}
		_, err := bea.client.InviteUser(ctx, room, &mautrix.ReqInviteUser{UserID: alexThere})
		must(t, err)
		if !until(wait, func() bool { p := e.portal(room); return p != "" && p != here && c.joined(p) }) {
			t.Error("a second invitation to the same room is not here")
		}
	})

	t.Run("an invitation taken back goes", func(t *testing.T) {
		room := invite(&mautrix.ReqCreateRoom{Name: "Mistake"})
		here := note(t, room)
		_, err := bea.client.KickUser(ctx, room, &mautrix.ReqKickUser{UserID: alexThere})
		must(t, err)
		if !until(wait, func() bool { return !c.joined(here) }) {
			t.Error("the room here stayed")
		}
	})

	t.Run("leaving a chat leaves it there", func(t *testing.T) {
		must(t, c.call("POST", "/_matrix/client/v3/rooms/"+url.PathEscape(e.portal(dm))+"/leave", map[string]any{}, nil))
		if !until(wait, func() bool { return bea.membership(dm, alexThere) == event.MembershipLeave }) {
			t.Error("still in the chat there")
		}
	})
}
