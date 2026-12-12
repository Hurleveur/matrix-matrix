package e2e

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// TestRoomBot is a room bot that reads an encrypted room through the bridge: its account there signs in with
// the token flow under a local account of its own (bot_axela), beside the owner's login to the same room.
// What the bot relies on: portals of its own, history older than its sign-in, the ghost of whoever writes,
// and a plain reply in a thread that leaves encrypted, still in the thread.
func TestRoomBot(t *testing.T) {
	e := setupWith(t, func(string) string { return withBackfill }) // as Pronis runs it: rooms joined before come over
	bea := e.bea
	ctx := context.Background()
	if _, done, err := e.login(); err != nil || done.Type != "complete" {
		t.Fatalf("owner sign-in: %v %+v", err, done)
	}

	ax := &mx{t: t, base: e.remoteURL, events: map[string][]map[string]any{}, ephemeral: map[string][]map[string]any{}}
	ax.register("axela", e.remoteTok)
	room, err := bea.client.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "private_chat", InitialState: encryptedRoom(),
		Invite: []id.UserID{id.UserID("@alex:" + remote), id.UserID(ax.userID)}})
	must(t, err)
	// What `hai-texting matrix bot-login` does first: the bot's own token joins the listed room there.
	must(t, ax.call("POST", "/_matrix/client/v3/join/"+url.PathEscape(string(room.RoomID)), map[string]any{}, nil))
	if !until(wait, func() bool { return e.there.joined(string(room.RoomID)) }) {
		t.Fatal("the owner's account there never joined")
	}
	bea.send(room.RoomID, event.EventMessage, text("before the bot signed in"))

	bot := &mx{t: t, base: e.localURL, events: map[string][]map[string]any{}, ephemeral: map[string][]map[string]any{}, stop: make(chan struct{})}
	bot.register("bot_axela", e.regToken)
	go bot.syncLoop()
	t.Cleanup(func() { close(bot.stop) })
	first, done := &loginStep{}, &loginStep{}
	must(t, e.provisionAs(bot.userID, "POST", "/v3/login/start/token", map[string]any{}, first))
	must(t, e.provisionAs(bot.userID, "POST", "/v3/login/step/"+first.LoginID+"/"+first.StepID+"/user_input",
		map[string]string{"homeserver": e.remoteURL, "token": ax.token}, done))
	if done.Type != "complete" {
		t.Fatalf("bot sign-in: %+v", done)
	}
	botLogin := "axela:" + remote
	since, err := strconv.ParseInt(e.query("SELECT json_extract(metadata, '$.since') FROM user_login WHERE user_mxid = ?", bot.userID), 10, 64)
	if err != nil || since <= 0 {
		t.Fatalf("the bot's login has no since: %v", err)
	}

	portalOf := func(login string) string {
		return e.query("SELECT mxid FROM portal WHERE id = ? AND receiver = ? AND mxid IS NOT NULL", string(room.RoomID), login)
	}
	var mine string
	if !until(wait, func() bool { mine = portalOf(botLogin); return mine != "" && bot.joined(mine) }) {
		t.Fatalf("no portal of the bot's own that it joined: %q", mine)
	}
	owners := portalOf("alex:" + remote)
	if owners == "" || owners == mine {
		t.Errorf("the owner's portal %q is not apart from the bot's %q", owners, mine)
	}
	if e.c.joined(mine) {
		t.Error("the owner was let into the bot's portal")
	}

	call := bea.send(room.RoomID, event.EventMessage, text("@axela what time is it"))
	var got map[string]any
	if !until(wait, func() bool { got = bot.find(mine, isBody("@axela what time is it")); return got != nil }) {
		t.Fatal("the call never reached the bot's portal")
	}
	if got["sender"] != ghost(string(bea.client.UserID)) {
		t.Errorf("the call came from %v, not Bea's ghost", got["sender"])
	}
	// History: whatever the portal holds from before the sign-in keeps its time there, under since.
	for _, evt := range bot.roomEvents(mine) {
		ts, _ := evt["origin_server_ts"].(float64)
		message := evt["type"] == "m.room.message" || evt["type"] == "m.room.encrypted"
		if message && evt["sender"] == ghost(string(bea.client.UserID)) && int64(ts) >= since && evt["event_id"] != got["event_id"] {
			t.Errorf("a %v of Bea's at or after since that is not the call", evt["type"])
		}
	}
	if old := bot.find(mine, isBody("before the bot signed in")); old != nil {
		if ts, _ := old["origin_server_ts"].(float64); int64(ts) >= since {
			t.Error("the message from before the sign-in came over stamped after it")
		}
	}

	parent := got["event_id"].(string)
	bot.send(mine, "m.room.message", map[string]any{"msgtype": "m.text", "body": "the answer",
		"m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": parent, "is_falling_back": true,
			"m.in_reply_to": map[string]any{"event_id": parent}}})
	var answer *event.Event
	if !until(wait, func() bool {
		answer = bea.find(func(evt *event.Event) bool { return evt.Sender == id.UserID(ax.userID) && body("the answer")(evt) })
		return answer != nil
	}) {
		t.Fatal("the answer never reached Bea")
	}
	if !answer.Mautrix.WasEncrypted {
		t.Error("the answer reached the encrypted room unencrypted")
	}
	if p := answer.Content.AsMessage().RelatesTo.GetThreadParent(); p != call {
		t.Errorf("the answer is in thread %q, not the call's %q", p, call)
	}

	// The room bot's own readers (texting surface/messages/bot_bridge.py) run against this database.
	if keep := os.Getenv("E2E_KEEP_DB"); keep != "" {
		e.exec("VACUUM INTO '" + filepath.Join(keep, "bridge.db") + "'")
	}
}
