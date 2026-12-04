package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
	ws "github.com/soulteary/owlcron/websocket"
	"go.uber.org/zap"
)

func TestBrowserBroadcastKeepsScopedCatalogAndQueueRows(t *testing.T) {
	e := jobTestEngine(t)
	for _, event := range []*types.Event{
		{ID: "visible", Category: "allowed", Target: "workers"},
		{ID: "private", Category: "hidden", Target: "elsewhere"},
	} {
		if err := e.scheduler.AddEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	e.state.Cursors["visible"] = 10
	e.state.Cursors["private"] = 20
	h := NewWebSocketHandler(e, zap.NewNop())
	privileges := types.Privileges{"cat_limit": true, "cat_allowed": true, "grp_limit": true, "grp_workers": true}
	key := &types.APIKey{ID: "browser-view", Key: "local-catalog-key", Title: "Fixture browser", Enabled: true, Privileges: privileges}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	client := &ws.Client{ID: "browser-fixture"}
	client.SetAuthentication(key.Title, false, false, privileges, "api_key", key.Key, 0)
	source := map[string]any{
		"categories":    []any{map[string]string{"id": "allowed"}, map[string]string{"id": "hidden"}},
		"server_groups": []any{map[string]string{"id": "workers"}, map[string]string{"id": "elsewhere"}},
		"event_queue":   map[string]int{"visible": 1, "private": 2},
		"schedule":      []*types.Event{{ID: "visible", Category: "allowed", Target: "workers"}, {ID: "private", Category: "hidden", Target: "elsewhere"}},
		"state":         e.state,
	}
	view, ok := h.FilterBroadcast(client, "update", source)
	if !ok {
		t.Fatal("valid browser subscription was filtered entirely")
	}
	assertBrowserCatalogScope(t, view)
	if len(source["categories"].([]any)) != 2 || len(source["event_queue"].(map[string]int)) != 2 || len(e.state.Cursors) != 2 {
		t.Fatal("filtering mutated the source snapshot")
	}
}

func assertBrowserCatalogScope(t *testing.T, view any) {
	t.Helper()
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Categories []types.Category    `json:"categories"`
		Groups     []types.ServerGroup `json:"server_groups"`
		Events     []types.Event       `json:"schedule"`
		Queue      map[string]int      `json:"event_queue"`
		State      types.State         `json:"state"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Categories) != 1 || got.Categories[0].ID != "allowed" || len(got.Groups) != 1 || got.Groups[0].ID != "workers" {
		t.Fatalf("filtered catalog = %v %v", got.Categories, got.Groups)
	}
	if len(got.Events) != 1 || got.Events[0].ID != "visible" || len(got.Queue) != 1 || got.Queue["visible"] != 1 {
		t.Fatalf("filtered jobs = %v %v", got.Events, got.Queue)
	}
	if len(got.State.Cursors) != 1 || got.State.Cursors["visible"] != 10 {
		t.Fatalf("filtered clock state = %v", got.State.Cursors)
	}
}

func TestBrowserBroadcastRechecksServerSideCredentials(t *testing.T) {
	e := jobTestEngine(t)
	h := NewWebSocketHandler(e, zap.NewNop())
	p := types.Privileges{"cat_limit": true, "cat_allowed": true}
	user := &types.User{ID: "browser-user", Username: "viewer", Enabled: true, Privileges: p}
	if err := e.SaveUserToStorage(user); err != nil {
		t.Fatal(err)
	}
	session := &types.Session{ID: "local-ws-session", UserID: user.ID, Expires: time.Now().Add(time.Minute).Unix()}
	if err := e.SaveSessionToStorage(session); err != nil {
		t.Fatal(err)
	}
	client := &ws.Client{ID: "session-client"}
	client.SetAuthentication(user.Username, false, false, p, "session", session.ID, session.Expires)
	if _, ok := h.FilterBroadcast(client, "update", map[string]any{"event": map[string]string{"category": "allowed"}}); !ok {
		t.Fatal("valid session did not receive current event")
	}
	if err := e.DeleteSessionFromStorage(session.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.FilterBroadcast(client, "update", map[string]string{"message": "new event"}); ok || client.IsAuthenticated() {
		t.Fatal("revoked session still received broadcast")
	}
	client.SetAuthentication(user.Username, false, false, p, "session", session.ID, time.Now().Add(-time.Minute).Unix())
	if _, ok := h.FilterBroadcast(client, "update", map[string]string{"message": "new event"}); ok || client.IsAuthenticated() {
		t.Fatal("expired client credentials remained current")
	}
}
