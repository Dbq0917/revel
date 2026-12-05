package session_test

import (
	"os"
	"strings"
	"testing"

	"github.com/revel/revel"
	"github.com/revel/revel/session"
	"github.com/stretchr/testify/assert"
)

func newFileEngine(t *testing.T) (*revel.SessionFileEngine, string) {
	t.Helper()
	session.InitSession(revel.RevelLog)
	dir := t.TempDir()
	return revel.NewSessionFileEngine(dir), dir
}

func TestFileSessionLargeDataLeavesCookieSmall(t *testing.T) {
	engine, dir := newFileEngine(t)
	assertions := assert.New(t)

	permissions := strings.Repeat("role:admin;permission:write;", 1000)
	value := session.NewSession()
	value.Set("permissions", permissions)
	value.Set("nickname", "alice")

	cookie := engine.GetCookie(value)
	assertions.Less(len(cookie.Value), 4096, "only the signed id should be in the cookie")
	assertions.NotContains(cookie.Value, "permissions")
	assertions.NotContains(cookie.Value, "admin")

	restarted := revel.NewSessionFileEngine(dir)
	restored := session.NewSession()
	restarted.DecodeCookie(revel.GoCookie(*cookie), restored)
	assertions.Equal(permissions, restored.GetDefault("permissions", nil, ""))
	assertions.Equal("alice", restored.GetDefault("nickname", nil, ""))
}

func TestFileSessionConcurrentWindowsMergeDifferentKeys(t *testing.T) {
	first, dir := newFileEngine(t)
	second := revel.NewSessionFileEngine(dir)
	assertions := assert.New(t)

	base := session.NewSession()
	base.Set("nickname", "alice")
	base.Set("avatar", "old.png")
	cookie := first.GetCookie(base)

	windowA := session.NewSession()
	windowB := session.NewSession()
	first.DecodeCookie(revel.GoCookie(*cookie), windowA)
	second.DecodeCookie(revel.GoCookie(*cookie), windowB)

	windowA.Set("nickname", "alice-new")
	windowB.Set("avatar", "new.png")
	first.GetCookie(windowA)
	second.GetCookie(windowB)

	final := session.NewSession()
	revel.NewSessionFileEngine(dir).DecodeCookie(revel.GoCookie(*cookie), final)
	assertions.Equal("alice-new", final.GetDefault("nickname", nil, ""))
	assertions.Equal("new.png", final.GetDefault("avatar", nil, ""))
}

func TestFileSessionConcurrentWindowsMergeObjectFields(t *testing.T) {
	first, dir := newFileEngine(t)
	second := revel.NewSessionFileEngine(dir)
	assertions := assert.New(t)

	base := session.NewSession()
	base.Set("profile", map[string]interface{}{
		"nickname": "alice",
		"avatar":   "old.png",
	})
	cookie := first.GetCookie(base)

	windowA := session.NewSession()
	windowB := session.NewSession()
	first.DecodeCookie(revel.GoCookie(*cookie), windowA)
	second.DecodeCookie(revel.GoCookie(*cookie), windowB)

	windowA.Set("profile", map[string]interface{}{
		"nickname": "alice-new",
		"avatar":   "old.png",
	})
	windowB.Set("profile", map[string]interface{}{
		"nickname": "alice",
		"avatar":   "new.png",
	})
	first.GetCookie(windowA)
	second.GetCookie(windowB)

	final := session.NewSession()
	revel.NewSessionFileEngine(dir).DecodeCookie(revel.GoCookie(*cookie), final)
	profile, err := final.Get("profile")
	assertions.Nil(err)
	profileMap, ok := profile.(map[string]interface{})
	assertions.True(ok)
	assertions.Equal("alice-new", profileMap["nickname"])
	assertions.Equal("new.png", profileMap["avatar"])
}

func TestFileSessionSurvivesEngineRestart(t *testing.T) {
	first, dir := newFileEngine(t)
	assertions := assert.New(t)

	value := session.NewSession()
	value.Set("half-filled-form", "draft")
	value.Set("user", "alice")
	cookie := first.GetCookie(value)

	restarted := revel.NewSessionFileEngine(dir)
	restored := session.NewSession()
	restarted.DecodeCookie(revel.GoCookie(*cookie), restored)
	assertions.Equal("draft", restored.GetDefault("half-filled-form", nil, ""))
	assertions.Equal("alice", restored.GetDefault("user", nil, ""))
}

func TestFileSessionCorruptRecordOnlyDropsThatSession(t *testing.T) {
	first, dir := newFileEngine(t)
	assertions := assert.New(t)

	bad := session.NewSession()
	bad.Set("user", "bad-user")
	bad.Set("nickname", "should-be-lost")
	badCookie := first.GetCookie(bad)

	good := session.NewSession()
	good.Set("user", "good-user")
	good.Set("nickname", "still-here")
	goodCookie := first.GetCookie(good)

	store := revel.NewSessionFileStore(dir)
	badPath := store.SessionPath(bad.ID())
	assertions.NoError(os.WriteFile(badPath, []byte(`{"version":1,"checksum":"truncated`), 0600))

	restarted := revel.NewSessionFileEngine(dir)
	badRestored := session.NewSession()
	restarted.DecodeCookie(revel.GoCookie(*badCookie), badRestored)
	assertions.Empty(badRestored)

	goodRestored := session.NewSession()
	restarted.DecodeCookie(revel.GoCookie(*goodCookie), goodRestored)
	assertions.Equal("good-user", goodRestored.GetDefault("user", nil, ""))
	assertions.Equal("still-here", goodRestored.GetDefault("nickname", nil, ""))

	_, err := os.Stat(badPath)
	assertions.True(os.IsNotExist(err), "the corrupt record should be discarded")
}

func TestFileSessionDeleteMergesWithOtherWindow(t *testing.T) {
	first, dir := newFileEngine(t)
	second := revel.NewSessionFileEngine(dir)
	assertions := assert.New(t)

	base := session.NewSession()
	base.Set("nickname", "alice")
	base.Set("temporary", "remove-me")
	cookie := first.GetCookie(base)

	windowA := session.NewSession()
	windowB := session.NewSession()
	first.DecodeCookie(revel.GoCookie(*cookie), windowA)
	second.DecodeCookie(revel.GoCookie(*cookie), windowB)

	windowA.Del("temporary")
	windowB.Set("avatar", "new.png")
	first.GetCookie(windowA)
	second.GetCookie(windowB)

	final := session.NewSession()
	revel.NewSessionFileEngine(dir).DecodeCookie(revel.GoCookie(*cookie), final)
	_, err := final.Get("temporary")
	assertions.NotNil(err)
	assertions.Equal("new.png", final.GetDefault("avatar", nil, ""))
	assertions.Equal("alice", final.GetDefault("nickname", nil, ""))
}
