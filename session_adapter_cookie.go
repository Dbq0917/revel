package revel

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/revel/revel/session"
)

type (
	// SessionCookieEngine keeps the session id in a signed cookie and stores
	// the (potentially large) session values server-side.
	SessionCookieEngine struct {
		ExpireAfterDuration time.Duration

		// Path is the directory used for server-side session records. When
		// empty the configured session path, or a default directory, is used.
		Path string
		// Dir is an alias for Path.
		Dir string

		// Store can be supplied to share records through a custom store. When
		// nil, a file store rooted at Path is used.
		Store *SessionFileStore

		storeMu sync.Mutex
		store   *SessionFileStore

		baselines sync.Map
	}

	// SessionFileEngine is the file-backed session engine. It shares the
	// implementation with SessionCookieEngine; the cookie only contains a
	// signed session id.
	SessionFileEngine = SessionCookieEngine

	sessionBaseline struct {
		id     string
		values map[string]string
	}
)

// A logger for the session engine.
var sessionEngineLog = RevelLog.New("section", "session-engine")

// Create a new instance to test.
func init() {
	RegisterSessionEngine(initCookieEngine, "revel-cookie")
	RegisterSessionEngine(initFileEngine, "revel-file")
	RegisterSessionEngine(initFileEngine, "revel-filesystem")
	RegisterSessionEngine(initFileEngine, "revel-file-store")
	RegisterSessionEngine(initFileEngine, "file")
	RegisterSessionEngine(initFileEngine, "filesystem")
}

// For testing purposes this engine is used.
func NewSessionCookieEngine() *SessionCookieEngine {
	return &SessionCookieEngine{}
}

// NewSessionFileEngine creates a session engine backed by files in path.
func NewSessionFileEngine(path ...string) *SessionFileEngine {
	engine := NewSessionCookieEngine()
	if len(path) > 0 {
		engine.Path = path[0]
	}
	return engine
}

// NewFileSessionEngine creates a file-backed session engine.
func NewFileSessionEngine(path ...string) *SessionFileEngine {
	return NewSessionFileEngine(path...)
}

// NewSessionFileEngineWithExpiration creates a file-backed session engine
// with an explicit expiration.
func NewSessionFileEngineWithExpiration(path string, expiration time.Duration) *SessionFileEngine {
	engine := NewSessionFileEngine(path)
	engine.ExpireAfterDuration = expiration
	return engine
}

// Called when the the application starts, retrieves data from the app config so cannot be run until then.
func initCookieEngine() SessionEngine {
	return newConfiguredSessionEngine()
}

func initFileEngine() SessionEngine {
	return newConfiguredSessionEngine()
}

func newConfiguredSessionEngine() *SessionCookieEngine {
	ce := &SessionCookieEngine{
		Path: configuredSessionStorePath(),
	}

	var err error
	if expiresString, ok := Config.String("session.expires"); !ok {
		ce.ExpireAfterDuration = 30 * 24 * time.Hour
	} else if expiresString == session.SessionValueName {
		ce.ExpireAfterDuration = 0
	} else if ce.ExpireAfterDuration, err = time.ParseDuration(expiresString); err != nil {
		panic(fmt.Errorf("session.expires invalid: %s", err))
	}

	return ce
}

// Decode the session id from the request and load its values from the store.
func (cse *SessionCookieEngine) Decode(c *Controller) {
	c.Session = session.NewSession()
	if cookie, err := c.Request.Cookie(CookiePrefix + session.SessionCookieSuffix); err != nil {
		return
	} else {
		cse.DecodeCookie(cookie, c.Session)
	}
}

// Encode the session server-side and set the id cookie on the controller.
func (cse *SessionCookieEngine) Encode(c *Controller) {
	c.SetCookie(cse.GetCookie(c.Session))
	cse.baselines.Delete(sessionMapKey(c.Session))
}

// SessionPath returns the server-side path for a session id.
func (cse *SessionCookieEngine) SessionPath(id string) string {
	return cse.getStore().SessionPath(id)
}

// FilePath is an alias for SessionPath.
func (cse *SessionCookieEngine) FilePath(id string) string {
	return cse.SessionPath(id)
}

// Exposed only for testing purposes.
func (cse *SessionCookieEngine) DecodeCookie(cookie ServerCookie, s session.Session) {
	for key := range s {
		delete(s, key)
	}

	id, legacy, ok := cse.decodeCookieValue(cookie.GetValue(), s)
	if !ok {
		return
	}

	if legacy {
		if s.SessionTimeoutExpiredOrMissing() {
			for key := range s {
				delete(s, key)
			}
			return
		}
		if !s.Empty() {
			cse.rememberBaseline(s, "")
		}
		return
	}

	values, exists := cse.getStore().Load(id)
	if !exists {
		// A record can be missing, or have been discarded because it was
		// corrupt. Only this identity is affected.
		return
	}

	s.Load(values)
	s[session.SessionIDKey] = id
	if s.SessionTimeoutExpiredOrMissing() {
		_ = cse.getStore().Delete(id)
		for key := range s {
			delete(s, key)
		}
		return
	}
	cse.rememberBaseline(s, id)
}

// Convert session to a signed id cookie after merging this request's changes
// into the shared server-side record.
func (cse *SessionCookieEngine) GetCookie(s session.Session) *http.Cookie {
	id := s.ID()
	ts := s.GetExpiration(cse.ExpireAfterDuration)
	if ts.IsZero() {
		s[session.TimestampKey] = session.SessionValueName
	} else {
		s[session.TimestampKey] = strconv.FormatInt(ts.Unix(), 10)
	}

	if err := cse.saveSession(id, s); err != nil {
		sessionEngineLog.Error("Unable to save session", "id", id, "error", err)
	}

	sessionCookie := &http.Cookie{
		Name:     CookiePrefix + session.SessionCookieSuffix,
		Value:    Sign(id) + "-" + id,
		Domain:   CookieDomain,
		Path:     "/",
		HttpOnly: true,
		Secure:   CookieSecure,
		SameSite: CookieSameSite,
		Expires:  ts.UTC(),
		MaxAge:   int(cse.ExpireAfterDuration.Seconds()),
	}
	return sessionCookie
}

func (cse *SessionCookieEngine) decodeCookieValue(value string, s session.Session) (id string, legacy bool, ok bool) {
	hyphen := strings.Index(value, "-")
	if hyphen == -1 || hyphen >= len(value)-1 {
		return "", false, false
	}
	sig, data := value[:hyphen], value[hyphen+1:]

	if !Verify(data, sig) {
		sessionEngineLog.Warn("Session cookie signature failed")
		return "", false, false
	}

	if unescaped, err := url.QueryUnescape(data); err == nil && isSessionID(unescaped) {
		return unescaped, false, true
	}

	// Older cookies carried the whole session in the signed cookie. Import
	// them so an upgrade does not immediately sign every user out; the next
	// response rewrites the cookie as a tiny id cookie.
	target := map[string]string{}
	ParseKeyValueCookie(data, func(key, val string) {
		target[key] = val
	})
	s.Load(target)
	return "", true, true
}

func (cse *SessionCookieEngine) saveSession(id string, s session.Session) error {
	current := s.Serialize()
	baseline, hasBaseline := cse.getBaseline(s, id)

	err := cse.getStore().update(id, func(values map[string]string, exists bool) map[string]string {
		if values == nil {
			values = map[string]string{}
		}
		if hasBaseline {
			mergeSessionValues(values, baseline, current)
		} else {
			values = cloneSessionValues(current)
		}

		// Identity and expiration are request metadata, not fields that
		// concurrent editors need to merge.
		values[session.SessionIDKey] = id
		if timestamp, ok := current[session.TimestampKey]; ok {
			values[session.TimestampKey] = timestamp
		} else {
			delete(values, session.TimestampKey)
		}
		return values
	})
	if err == nil {
		cse.rememberBaselineValues(s, id, current)
	}
	return err
}

func (cse *SessionCookieEngine) getStore() *SessionFileStore {
	cse.storeMu.Lock()
	defer cse.storeMu.Unlock()

	if cse.Store != nil {
		return cse.Store
	}
	path := cse.Path
	if path == "" {
		path = cse.Dir
	}
	if path == "" {
		path = defaultSessionStorePath()
	}
	if cse.store == nil || cse.store.Path != path {
		cse.store = NewSessionFileStore(path)
	}
	return cse.store
}

func (cse *SessionCookieEngine) rememberBaseline(s session.Session, id string) {
	cse.rememberBaselineValues(s, id, serializeSessionCopy(s))
}

func (cse *SessionCookieEngine) rememberBaselineValues(s session.Session, id string, values map[string]string) {
	cse.baselines.Store(sessionMapKey(s), sessionBaseline{
		id:     id,
		values: cloneSessionValues(values),
	})
}

func (cse *SessionCookieEngine) getBaseline(s session.Session, id string) (map[string]string, bool) {
	stored, ok := cse.baselines.Load(sessionMapKey(s))
	if !ok {
		return nil, false
	}
	baseline := stored.(sessionBaseline)
	if baseline.id != id {
		return nil, false
	}
	return cloneSessionValues(baseline.values), true
}

func sessionMapKey(s session.Session) uintptr {
	return reflect.ValueOf(s).Pointer()
}

func serializeSessionCopy(s session.Session) map[string]string {
	copy := make(session.Session, len(s))
	for key, value := range s {
		copy[key] = value
	}
	return copy.Serialize()
}

func mergeSessionValues(destination, baseline, current map[string]string) {
	for key, value := range current {
		if isSessionMetadataKey(key) {
			continue
		}
		if previous, ok := baseline[key]; !ok || previous != value {
			destination[key] = value
		}
	}
	for key := range baseline {
		if isSessionMetadataKey(key) {
			continue
		}
		if _, ok := current[key]; !ok {
			delete(destination, key)
		}
	}

	mergeSessionObjects(destination, baseline, current)
}

func mergeSessionObjects(destination, baseline, current map[string]string) {
	baselineObjects := parseSessionObjects(baseline[session.SessionObjectKeyName])
	currentObjects := parseSessionObjects(current[session.SessionObjectKeyName])
	destinationObjects := parseSessionObjects(destination[session.SessionObjectKeyName])

	for key, value := range currentObjects {
		if previous, ok := baselineObjects[key]; !ok || previous != value {
			if previous, hadPrevious := baselineObjects[key]; hadPrevious {
				if stored, hadStored := destinationObjects[key]; hadStored {
					if merged, ok := mergeJSONObjects(previous, stored, value); ok {
						destinationObjects[key] = merged
						continue
					}
				}
			}
			destinationObjects[key] = value
		}
	}
	for key := range baselineObjects {
		if _, ok := currentObjects[key]; !ok {
			delete(destinationObjects, key)
		}
	}

	if len(destinationObjects) == 0 {
		delete(destination, session.SessionObjectKeyName)
		return
	}
	if data, err := json.Marshal(destinationObjects); err == nil {
		destination[session.SessionObjectKeyName] = string(data)
	}
}

// mergeJSONObjects applies only the changes between base and current to the
// value already in the store. Two windows editing different fields of the
// same object therefore both survive.
func mergeJSONObjects(baseJSON, storedJSON, currentJSON string) (string, bool) {
	var base, stored, current interface{}
	if err := json.Unmarshal([]byte(baseJSON), &base); err != nil {
		return "", false
	}
	if err := json.Unmarshal([]byte(storedJSON), &stored); err != nil {
		return "", false
	}
	if err := json.Unmarshal([]byte(currentJSON), &current); err != nil {
		return "", false
	}
	baseObject, ok := base.(map[string]interface{})
	if !ok {
		return "", false
	}
	storedObject, ok := stored.(map[string]interface{})
	if !ok {
		return "", false
	}
	currentObject, ok := current.(map[string]interface{})
	if !ok {
		return "", false
	}
	mergeJSONValue(storedObject, baseObject, currentObject)
	data, err := json.Marshal(storedObject)
	if err != nil {
		return "", false
	}
	return string(data), true
}

func mergeJSONValue(stored, base, current map[string]interface{}) {
	for key, value := range current {
		previous, existed := base[key]
		if existed && reflect.DeepEqual(previous, value) {
			continue
		}

		if storedObject, ok := stored[key].(map[string]interface{}); ok {
			previousObject, previousIsObject := previous.(map[string]interface{})
			currentObject, currentIsObject := value.(map[string]interface{})
			if currentIsObject && currentObject != nil && (!existed || previousIsObject && previousObject != nil) {
				if !existed {
					previousObject = map[string]interface{}{}
				}
				mergeJSONValue(storedObject, previousObject, currentObject)
				continue
			}
		}
		stored[key] = value
	}
	for key := range base {
		if _, ok := current[key]; !ok {
			delete(stored, key)
		}
	}
}

func parseSessionObjects(value string) map[string]string {
	objects := map[string]string{}
	if value == "" {
		return objects
	}
	if err := json.Unmarshal([]byte(value), &objects); err != nil {
		sessionEngineLog.Warn("Unable to parse session object map", "error", err)
		return map[string]string{}
	}
	return objects
}

func isSessionMetadataKey(key string) bool {
	return key == session.SessionIDKey ||
		key == session.TimestampKey ||
		key == session.SessionObjectKeyName ||
		key == session.SessionMapKeyName
}

func isSessionID(id string) bool {
	if id == "" || len(id) > 256 || id == "." || id == ".." {
		return false
	}
	if strings.ContainsAny(id, "/\\\x00") {
		return false
	}
	for _, char := range id {
		switch {
		case char >= 'a' && char <= 'z':
		case char >= 'A' && char <= 'Z':
		case char >= '0' && char <= '9':
		case char == '-', char == '_', char == '.':
		default:
			return false
		}
	}
	return true
}

func configuredSessionStorePath() string {
	if Config == nil {
		return ""
	}
	for _, key := range []string{
		"session.path",
		"session.dir",
		"session.store.path",
		"session.storage.path",
	} {
		if value, ok := Config.String(key); ok && strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func defaultSessionStorePath() string {
	if path := configuredSessionStorePath(); path != "" {
		return path
	}
	if BasePath != "" {
		return filepath.Join(BasePath, ".sessions")
	}
	prefix := CookiePrefix
	if prefix == "" {
		prefix = "revel"
	}
	return filepath.Join(os.TempDir(), prefix+"-sessions")
}
