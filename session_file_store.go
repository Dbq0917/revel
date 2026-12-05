package revel

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/revel/revel/session"
)

const (
	sessionFileVersion = 1
	sessionFileSuffix  = ".session"
	sessionLockSuffix  = ".lock"
)

// sessionFileRecord is the on-disk envelope for a session. The checksum makes
// a truncated or partially written JSON object distinguishable from a valid
// record, even if the remaining bytes still happen to be valid JSON.
type sessionFileRecord struct {
	Version   int               `json:"version"`
	Checksum  string            `json:"checksum"`
	ID        string            `json:"id,omitempty"`
	UpdatedAt int64             `json:"updated_at,omitempty"`
	Values    map[string]string `json:"values"`
}

// SessionFileStore stores sessions in individual files in a directory. It is
// safe to use the same directory from more than one process on a shared
// filesystem: updates are serialized with an advisory lock and each record is
// replaced atomically.
type SessionFileStore struct {
	Path string
}

// FileSessionStore is an alias kept for callers that prefer the adjective
// first.
type FileSessionStore = SessionFileStore

var sessionFileStoreProcessLock sync.Mutex

// NewSessionFileStore creates a file-backed session store. When no path is
// supplied the configured/default session directory is used.
func NewSessionFileStore(path ...string) *SessionFileStore {
	store := &SessionFileStore{}
	if len(path) > 0 {
		store.Path = path[0]
	}
	return store
}

// NewFileSessionStore creates a file-backed session store.
func NewFileSessionStore(path ...string) *SessionFileStore {
	return NewSessionFileStore(path...)
}

// SessionPath returns the file path used for the given session id. Unsafe ids
// are hashed so a malformed cookie cannot escape the session directory.
func (store *SessionFileStore) SessionPath(id string) string {
	return filepath.Join(store.directory(), safeSessionFileID(id)+sessionFileSuffix)
}

// FilePath is an alias for SessionPath.
func (store *SessionFileStore) FilePath(id string) string {
	return store.SessionPath(id)
}

func (store *SessionFileStore) directory() string {
	if store.Path != "" {
		return store.Path
	}
	return defaultSessionStorePath()
}

// Load returns a copy of a session record. A corrupt record is removed and
// reported as missing; it never prevents other records from being used.
func (store *SessionFileStore) Load(id string) (map[string]string, bool) {
	var values map[string]string
	var exists bool
	err := store.withLock(func() error {
		var corrupt bool
		var readErr error
		values, exists, corrupt, readErr = readSessionFile(store.SessionPath(id))
		if readErr != nil {
			return readErr
		}
		if corrupt {
			sessionEngineLog.Warn("Discarding corrupt session record", "id", id, "path", store.SessionPath(id))
			if removeErr := os.Remove(store.SessionPath(id)); removeErr != nil && !os.IsNotExist(removeErr) {
				sessionEngineLog.Warn("Unable to remove corrupt session record", "path", store.SessionPath(id), "error", removeErr)
			}
			values, exists = nil, false
		}
		return nil
	})
	if err != nil {
		sessionEngineLog.Error("Unable to load session record", "id", id, "error", err)
		return nil, false
	}
	return cloneSessionValues(values), exists
}

// Save replaces a session record with the supplied values.
func (store *SessionFileStore) Save(id string, values map[string]string) error {
	return store.update(id, func(_ map[string]string, _ bool) map[string]string {
		return cloneSessionValues(values)
	})
}

// Delete removes a session record.
func (store *SessionFileStore) Delete(id string) error {
	return store.withLock(func() error {
		err := os.Remove(store.SessionPath(id))
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	})
}

// update serializes a read-modify-write cycle across goroutines and processes.
func (store *SessionFileStore) update(id string, fn func(map[string]string, bool) map[string]string) error {
	return store.withLock(func() error {
		path := store.SessionPath(id)
		values, exists, corrupt, err := readSessionFile(path)
		if err != nil {
			return err
		}
		if corrupt {
			sessionEngineLog.Warn("Discarding corrupt session record", "id", id, "path", path)
			if removeErr := os.Remove(path); removeErr != nil && !os.IsNotExist(removeErr) {
				return removeErr
			}
			values, exists = nil, false
		}

		updated := fn(cloneSessionValues(values), exists)
		if updated == nil {
			updated = map[string]string{}
		}
		if err := validateSessionValues(updated); err != nil {
			return err
		}
		return writeSessionFile(path, id, updated)
	})
}

func (store *SessionFileStore) withLock(fn func() error) error {
	dir := store.directory()
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}

	sessionFileStoreProcessLock.Lock()
	defer sessionFileStoreProcessLock.Unlock()

	lock, err := os.OpenFile(filepath.Join(dir, ".sessions"+sessionLockSuffix), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()

	if err := lockSessionFile(lock); err != nil {
		return err
	}
	defer unlockSessionFile(lock)

	return fn()
}

// readSessionFile returns corrupt=true for a record whose envelope or checksum
// cannot be verified. The caller decides whether to remove the bad file.
func readSessionFile(path string) (values map[string]string, exists bool, corrupt bool, err error) {
	data, err := ioutil.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, false, false, nil
	}
	if err != nil {
		return nil, false, false, err
	}

	var record sessionFileRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, true, true, nil
	}
	if record.Version != sessionFileVersion || record.Values == nil {
		return nil, true, true, nil
	}
	payload, err := json.Marshal(record.Values)
	if err != nil {
		return nil, true, true, nil
	}
	sum := sha256.Sum256(payload)
	if record.Checksum != hex.EncodeToString(sum[:]) {
		return nil, true, true, nil
	}
	if err := validateSessionValues(record.Values); err != nil {
		return nil, true, true, nil
	}
	return record.Values, true, false, nil
}

func writeSessionFile(path, id string, values map[string]string) error {
	payload, err := json.Marshal(values)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(payload)
	record := sessionFileRecord{
		Version:   sessionFileVersion,
		Checksum:  hex.EncodeToString(sum[:]),
		ID:        id,
		UpdatedAt: time.Now().UnixNano(),
		Values:    values,
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	tmp, err := ioutil.TempFile(dir, ".session-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}

	// Best effort: make the rename itself durable as well as the file body.
	if directory, err := os.Open(dir); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}

func validateSessionValues(values map[string]string) error {
	if objectJSON, ok := values[session.SessionObjectKeyName]; ok {
		if objectJSON == "" {
			return fmt.Errorf("empty session object map")
		}
		var objects map[string]string
		if err := json.Unmarshal([]byte(objectJSON), &objects); err != nil {
			return err
		}
	}
	return nil
}

func cloneSessionValues(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	clone := make(map[string]string, len(values))
	for key, value := range values {
		clone[key] = value
	}
	return clone
}

func safeSessionFileID(id string) string {
	if id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00") {
		return id
	}
	digest := sha256.Sum256([]byte(id))
	return hex.EncodeToString(digest[:])
}
