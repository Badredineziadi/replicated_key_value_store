package storage

import "sync"

type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// create and initialize the store
func New() *Store {
	return &Store{
		data: make(map[string]string),
	}
}
// Get returns the value and whether the key exists.
func (s *Store) Get(key string) (value string, found bool) {
    s.mu.RLock()
    defer s.mu.RUnlock()

    value, found = s.data[key]
    return
}

// Set stores or replaces a key's value.
func (s *Store) Set(key, value string) {
    s.mu.Lock()
    defer s.mu.Unlock()

    s.data[key] = value
}

// Delete removes the key. Deleting a missing key is not an error.
func (s *Store) Delete(key string) {
    s.mu.Lock()
    defer s.mu.Unlock()

    delete(s.data, key)
}