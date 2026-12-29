package storage

import (
	"fmt"
	"sync"
	"testing"
)

func TestSetGet(t *testing.T) {
	s := New()
	s.Set("a", "1")

	got, found := s.Get("a")
	if !found || got != "1" {
		t.Errorf("Get(a) = %q, %v; want %q, true", got, found, "1")
	}
}

func TestGetMissing(t *testing.T) {
	s := New()

	got, found := s.Get("nope")
	if found || got != "" {
		t.Errorf("Get(nope) = %q, %v; want empty, false", got, found)
	}
}

func TestOverwrite(t *testing.T) {
	s := New()
	s.Set("a", "1")
	s.Set("a", "2")

	if got, _ := s.Get("a"); got != "2" {
		t.Errorf("Get(a) = %q, want 2", got)
	}
}

func TestDelete(t *testing.T) {
	s := New()
	s.Set("a", "1")
	s.Set("b", "2")
	s.Delete("a")

	if _, found := s.Get("a"); found {
		t.Error("a should be gone after Delete")
	}
	if got, found := s.Get("b"); !found || got != "2" {
		t.Errorf("Delete(a) must not touch b: got %q, %v", got, found)
	}
}

func TestDeleteMissing(t *testing.T) {
	s := New()
	s.Set("a", "1")
	s.Delete("nope") // must not panic

	if got, found := s.Get("a"); !found || got != "1" {
		t.Errorf("unrelated key changed: got %q, %v", got, found)
	}
}

func TestEmptyValueIsNotMissing(t *testing.T) {
	s := New()
	s.Set("k", "")

	got, found := s.Get("k")
	if !found || got != "" {
		t.Errorf("Get(k) = %q, %v; want empty, true", got, found)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	const goroutines, iterations = 20, 200

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			own := fmt.Sprintf("own-%d", g)
			for i := 0; i < iterations; i++ {
				// a few keys shared by everyone, to force contention
				shared := fmt.Sprintf("shared-%d", i%5)
				switch i % 3 {
				case 0:
					s.Set(shared, "x")
				case 1:
					s.Get(shared)
				default:
					s.Delete(shared)
				}
				s.Set(own, fmt.Sprint(i))
			}
		}(g)
	}
	wg.Wait()

	// each goroutine's private key must hold its last write
	want := fmt.Sprint(iterations - 1)
	for g := 0; g < goroutines; g++ {
		key := fmt.Sprintf("own-%d", g)
		if got, found := s.Get(key); !found || got != want {
			t.Errorf("Get(%s) = %q, %v; want %q, true", key, got, found, want)
		}
	}
}