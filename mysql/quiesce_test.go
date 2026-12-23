package mysql

import (
	"runtime"
	"testing"
	"time"
)

func TestQuiesceCommands(t *testing.T) {

	store := new(Store)
	a, b := NewSession(nil, store), NewSession(nil, store)
	if err := a.CommandBegin(); err != nil {
		t.Fatal(err)
	}
	if err := b.CommandBegin(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { store.Quiesce(); close(done) }()
	b.CommandEnd()
	deadline := time.Now().Add(5 * time.Second)
	for store.commands.TryRLock() {
		store.commands.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("drain did not start")
		}
		runtime.Gosched()
	}
	select {
	case <-done:
		t.Fatal("shutdown passed an active command")
	default:
	}
	if err := b.CommandBegin(); err == nil {
		b.CommandEnd()
		t.Fatal("command admitted during drain")
	}
	a.CommandEnd()
	<-done
	if err := a.CommandBegin(); err == nil {
		a.CommandEnd()
		t.Fatal("command admitted after shutdown")
	}
}
