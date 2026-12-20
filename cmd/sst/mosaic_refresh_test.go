package main

import (
	"testing"
	"time"
)

func TestTheCredentialRefreshTimerFiresOffTheEmulator(t *testing.T) {
	timer := newCredentialRefreshTimer(10*time.Millisecond, false)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-time.After(time.Second):
		t.Fatal("the timer did not fire, so a dev command would keep expired credentials")
	}
}

func TestTheCredentialRefreshTimerNeverFiresOnTheEmulator(t *testing.T) {
	timer := newCredentialRefreshTimer(10*time.Millisecond, true)
	defer timer.Stop()
	select {
	case <-timer.C:
		t.Fatal("the timer fired, so a dev command on the emulator would be restarted")
	case <-time.After(100 * time.Millisecond):
	}
}
