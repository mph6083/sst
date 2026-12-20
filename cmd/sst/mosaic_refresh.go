package main

import "time"

// newCredentialRefreshTimer returns the timer that restarts a dev command so it picks up fresh
// credentials. On AWS Emulator the timer never fires: the emulator's credentials do not expire, and
// the restart takes a site's dev server down for the time it needs to come back.
func newCredentialRefreshTimer(timeout time.Duration, isEmulator bool) *time.Timer {
	timer := time.NewTimer(timeout)
	if isEmulator {
		timer.Stop()
	}
	return timer
}
