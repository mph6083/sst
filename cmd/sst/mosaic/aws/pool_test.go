package aws

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestQueueKey(t *testing.T) {
	cases := map[string]string{
		"my-function":    "my-function",
		"my-function~2":  "my-function",
		"my-function~12": "my-function",
		"":               "",
	}
	for workerID, want := range cases {
		if got := queueKey(workerID); got != want {
			t.Errorf("queueKey(%q) = %q, want %q", workerID, got, want)
		}
	}
}

func TestExtraWorkerIDSkipsTakenNumbers(t *testing.T) {
	taken := map[string]bool{"my-function~2": true, "my-function~3": true}
	got := extraWorkerID("my-function", func(workerID string) bool { return taken[workerID] })
	if got != "my-function~4" {
		t.Errorf("extraWorkerID = %q, want my-function~4", got)
	}
}

func TestExtraWorkerIDStartsAtTwo(t *testing.T) {
	got := extraWorkerID("my-function", func(string) bool { return false })
	if got != "my-function~2" {
		t.Errorf("extraWorkerID = %q, want my-function~2", got)
	}
	if queueKey(got) != "my-function" {
		t.Errorf("an extra worker must read its function's queue, got %q", queueKey(got))
	}
}

func TestWantsExtraWorker(t *testing.T) {
	cases := []struct {
		name    string
		pending int
		running int
		limit   int
		want    bool
	}{
		{"one invocation and one worker", 1, 1, 4, false},
		{"a second invocation while the first runs", 2, 1, 4, true},
		{"as many workers as invocations", 3, 3, 4, false},
		{"at the limit", 5, 4, 4, false},
		{"a limit of one keeps invocations one at a time", 3, 1, 1, false},
		{"nothing pending", 0, 1, 4, false},
	}
	for _, testCase := range cases {
		if got := wantsExtraWorker(testCase.pending, testCase.running, testCase.limit); got != testCase.want {
			t.Errorf("%s: wantsExtraWorker(%d, %d, %d) = %v, want %v", testCase.name, testCase.pending, testCase.running, testCase.limit, got, testCase.want)
		}
	}
}

func TestEmulatorWorkerLimit(t *testing.T) {
	cases := map[string]int{"": defaultEmulatorWorkerLimit, "1": 1, "8": 8, "0": defaultEmulatorWorkerLimit, "-2": defaultEmulatorWorkerLimit, "many": defaultEmulatorWorkerLimit}
	for value, want := range cases {
		t.Setenv(emulatorWorkerLimitEnv, value)
		if got := emulatorWorkerLimit(); got != want {
			t.Errorf("emulatorWorkerLimit with %q = %d, want %d", value, got, want)
		}
	}
}

func TestAFunctionsOwnWorkerWaitsForTheConfiguredTimeAndAnExtraWorkerForAShortOne(t *testing.T) {
	cases := map[string]time.Duration{"": defaultEmulatorWorkerIdleLimit, "600": 10 * time.Minute, "0": defaultEmulatorWorkerIdleLimit, "soon": defaultEmulatorWorkerIdleLimit}
	for value, want := range cases {
		t.Setenv(emulatorWorkerIdleLimitEnv, value)
		if got := emulatorWorkerIdleLimit("my-function"); got != want {
			t.Errorf("idle limit of a function's own worker with %q = %s, want %s", value, got, want)
		}
		if got := emulatorWorkerIdleLimit("my-function~2"); got != emulatorExtraWorkerIdleLimit {
			t.Errorf("idle limit of an extra worker with %q = %s, want %s", value, got, emulatorExtraWorkerIdleLimit)
		}
	}
}

func TestAWorkersOwnIdleExitIsSetPastTheLongestTheCliLetsItWait(t *testing.T) {
	t.Setenv(emulatorWorkerIdleLimitEnv, "600")
	want := workerIdleExitEnv + "=" + strconv.FormatInt((10*time.Minute+workerIdleExitMargin).Milliseconds(), 10)
	if got := workerIdleExitSetting("my-function"); got != want {
		t.Errorf("workerIdleExitSetting = %q, want %q", got, want)
	}
}

func spareNoWorker(string) bool { return false }

func TestNoWorkerIsToldToExitUntilRoomIsAskedFor(t *testing.T) {
	workers := newWaitingWorkers()
	first := workers.add("first", time.Now())
	second := workers.add("second", time.Now())
	if first.isEvicted() || second.isEvicted() {
		t.Fatal("waiting alone must not cost a worker its place")
	}
}

func TestTheWorkerThatHasWaitedLongestIsToldToExitToMakeRoom(t *testing.T) {
	workers := newWaitingWorkers()
	first := workers.add("first", time.Now())
	second := workers.add("second", time.Now())
	workerID, found := workers.evictLongestWaiting(spareNoWorker)
	if !found || workerID != "first" {
		t.Fatalf("evictLongestWaiting = %q, %v, want first, true", workerID, found)
	}
	if !first.isEvicted() || second.isEvicted() {
		t.Error("only the worker that has waited longest may be told to exit")
	}
	workerID, found = workers.evictLongestWaiting(spareNoWorker)
	if !found || workerID != "second" {
		t.Errorf("a second request must reach the next worker, got %q, %v", workerID, found)
	}
}

func TestNoWorkerCanMakeRoomWhenEveryWorkerIsBusy(t *testing.T) {
	workers := newWaitingWorkers()
	busy := workers.add("busy", time.Now())
	workers.remove(busy)
	if workerID, found := workers.evictLongestWaiting(spareNoWorker); found {
		t.Errorf("a worker that took an invocation must not be told to exit, got %q", workerID)
	}
	if busy.isEvicted() {
		t.Error("a worker that took an invocation must not be told to exit")
	}
}

func TestASparedWorkerKeepsItsPlaceAndTheNextLongestWaitingExits(t *testing.T) {
	workers := newWaitingWorkers()
	spared := workers.add("orders", time.Now())
	other := workers.add("billing", time.Now())
	isOrdersWorker := func(workerID string) bool { return workerID == "orders" }
	workerID, found := workers.evictLongestWaiting(isOrdersWorker)
	if !found || workerID != "billing" {
		t.Fatalf("evictLongestWaiting = %q, %v, want billing, true", workerID, found)
	}
	if spared.isEvicted() || !other.isEvicted() {
		t.Error("the spared worker must stay and the other must be told to exit")
	}
	if workerID, found := workers.evictLongestWaiting(isOrdersWorker); found {
		t.Errorf("only a spared worker waits, so none may be told to exit, got %q", workerID)
	}
}

func TestAppendOnceKeepsAValueTheListAlreadyHolds(t *testing.T) {
	values := appendOnce(appendOnce(appendOnce(nil, "first"), "second"), "first")
	if len(values) != 2 || values[0] != "first" || values[1] != "second" {
		t.Errorf("appendOnce = %v, want [first second]", values)
	}
}

func TestAWorkerThatAsksAgainKeepsThePlaceOfTheTimeItWentIdle(t *testing.T) {
	workers := newWaitingWorkers()
	wentIdleFirst := time.Now().Add(-10 * time.Minute)
	recent := workers.add("recent", time.Now())
	// The worker that went idle first asks again after the other one started to wait.
	longIdle := workers.add("longIdle", wentIdleFirst)
	workerID, found := workers.evictLongestWaiting(spareNoWorker)
	if !found || workerID != "longIdle" {
		t.Fatalf("evictLongestWaiting = %q, %v, want longIdle, true", workerID, found)
	}
	if !longIdle.isEvicted() || recent.isEvicted() {
		t.Error("the worker that has been idle longest must be the one told to exit")
	}
}

func TestIdleWorkerAnswer(t *testing.T) {
	if got := idleWorkerAnswer(true, false); got != http.StatusNoContent {
		t.Errorf("a worker whose wait is only long must be told to ask again, got %d", got)
	}
	if got := idleWorkerAnswer(true, true); got != http.StatusGone {
		t.Errorf("a worker told to make room must exit even when its wait was also long, got %d", got)
	}
	if got := idleWorkerAnswer(false, false); got != http.StatusGone {
		t.Errorf("a worker past its idle limit must exit, got %d", got)
	}
}

func TestEmulatorLiveWorkerLimit(t *testing.T) {
	cases := map[string]int{"": defaultEmulatorLiveWorkerLimit, "8": 8, "0": defaultEmulatorLiveWorkerLimit, "lots": defaultEmulatorLiveWorkerLimit}
	for value, want := range cases {
		t.Setenv(emulatorLiveWorkerLimitEnv, value)
		if got := emulatorLiveWorkerLimit(); got != want {
			t.Errorf("emulatorLiveWorkerLimit with %q = %d, want %d", value, got, want)
		}
	}
}

func TestABackgroundInvocationsDeadlineCountsFromWhenAWorkerTakesIt(t *testing.T) {
	takenAt := time.UnixMilli(1_000_000)
	header := http.Header{}
	header.Set(deadlineHeader, "900000")
	header.Set(backgroundTimeoutHeader, "10000")
	startBackgroundDeadline(header, takenAt)
	if got := header.Get(deadlineHeader); got != "1010000" {
		t.Errorf("deadline = %s, want 1010000: the function's 10 seconds from when the worker took it", got)
	}
	if header.Get(backgroundTimeoutHeader) != "" {
		t.Error("the stub's header must not reach the worker")
	}
}

func TestAnInvocationSomeoneWaitsOnKeepsTheStubsDeadline(t *testing.T) {
	header := http.Header{}
	header.Set(deadlineHeader, "900000")
	startBackgroundDeadline(header, time.UnixMilli(1_000_000))
	if got := header.Get(deadlineHeader); got != "900000" {
		t.Errorf("deadline = %s, want the stub's 900000", got)
	}
}

func TestABackgroundTimeoutThatIsNotANumberLeavesTheDeadlineAlone(t *testing.T) {
	header := http.Header{}
	header.Set(deadlineHeader, "900000")
	header.Set(backgroundTimeoutHeader, "soon")
	startBackgroundDeadline(header, time.UnixMilli(1_000_000))
	if got := header.Get(deadlineHeader); got != "900000" {
		t.Errorf("deadline = %s, want the stub's 900000", got)
	}
}

func TestAWorkerIsWaitingFromAddUntilRemove(t *testing.T) {
	workers := newWaitingWorkers()
	entry := workers.add("orders", time.Now())
	if !workers.isWaiting("orders") {
		t.Error("a worker that was added must be waiting")
	}
	workers.remove(entry)
	if workers.isWaiting("orders") {
		t.Error("a worker that was removed must not be waiting")
	}
}

func TestAWorkerToldToExitToMakeRoomIsNoLongerWaiting(t *testing.T) {
	workers := newWaitingWorkers()
	workers.add("orders", time.Now())
	if _, found := workers.evictLongestWaiting(spareNoWorker); !found {
		t.Fatal("the waiting worker must be told to exit")
	}
	if workers.isWaiting("orders") {
		t.Error("a worker told to exit to make room must not be waiting")
	}
}

func TestAnUnknownWorkerIsNotWaiting(t *testing.T) {
	workers := newWaitingWorkers()
	workers.add("orders", time.Now())
	if workers.isWaiting("billing") {
		t.Error("a worker that never waited must not be waiting")
	}
}

func TestCodeChangeActionFor(t *testing.T) {
	cases := []struct {
		name       string
		canBeTold  bool
		isWaiting  bool
		isInFlight bool
		want       codeChangeAction
	}{
		{"a worker that can be told and runs an invocation is retired", true, false, true, retireWorker},
		{"a worker that can be told and is between two invocations is retired", true, false, false, retireWorker},
		{"a worker that can be told and waits is stopped as idle", true, true, false, stopIdleWorker},
		{"a waiting worker still flagged in flight is stopped as idle", true, true, true, stopIdleWorker},
		{"a worker that cannot be told and runs an invocation is stopped under it", false, false, true, stopWorkerUnderInvocation},
		{"a worker that cannot be told and runs nothing is stopped as idle", false, false, false, stopIdleWorker},
	}
	for _, testCase := range cases {
		got := codeChangeActionFor(testCase.canBeTold, testCase.isWaiting, testCase.isInFlight)
		if got != testCase.want {
			t.Errorf("%s: codeChangeActionFor(%v, %v, %v) = %d, want %d", testCase.name, testCase.canBeTold, testCase.isWaiting, testCase.isInFlight, got, testCase.want)
		}
	}
}
