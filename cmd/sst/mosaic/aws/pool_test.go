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

func isEvicted(entry *waitingWorker) bool {
	select {
	case <-entry.evict:
		return true
	default:
		return false
	}
}

func TestTheWorkerThatHasWaitedLongestIsToldToExitWhenTooManyWait(t *testing.T) {
	workers := newWaitingWorkers(2)
	first := workers.add("first")
	second := workers.add("second")
	if isEvicted(first) || isEvicted(second) {
		t.Fatal("no worker may be told to exit while the limit is not passed")
	}
	third := workers.add("third")
	if !isEvicted(first) {
		t.Error("the worker that has waited longest must be told to exit")
	}
	if isEvicted(second) || isEvicted(third) {
		t.Error("only the worker that has waited longest may be told to exit")
	}
}

func TestAWorkerThatTookAnInvocationNoLongerCountsAsWaiting(t *testing.T) {
	workers := newWaitingWorkers(2)
	first := workers.add("first")
	second := workers.add("second")
	workers.remove(first)
	third := workers.add("third")
	if isEvicted(first) || isEvicted(second) || isEvicted(third) {
		t.Error("two workers wait, which the limit allows, so none may be told to exit")
	}
}

func TestAppendOnceKeepsAValueTheListAlreadyHolds(t *testing.T) {
	values := appendOnce(appendOnce(appendOnce(nil, "first"), "second"), "first")
	if len(values) != 2 || values[0] != "first" || values[1] != "second" {
		t.Errorf("appendOnce = %v, want [first second]", values)
	}
}

func TestEmulatorWarmWorkerLimit(t *testing.T) {
	cases := map[string]int{"": defaultEmulatorWarmWorkerLimit, "8": 8, "0": defaultEmulatorWarmWorkerLimit, "lots": defaultEmulatorWarmWorkerLimit}
	for value, want := range cases {
		t.Setenv(emulatorWarmWorkerLimitEnv, value)
		if got := emulatorWarmWorkerLimit(); got != want {
			t.Errorf("emulatorWarmWorkerLimit with %q = %d, want %d", value, got, want)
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
