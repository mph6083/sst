package aws

import (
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

func TestTheCliEndsAnIdleWorkerBeforeTheWorkersOwnOneMinuteExit(t *testing.T) {
	nodeWorkerIdleExit := time.Minute
	if emulatorWorkerIdleLimit >= nodeWorkerIdleExit {
		t.Fatalf("idle limit %s must be under the node worker's own exit of %s", emulatorWorkerIdleLimit, nodeWorkerIdleExit)
	}
}
