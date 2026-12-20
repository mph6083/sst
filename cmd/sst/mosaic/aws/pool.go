package aws

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// On AWS Emulator every invocation of a function names the same worker, so one local worker would
// run a function's invocations one at a time. Extra workers for the same function take invocations
// from the same queue. An extra worker's id is the function's worker id, a separator that cannot
// appear in a function name, and a number: "my-function~2".
const (
	poolSeparator = "~"
	// firstExtraWorker is the number of a function's first extra worker; its own worker counts as 1.
	firstExtraWorker = 2
	// defaultEmulatorWorkerLimit is how many invocations of one function run at once on the host.
	defaultEmulatorWorkerLimit = 4
	// emulatorWorkerLimitEnv overrides defaultEmulatorWorkerLimit. 1 runs a function's invocations one at a time.
	emulatorWorkerLimitEnv = "SST_EMULATOR_FUNCTION_WORKERS"
	// workerIdleExitHeader is sent by a worker that exits when the CLI answers its request for the
	// next invocation with 410 Gone.
	workerIdleExitHeader = "Sst-Worker-Idle-Exit"
	// defaultEmulatorWorkerIdleLimit is how long a function's own worker waits for an invocation
	// before the CLI tells it to exit. A new worker takes seconds to load a large bundle, which every
	// first call after a pause would pay, so the worker is kept for as long as someone is likely to
	// come back to the page that called it.
	defaultEmulatorWorkerIdleLimit = 30 * time.Minute
	// emulatorWorkerIdleLimitEnv overrides defaultEmulatorWorkerIdleLimit, in seconds.
	emulatorWorkerIdleLimitEnv = "SST_EMULATOR_WORKER_IDLE_SECONDS"
	// emulatorExtraWorkerIdleLimit is how long an extra worker waits. Extra workers exist for a burst
	// of overlapping invocations. Bursts repeat, the calls of a page that is opened again or the
	// schedules of the next minute, so an extra worker outlives a few quiet minutes: starting three
	// of them for every burst costs more than keeping them.
	emulatorExtraWorkerIdleLimit = 5 * time.Minute
	// defaultEmulatorWarmWorkerLimit is how many workers may wait for an invocation at once. A worker
	// holds its whole bundle in memory, so the number that wait is what bounds the memory live
	// functions take. Past the limit the worker that has waited longest is told to exit.
	defaultEmulatorWarmWorkerLimit = 24
	// emulatorWarmWorkerLimitEnv overrides defaultEmulatorWarmWorkerLimit.
	emulatorWarmWorkerLimitEnv = "SST_EMULATOR_WARM_WORKERS"
	// workerIdleExitEnv tells a worker how long to wait before it exits on its own, in milliseconds.
	// The CLI sets it past its own limit, so the worker's timer only runs out when the CLI is gone.
	workerIdleExitEnv = "SST_WORKER_IDLE_EXIT_MS"
	// workerIdleExitMargin is how far past the CLI's limit a worker's own idle exit is set.
	workerIdleExitMargin = time.Minute
	// backgroundTimeoutHeader is sent by the emulator stub with an invocation nobody waits on: the
	// function's timeout in milliseconds. The worker's deadline then counts from the moment a worker
	// takes the invocation, not from the moment the emulator started it, so the time a worker takes
	// to start is not taken out of the function's own time.
	backgroundTimeoutHeader = "Sst-Background-Timeout-Ms"
	// stoppedForNewCodeMessage is the error of an invocation whose worker was stopped under it.
	stoppedForNewCodeMessage = "sst dev stopped this invocation: the function's code or the app changed while it ran"
	// failedToBuildMessage is the error of an invocation whose function could not be built.
	failedToBuildMessage = "Function failed to build"
	// failedToStartMessage is the error of an invocation whose worker could not be started.
	failedToStartMessage = "sst dev could not start a worker for the function"
	// deadlineHeader is the Lambda runtime API header that tells a worker when its invocation ends.
	deadlineHeader = "Lambda-Runtime-Deadline-Ms"
)

// queueKey returns the invocation queue a worker reads from. An extra worker reads the queue of the
// function's own worker. A worker id without the separator is its own queue, which is every worker
// outside AWS Emulator.
func queueKey(workerID string) string {
	key, _, _ := strings.Cut(workerID, poolSeparator)
	return key
}

// extraWorkerID returns the first extra worker id for a queue that is not taken.
func extraWorkerID(queue string, isTaken func(workerID string) bool) string {
	for number := firstExtraWorker; ; number++ {
		workerID := queue + poolSeparator + strconv.Itoa(number)
		if !isTaken(workerID) {
			return workerID
		}
	}
}

// wantsExtraWorker reports whether a queue needs another worker: more invocations are waiting or
// running than there are workers, and the limit allows one more.
func wantsExtraWorker(pending int, running int, limit int) bool {
	return pending > running && running < limit
}

// appendOnce adds a value to a list that does not hold it yet.
func appendOnce(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

// positiveIntEnv returns an environment variable as a whole number above zero, or the fallback.
func positiveIntEnv(name string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value < 1 {
		return fallback
	}
	return value
}

// emulatorWorkerIdleLimit returns how long a worker may wait for an invocation on AWS Emulator.
func emulatorWorkerIdleLimit(workerID string) time.Duration {
	if strings.Contains(workerID, poolSeparator) {
		return emulatorExtraWorkerIdleLimit
	}
	defaultSeconds := int(defaultEmulatorWorkerIdleLimit / time.Second)
	return time.Duration(positiveIntEnv(emulatorWorkerIdleLimitEnv, defaultSeconds)) * time.Second
}

// workerIdleExitSetting returns the environment entry that sets a worker's own idle exit past the
// longest the CLI lets any worker wait.
func workerIdleExitSetting(queue string) string {
	ownExit := emulatorWorkerIdleLimit(queue) + workerIdleExitMargin
	return workerIdleExitEnv + "=" + strconv.FormatInt(ownExit.Milliseconds(), 10)
}

// emulatorWarmWorkerLimit returns how many workers may wait for an invocation at once.
func emulatorWarmWorkerLimit() int {
	return positiveIntEnv(emulatorWarmWorkerLimitEnv, defaultEmulatorWarmWorkerLimit)
}

// waitingWorker is one worker that waits for an invocation. evict is closed when it must exit to
// make room.
type waitingWorker struct {
	workerID string
	evict    chan struct{}
}

// waitingWorkers lists the workers that wait for an invocation, the one that has waited longest
// first, and keeps the list inside a limit.
type waitingWorkers struct {
	mutex   sync.Mutex
	limit   int
	waiting []*waitingWorker
}

func newWaitingWorkers(limit int) *waitingWorkers {
	return &waitingWorkers{limit: limit}
}

// add records a worker that starts to wait. When more wait than the limit allows, the ones that
// have waited longest are told to exit.
func (w *waitingWorkers) add(workerID string) *waitingWorker {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	entry := &waitingWorker{workerID: workerID, evict: make(chan struct{})}
	w.waiting = append(w.waiting, entry)
	for len(w.waiting) > w.limit {
		longestWaiting := w.waiting[0]
		w.waiting = w.waiting[1:]
		close(longestWaiting.evict)
	}
	return entry
}

// remove drops a worker that no longer waits: it took an invocation, exited or disconnected.
func (w *waitingWorkers) remove(entry *waitingWorker) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for index, candidate := range w.waiting {
		if candidate == entry {
			w.waiting = append(w.waiting[:index], w.waiting[index+1:]...)
			return
		}
	}
}

// startBackgroundDeadline rewrites the deadline of an invocation nobody waits on so it counts from
// now, the moment a worker takes it. Other invocations keep the deadline the stub gave them.
func startBackgroundDeadline(header http.Header, now time.Time) {
	timeoutMs, err := strconv.ParseInt(header.Get(backgroundTimeoutHeader), 10, 64)
	header.Del(backgroundTimeoutHeader)
	if err != nil || timeoutMs < 1 {
		return
	}
	header.Set(deadlineHeader, strconv.FormatInt(now.UnixMilli()+timeoutMs, 10))
}

// emulatorWorkerLimit returns how many workers one function may have on AWS Emulator.
func emulatorWorkerLimit() int {
	return positiveIntEnv(emulatorWorkerLimitEnv, defaultEmulatorWorkerLimit)
}
