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
	// workerPollLimit is how long the CLI holds a worker's request for its next invocation before it
	// tells the worker to ask again. Node's fetch gives up on a request that has had no answer for
	// five minutes, and a request it gives up in the instant an invocation is handed over loses it.
	workerPollLimit = 4 * time.Minute
	// defaultEmulatorWorkerIdleLimit is how long a function's own worker waits for an invocation
	// before the CLI tells it to exit. A new worker takes seconds to load a large bundle, which every
	// first call after a pause would pay, so the worker is kept for as long as someone is likely to
	// come back to the page that called it.
	defaultEmulatorWorkerIdleLimit = 15 * time.Minute
	// emulatorWorkerIdleLimitEnv overrides defaultEmulatorWorkerIdleLimit, in seconds.
	emulatorWorkerIdleLimitEnv = "SST_EMULATOR_WORKER_IDLE_SECONDS"
	// emulatorExtraWorkerIdleLimit is how long an extra worker waits. Extra workers exist for a burst
	// of overlapping invocations. Bursts repeat, the calls of a page that is opened again or the
	// schedules of the next minute, so an extra worker outlives a few quiet minutes: starting three
	// of them for every burst costs more than keeping them.
	emulatorExtraWorkerIdleLimit = 5 * time.Minute
	// defaultEmulatorLiveWorkerLimit is how many workers may be alive at once, over all functions. A
	// worker holds its whole bundle in memory, about 0.6 GB idle and 1 GB under load for a 60 MB
	// bundle, so this number is what bounds the memory live functions take. At the limit a function
	// without a worker gets the place of the worker that has waited longest for an invocation, and
	// when every worker is busy its invocation waits for one to finish.
	defaultEmulatorLiveWorkerLimit = 20
	// emulatorLiveWorkerLimitEnv overrides defaultEmulatorLiveWorkerLimit.
	emulatorLiveWorkerLimitEnv = "SST_EMULATOR_MAX_WORKERS"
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
	// finishesOnOldCodeLine is logged with an invocation that was running when its function's code or
	// the app changed.
	finishesOnOldCodeLine = "sst dev: the code or the app changed while this invocation runs. It finishes on the code it started with, then its worker exits"
	// retiringWorkerLimit is how long a worker may take to finish an invocation on old code before
	// it is stopped: the longest a function may run on AWS Lambda.
	retiringWorkerLimit = 15 * time.Minute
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

// emulatorLiveWorkerLimit returns how many workers may be alive at once on AWS Emulator.
func emulatorLiveWorkerLimit() int {
	return positiveIntEnv(emulatorLiveWorkerLimitEnv, defaultEmulatorLiveWorkerLimit)
}

// waitingWorker is one worker that waits for an invocation, since the time it finished its last
// one. evict is closed when it must exit to make room for another function's worker.
type waitingWorker struct {
	workerID string
	since    time.Time
	evict    chan struct{}
}

// isEvicted reports whether the worker was told to exit to make room.
func (w *waitingWorker) isEvicted() bool {
	select {
	case <-w.evict:
		return true
	default:
		return false
	}
}

// waitingWorkers lists the workers that wait for an invocation, the one that has waited longest
// first.
type waitingWorkers struct {
	mutex   sync.Mutex
	waiting []*waitingWorker
}

func newWaitingWorkers() *waitingWorkers {
	return &waitingWorkers{}
}

// add records a worker that waits, idle since the given time. A worker asks again every few
// minutes while it waits, so the time it went idle, not the time it asked, gives its place.
func (w *waitingWorkers) add(workerID string, since time.Time) *waitingWorker {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	entry := &waitingWorker{workerID: workerID, since: since, evict: make(chan struct{})}
	position := len(w.waiting)
	for index, candidate := range w.waiting {
		if since.Before(candidate.since) {
			position = index
			break
		}
	}
	w.waiting = append(w.waiting, nil)
	copy(w.waiting[position+1:], w.waiting[position:])
	w.waiting[position] = entry
	return entry
}

// evictLongestWaiting tells the worker that has waited longest to exit and returns its id,
// passing over the workers isSpared names. It reports false when no other worker waits: every one
// is busy.
func (w *waitingWorkers) evictLongestWaiting(isSpared func(workerID string) bool) (string, bool) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for index, candidate := range w.waiting {
		if isSpared(candidate.workerID) {
			continue
		}
		w.waiting = append(w.waiting[:index], w.waiting[index+1:]...)
		close(candidate.evict)
		return candidate.workerID, true
	}
	return "", false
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

// isWaiting reports whether a worker is waiting for an invocation right now.
func (w *waitingWorkers) isWaiting(workerID string) bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for _, candidate := range w.waiting {
		if candidate.workerID == workerID {
			return true
		}
	}
	return false
}

// codeChangeAction is what happens to a live worker on AWS Emulator when its function's code or
// the app changes.
type codeChangeAction int

const (
	// stopIdleWorker: the worker runs nothing, so it is stopped.
	stopIdleWorker codeChangeAction = iota
	// retireWorker: the worker finishes what it runs on the old code and exits when it asks for its
	// next invocation.
	retireWorker
	// stopWorkerUnderInvocation: the worker cannot be told to exit, so it is stopped and its
	// invocation's stub is told.
	stopWorkerUnderInvocation
)

// codeChangeActionFor decides what happens to a worker when its function's code or the app
// changes. Whether a worker that can be told to exit is waiting comes from its request for the
// next invocation, which is up to date. isInFlight comes from the invoked and response events,
// which arrive a moment late, so it decides only for a worker that cannot be told.
func codeChangeActionFor(canBeTold bool, isWaiting bool, isInFlight bool) codeChangeAction {
	if canBeTold {
		if isWaiting {
			return stopIdleWorker
		}
		return retireWorker
	}
	if isInFlight {
		return stopWorkerUnderInvocation
	}
	return stopIdleWorker
}

// idleWorkerAnswer is what the CLI answers a worker whose wait for an invocation ended without one.
func idleWorkerAnswer(isAskedToPollAgain bool, isEvicted bool) int {
	if isAskedToPollAgain && !isEvicted {
		return http.StatusNoContent
	}
	return http.StatusGone
}

// workerPlace is a worker that waits for a place under the limit on live workers.
type workerPlace struct {
	functionID string
	workerID   string
	since      time.Time
	// isKnownToWait is set once the log says that every worker is busy, so it says so once.
	isKnownToWait bool
}

// idleNoteKind says what a worker's request for its next invocation tells the loop that owns the
// workers.
type idleNoteKind int

const (
	// workerStartedWaiting: the worker has no invocation and may be told to exit to make room.
	workerStartedWaiting idleNoteKind = iota
	// workerKeptPlace: the worker was told to exit to make room and took an invocation instead.
	workerKeptPlace
)

type idleNote struct {
	workerID string
	kind     idleNoteKind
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
