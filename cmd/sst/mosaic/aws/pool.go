package aws

import (
	"os"
	"strconv"
	"strings"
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
	// emulatorWorkerIdleLimit is how long a worker waits for an invocation before the CLI tells it to
	// exit. It must stay under the node worker's own idle exit of one minute.
	emulatorWorkerIdleLimit = 45 * time.Second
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

// emulatorWorkerLimit returns how many workers one function may have on AWS Emulator.
func emulatorWorkerLimit() int {
	limit, err := strconv.Atoi(os.Getenv(emulatorWorkerLimitEnv))
	if err != nil || limit < 1 {
		return defaultEmulatorWorkerLimit
	}
	return limit
}
