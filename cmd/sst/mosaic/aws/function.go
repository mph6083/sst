package aws

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/sst/sst/v3/cmd/sst/mosaic/aws/bridge"
	"github.com/sst/sst/v3/cmd/sst/mosaic/watcher"
	"github.com/sst/sst/v3/pkg/bus"
	"github.com/sst/sst/v3/pkg/project"
	"github.com/sst/sst/v3/pkg/runtime"
	"github.com/sst/sst/v3/pkg/server"
)

type FunctionInvokedEvent struct {
	FunctionID string
	WorkerID   string
	RequestID  string
	Input      []byte
}

type FunctionResponseEvent struct {
	FunctionID string
	WorkerID   string
	RequestID  string
	Output     []byte
}

type FunctionErrorEvent struct {
	FunctionID   string
	WorkerID     string
	RequestID    string
	ErrorType    string   `json:"errorType"`
	ErrorMessage string   `json:"errorMessage"`
	Trace        []string `json:"trace"`
}

type FunctionBuildEvent struct {
	FunctionID string
	Errors     []string
}

type FunctionLogEvent struct {
	FunctionID string
	WorkerID   string
	RequestID  string
	Line       string
}

type input struct {
	// emulator is true when live functions relay through AWS Emulator instead of AppSync Events.
	emulator bool
	config   aws.Config
	project  *project.Project
	server   *server.Server
	client   *bridge.Client
	msg      chan bridge.Message
	prefix   string
}

func function(ctx context.Context, input input) {
	log := slog.Default().With("service", "aws.function")
	server := fmt.Sprintf("localhost:%d/lambda/", input.server.Port)
	type WorkerInfo struct {
		FunctionID       string
		WorkerID         string
		Worker           runtime.Worker
		CurrentRequestID string
		Env              []string
		Streaming        bool
	}
	workerShutdownChan := make(chan *WorkerInfo, 1000)
	nextChan := map[string]chan io.Reader{}
	workers := map[string]*WorkerInfo{}
	evts := bus.Subscribe(&watcher.FileChangedEvent{}, &project.CompleteEvent{}, &runtime.BuildInput{}, &FunctionInvokedEvent{}, &FunctionResponseEvent{}, &FunctionErrorEvent{})
	go fileLogger(input.project)
	warmWorkers := newWaitingWorkers(emulatorWarmWorkerLimit())

	input.server.Mux.HandleFunc(`/lambda/{workerID}/2018-06-01/runtime/invocation/next`, func(w http.ResponseWriter, r *http.Request) {
		log.Info("got next request", "workerID", r.PathValue("workerID"))
		workerID := r.PathValue("workerID")
		ch := nextChan[queueKey(workerID)]
		// A worker that exits on its own idle timer can take with it the invocation it was handed in
		// the same instant. On AWS Emulator the CLI, which hands the invocations out, tells an idle
		// worker to exit instead, before the worker's own timer runs out.
		var idle <-chan time.Time
		var evicted <-chan struct{}
		if input.emulator && r.Header.Get(workerIdleExitHeader) != "" {
			timer := time.NewTimer(emulatorWorkerIdleLimit(workerID))
			defer timer.Stop()
			idle = timer.C
			waiting := warmWorkers.add(workerID)
			defer warmWorkers.remove(waiting)
			evicted = waiting.evict
		}
		var reader io.Reader
		// An invocation queued in the instant the worker is told to exit is handed over instead.
		endIdleWorker := func(reason string) bool {
			select {
			case reader = <-ch:
				return false
			default:
				log.Info("worker idle, telling it to exit", "workerID", workerID, "reason", reason)
				w.WriteHeader(http.StatusGone)
				return true
			}
		}
		select {
		case <-r.Context().Done():
			log.Info("worker disconnected", "workerID", workerID)
			return
		case <-idle:
			if endIdleWorker("idle limit") {
				return
			}
		case <-evicted:
			if endIdleWorker("more workers wait than may stay warm") {
				return
			}
		case reader = <-ch:
		}
		log.Info("worker got next request", "workerID", workerID)
		resp, _ := http.ReadResponse(bufio.NewReader(reader), r)
		if input.emulator {
			startBackgroundDeadline(resp.Header, time.Now())
		}
		requestID := resp.Header.Get("lambda-runtime-aws-request-id")
		for key, values := range resp.Header {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}
		w.WriteHeader(resp.StatusCode)

		var buf bytes.Buffer
		tee := io.TeeReader(resp.Body, &buf)
		io.Copy(w, tee)
		workerInfo, ok := workers[workerID]
		if ok {
			bus.Publish(&FunctionInvokedEvent{
				FunctionID: workerInfo.FunctionID,
				WorkerID:   workerID,
				RequestID:  requestID,
				Input:      buf.Bytes(),
			})
		}
	})

	input.server.Mux.HandleFunc(`/lambda/{workerID}/2018-06-01/runtime/init/error`, func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerID")
		log.Info("got init error", "workerID", workerID, "requestID", r.PathValue("requestID"))
		writer := input.client.NewWriter(bridge.MessageInitError, input.prefix+"/"+workerID+"/in")
		var buf bytes.Buffer
		tee := io.TeeReader(r.Body, &buf)
		io.Copy(writer, tee)
		writer.Close()
		w.WriteHeader(200)
		info, ok := workers[workerID]
		if ok {
			fee := &FunctionErrorEvent{
				FunctionID: info.FunctionID,
				WorkerID:   info.WorkerID,
			}
			json.Unmarshal(buf.Bytes(), &fee)
			bus.Publish(fee)
		}
	})

	input.server.Mux.HandleFunc(`/lambda/{workerID}/2018-06-01/runtime/invocation/{requestID}/response`, func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerID")
		requestID := r.PathValue("requestID")
		log.Info("got response", "workerID", workerID, "requestID", r.PathValue("requestID"))
		writer := input.client.NewWriter(bridge.MessageResponse, input.prefix+"/"+workerID+"/in")
		writer.SetID(requestID)
		info, ok := workers[workerID]
		if ok && info.Streaming {
			writer.SetStreaming(true)
			io.Copy(writer, r.Body)
			writer.Close()
			w.WriteHeader(202)
			bus.Publish(&FunctionResponseEvent{
				FunctionID: info.FunctionID,
				WorkerID:   workerID,
				RequestID:  requestID,
				Output:     []byte("[streaming response]"),
			})
		} else {
			var buf bytes.Buffer
			tee := io.TeeReader(r.Body, &buf)
			io.Copy(writer, tee)
			writer.Close()
			w.WriteHeader(202)
			if ok {
				bus.Publish(&FunctionResponseEvent{
					FunctionID: info.FunctionID,
					WorkerID:   workerID,
					RequestID:  requestID,
					Output:     buf.Bytes(),
				})
			}
		}
	})

	input.server.Mux.HandleFunc(`/lambda/{workerID}/2018-06-01/runtime/invocation/{requestID}/error`, func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerID")
		requestID := r.PathValue("requestID")
		log.Info("got error", "workerID", workerID, "requestID", r.PathValue("requestID"))
		writer := input.client.NewWriter(bridge.MessageError, input.prefix+"/"+workerID+"/in")
		writer.SetID(requestID)
		var buf bytes.Buffer
		tee := io.TeeReader(r.Body, &buf)
		io.Copy(writer, tee)
		writer.Close()
		w.WriteHeader(202)
		info, ok := workers[workerID]
		if ok {
			fee := &FunctionErrorEvent{
				FunctionID: info.FunctionID,
				WorkerID:   info.WorkerID,
				RequestID:  requestID,
			}
			json.Unmarshal(buf.Bytes(), &fee)
			bus.Publish(fee)
		}
	})

	workerEnv := map[string][]string{}
	builds := map[string]*runtime.BuildOutput{}
	targets := map[string]*runtime.BuildInput{}

	// recordBuild reports a finished build and keeps it when it has no errors.
	recordBuild := func(functionID string, build *runtime.BuildOutput, err error) *runtime.BuildOutput {
		if err == nil {
			bus.Publish(&FunctionBuildEvent{
				FunctionID: functionID,
				Errors:     build.Errors,
			})
		} else {
			bus.Publish(&FunctionBuildEvent{
				FunctionID: functionID,
				Errors:     []string{err.Error()},
			})
		}
		if err != nil || len(build.Errors) > 0 {
			delete(builds, functionID)
			return nil
		}
		builds[functionID] = build
		return build
	}

	getBuildOutput := func(functionID string) *runtime.BuildOutput {
		build := builds[functionID]
		if build != nil {
			return build
		}
		target, _ := targets[functionID]
		build, err := input.project.Runtime.Build(ctx, target)
		return recordBuild(functionID, build, err)
	}

	runWorker := func(functionID string, workerID string, build *runtime.BuildOutput) bool {
		target, ok := targets[functionID]
		if !ok {
			return false
		}
		worker, err := input.project.Runtime.Run(ctx, &runtime.RunInput{
			CfgPath:    input.project.PathConfig(),
			Runtime:    target.Runtime,
			Server:     server + workerID,
			WorkerID:   workerID,
			FunctionID: functionID,
			Build:      build,
			Env:        workerEnv[workerID],
		})
		if err != nil {
			log.Error("failed to run worker", "error", err)
			return false
		}
		streaming := false
		for _, e := range workerEnv[workerID] {
			if e == "SST_FUNCTION_STREAMING=true" {
				streaming = true
				break
			}
		}
		info := &WorkerInfo{
			FunctionID: functionID,
			Worker:     worker,
			WorkerID:   workerID,
			Streaming:  streaming,
		}
		go func() {
			logs := worker.Logs()
			scanner := bufio.NewScanner(logs)
			for scanner.Scan() {
				line := scanner.Text()
				bus.Publish(&FunctionLogEvent{
					FunctionID: functionID,
					WorkerID:   workerID,
					RequestID:  info.CurrentRequestID,
					Line:       line,
				})
			}
			workerShutdownChan <- info
		}()
		workers[workerID] = info

		return true
	}

	startWorker := func(functionID string, workerID string) bool {
		build := getBuildOutput(functionID)
		if build == nil {
			return false
		}
		return runWorker(functionID, workerID, build)
	}

	restartOrDeferWorker := func(workerID string, info *WorkerInfo) {
		target, ok := targets[info.FunctionID]
		if !ok {
			return
		}
		// On AWS Emulator a function is built again by its next invocation. Building every function
		// here would hold up the invocations of all of them for as long as the builds take.
		if !input.emulator && input.project.Runtime.ShouldRunEagerly(target.Runtime) {
			startWorker(info.FunctionID, workerID)
		} else {
			log.Info("lazy startup: deferring worker restart until invoked", "workerID", workerID, "functionID", info.FunctionID)
			delete(workers, workerID)
		}
	}

	// On AWS Emulator a function's invocations all name one worker. pending counts, per queue, the
	// invocations that are waiting or running, and inFlight the workers that are running one, so a
	// function gets another worker while every worker it has is busy.
	workerLimit := emulatorWorkerLimit()
	pending := map[string]int{}
	inFlight := map[string]bool{}

	finishInvocation := func(workerID string) {
		if !inFlight[workerID] {
			return
		}
		delete(inFlight, workerID)
		queue := queueKey(workerID)
		if pending[queue] > 0 {
			pending[queue]--
		}
	}

	// writeInvocationError answers an invocation's stub with an error its worker never sent.
	writeInvocationError := func(queue string, requestID string, message string) {
		writer := input.client.NewWriter(bridge.MessageError, input.prefix+"/"+queue+"/in")
		writer.SetID(requestID)
		json.NewEncoder(writer).Encode(map[string]string{"errorType": "Error", "errorMessage": message})
		writer.Close()
	}

	// failWaitingInvocations answers every invocation that waits for a worker of a queue with an error.
	failWaitingInvocations := func(queue string, message string) {
		for {
			select {
			case reader := <-nextChan[queue]:
				invocation, err := http.ReadResponse(bufio.NewReader(reader), nil)
				if err != nil {
					continue
				}
				writeInvocationError(queue, invocation.Header.Get("lambda-runtime-aws-request-id"), message)
				if pending[queue] > 0 {
					pending[queue]--
				}
			default:
				return
			}
		}
	}

	// stopWorkerForNewCode stops a worker whose function is about to be built again. The invocation
	// it was running ends with it, so its stub is told instead of left to wait for an answer.
	stopWorkerForNewCode := func(info *WorkerInfo) {
		if input.emulator && inFlight[info.WorkerID] && info.CurrentRequestID != "" {
			writeInvocationError(queueKey(info.WorkerID), info.CurrentRequestID, stoppedForNewCodeMessage)
		}
		info.Worker.Stop()
	}

	// On AWS Emulator a function is built away from this loop, which also hands every function its
	// invocations: one function's build of several seconds would hold up all the others.
	// awaitingBuild lists, per function being built, the workers to start when the build ends, and
	// changedDuringBuild the files that changed meanwhile, which may make the build out of date. A
	// deploy that completes meanwhile makes it out of date whatever changed.
	type buildResult struct {
		functionID string
		build      *runtime.BuildOutput
		err        error
	}
	buildResults := make(chan buildResult, 1000)
	awaitingBuild := map[string][]string{}
	changedDuringBuild := map[string][]string{}
	deployedDuringBuild := map[string]bool{}

	startWorkerWhenBuilt := func(functionID string, workerID string) {
		if build := builds[functionID]; build != nil {
			if !runWorker(functionID, workerID, build) {
				failWaitingInvocations(queueKey(workerID), failedToStartMessage)
			}
			return
		}
		waiting, isBuilding := awaitingBuild[functionID]
		awaitingBuild[functionID] = appendOnce(waiting, workerID)
		if isBuilding {
			return
		}
		target, ok := targets[functionID]
		if !ok {
			delete(awaitingBuild, functionID)
			return
		}
		go func() {
			build, err := input.project.Runtime.Build(ctx, target)
			buildResults <- buildResult{functionID: functionID, build: build, err: err}
		}()
	}

	startExtraWorker := func(queue string) {
		functionID := ""
		running := 0
		for workerID, info := range workers {
			if queueKey(workerID) == queue {
				running++
				functionID = info.FunctionID
			}
		}
		if functionID == "" || !wantsExtraWorker(pending[queue], running, workerLimit) {
			return
		}
		workerID := extraWorkerID(queue, func(candidate string) bool {
			_, taken := workers[candidate]
			return taken
		})
		log.Info("starting extra worker", "workerID", workerID, "functionID", functionID, "pending", pending[queue])
		workerEnv[workerID] = workerEnv[queue]
		startWorkerWhenBuilt(functionID, workerID)
	}

	// An invocation can be queued in the instant a function's last worker exits. Nothing else starts
	// a worker before the function's next invocation, so the waiting one would sit until then.
	startWorkerForWaitingInvocations := func(queue string, functionID string) {
		for workerID := range workers {
			if queueKey(workerID) == queue {
				return
			}
		}
		if len(nextChan[queue]) == 0 {
			return
		}
		log.Info("starting worker for waiting invocations", "workerID", queue, "functionID", functionID, "waiting", len(nextChan[queue]))
		startWorkerWhenBuilt(functionID, queue)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case result := <-buildResults:
			workerIDs := awaitingBuild[result.functionID]
			changedFiles := changedDuringBuild[result.functionID]
			delete(awaitingBuild, result.functionID)
			delete(changedDuringBuild, result.functionID)
			build := recordBuild(result.functionID, result.build, result.err)
			isOutOfDate := deployedDuringBuild[result.functionID]
			delete(deployedDuringBuild, result.functionID)
			if target, ok := targets[result.functionID]; ok && build != nil {
				for _, file := range changedFiles {
					if input.project.Runtime.ShouldRebuild(target.Runtime, result.functionID, file) {
						isOutOfDate = true
						break
					}
				}
			}
			if isOutOfDate {
				log.Info("code or app changed during the build, building again", "functionID", result.functionID)
				delete(builds, result.functionID)
				for _, workerID := range workerIDs {
					startWorkerWhenBuilt(result.functionID, workerID)
				}
				continue
			}
			for _, workerID := range workerIDs {
				if _, isRunning := workers[workerID]; isRunning {
					continue
				}
				queue := queueKey(workerID)
				if build == nil {
					failWaitingInvocations(queue, failedToBuildMessage)
					continue
				}
				if !runWorker(result.functionID, workerID, build) {
					failWaitingInvocations(queue, failedToStartMessage)
					continue
				}
				// Invocations that arrived during the build wait in the queue with one worker to take them.
				for extra := firstExtraWorker; extra <= workerLimit; extra++ {
					startExtraWorker(queue)
				}
			}
		case msg := <-input.msg:
			switch msg.Type {
			case bridge.MessageInit:
				ch, ok := nextChan[msg.Source]
				if !ok {
					ch = make(chan io.Reader, 100)
					nextChan[msg.Source] = ch
				}
				init := bridge.InitBody{}
				json.NewDecoder(msg.Body).Decode(&init)
				if _, ok := targets[init.FunctionID]; !ok {
					log.Error("function not found", "functionID", init.FunctionID)
					continue
				}
				workerID := msg.Source
				if _, ok := workers[workerID]; ok {
					// The emulator stub sends its init packet with every invocation.
					if !input.emulator {
						log.Error("got reboot but worker already exists", "workerID", workerID, "functionID", init.FunctionID)
					}
					continue
				}
				log.Info("worker init", "workerID", msg.Source, "functionID", init.FunctionID)
				workerEnv[workerID] = init.Environment
				if input.emulator {
					workerEnv[workerID] = append(workerEnv[workerID], emulatorWorkerEnv(ctx, input.config)...)
					workerEnv[workerID] = append(workerEnv[workerID], workerIdleExitSetting(workerID))
				}
				if input.emulator {
					startWorkerWhenBuilt(init.FunctionID, workerID)
				} else if ok := startWorker(init.FunctionID, workerID); !ok {
					result, err := http.Post("http://"+server+workerID+"/runtime/init/error", "application/json", strings.NewReader(`{"errorMessage":"Function failed to build"}`))
					if err != nil {
						continue
					}
					defer result.Body.Close()
					body, err := io.ReadAll(result.Body)
					if err != nil {
						continue
					}
					log.Info("error", "body", string(body), "status", result.StatusCode)

					if result.StatusCode != 202 {
						result, err := http.Get("http://" + server + workerID + "/runtime/invocation/next")
						if err != nil {
							continue
						}
						requestID := result.Header.Get("lambda-runtime-aws-request-id")
						result, err = http.Post("http://"+server+workerID+"/runtime/invocation/"+requestID+"/error", "application/json", strings.NewReader(`{"errorMessage":"Function failed to build"}`))
						if err != nil {
							continue
						}
						defer result.Body.Close()
						body, err := io.ReadAll(result.Body)
						if err != nil {
							continue
						}
						log.Info("error", "body", string(body), "status", result.StatusCode)
					}
				}
			case bridge.MessageNext:
				writer := input.client.NewWriter(bridge.MessagePing, input.prefix+"/"+msg.Source+"/in")
				json.NewEncoder(writer).Encode(bridge.PingBody{})
				writer.Close()
				ch, ok := nextChan[msg.Source]
				if !ok {
					ch = make(chan io.Reader, 100)
					nextChan[msg.Source] = ch
				}
				_, ok = workers[msg.Source]
				if !ok {
					log.Info("asking for reboot", "workerID", msg.Source)
					writer := input.client.NewWriter(bridge.MessageReboot, input.prefix+"/"+msg.Source+"/in")
					json.NewEncoder(writer).Encode(bridge.RebootBody{})
					writer.Close()
				}
				ch <- msg.Body
				if input.emulator {
					pending[msg.Source]++
					startExtraWorker(msg.Source)
				}
				continue
			}

		case info := <-workerShutdownChan:
			log.Info("worker died", "workerID", info.WorkerID)
			finishInvocation(info.WorkerID)
			existing, ok := workers[info.WorkerID]
			// only delete if a new worker hasn't already been started
			if ok && existing == info {
				log.Info("deleting worker", "workerID", info.WorkerID)
				delete(workers, info.WorkerID)
				// On AWS Emulator the queue is shared with the function's other workers, which keep reading it.
				if !input.emulator {
					delete(nextChan, info.WorkerID)
				}
			}
			if input.emulator {
				startWorkerForWaitingInvocations(queueKey(info.WorkerID), info.FunctionID)
			}
			break
		case unknown := <-evts:
			switch evt := unknown.(type) {
			case *FunctionInvokedEvent:
				info, ok := workers[evt.WorkerID]
				if !ok {
					continue
				}
				info.CurrentRequestID = evt.RequestID
				inFlight[evt.WorkerID] = true
			case *FunctionResponseEvent:
				finishInvocation(evt.WorkerID)
			case *FunctionErrorEvent:
				// An init error carries no request: no invocation ended.
				if evt.RequestID != "" {
					finishInvocation(evt.WorkerID)
				}
			case *project.CompleteEvent:
				if evt.Old {
					continue
				}
				for _, info := range workers {
					stopWorkerForNewCode(info)
				}
				builds = map[string]*runtime.BuildOutput{}
				for functionID := range awaitingBuild {
					deployedDuringBuild[functionID] = true
				}
				for workerID, info := range workers {
					restartOrDeferWorker(workerID, info)
				}
			case *runtime.BuildInput:
				targets[evt.FunctionID] = evt
			case *watcher.FileChangedEvent:
				log.Info("checking if code needs to be rebuilt", "file", evt.Path)
				for functionID := range awaitingBuild {
					changedDuringBuild[functionID] = appendOnce(changedDuringBuild[functionID], evt.Path)
				}
				toBuild := map[string]bool{}

				for functionID := range builds {
					target, ok := targets[functionID]
					if !ok {
						continue
					}
					if input.project.Runtime.ShouldRebuild(target.Runtime, target.FunctionID, evt.Path) {
						for _, worker := range workers {
							if worker.FunctionID == functionID {
								log.Info("stopping", "workerID", worker.WorkerID, "functionID", worker.FunctionID)
								stopWorkerForNewCode(worker)
							}
						}
						delete(builds, functionID)
						toBuild[functionID] = true
					}
				}

				// On AWS Emulator the function is built again by its next invocation.
				if !input.emulator {
					for functionID := range toBuild {
						output := getBuildOutput(functionID)
						if output == nil {
							delete(toBuild, functionID)
						}
					}
				}

				for workerID, info := range workers {
					if toBuild[info.FunctionID] {
						restartOrDeferWorker(workerID, info)
					}
				}
				break
			}
		}
	}
}

// emulatorHostEnv lists the host variables a local worker needs to reach AWS Emulator and trust its
// certificate. The emulator gives function code no endpoint or credentials of its own.
var emulatorHostEnv = []string{"AWS_ENDPOINT_URL", "AWS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE"}

// emulatorWorkerEnv returns the endpoint, certificate and credential variables for a local worker.
func emulatorWorkerEnv(ctx context.Context, config aws.Config) []string {
	result := []string{}
	for _, key := range emulatorHostEnv {
		if value := os.Getenv(key); value != "" {
			result = append(result, key+"="+value)
		}
	}
	credentials, err := config.Credentials.Retrieve(ctx)
	if err != nil {
		slog.Error("could not resolve emulator credentials for worker", "err", err)
		return result
	}
	result = append(result, "AWS_ACCESS_KEY_ID="+credentials.AccessKeyID, "AWS_SECRET_ACCESS_KEY="+credentials.SecretAccessKey)
	if credentials.SessionToken != "" {
		result = append(result, "AWS_SESSION_TOKEN="+credentials.SessionToken)
	}
	return result
}

func fileLogger(p *project.Project) {
	evts := bus.Subscribe(&FunctionLogEvent{}, &FunctionInvokedEvent{}, &FunctionResponseEvent{}, &FunctionErrorEvent{}, &FunctionBuildEvent{})
	logs := map[string]*os.File{}

	getLog := func(functionID string, requestID string) *os.File {
		log, ok := logs[requestID]
		if !ok {
			path := p.PathLog(fmt.Sprintf("lambda/%s/%d-%s", functionID, time.Now().Unix(), requestID))
			os.MkdirAll(filepath.Dir(path), 0755)
			log, _ = os.Create(path)
			logs[requestID] = log
		}
		return log
	}

	for range evts {
		for evt := range evts {
			switch evt := evt.(type) {
			case *FunctionInvokedEvent:
				log := getLog(evt.FunctionID, evt.RequestID)
				log.WriteString("invocation " + evt.RequestID + "\n")
				log.WriteString(string(evt.Input))
				log.WriteString("\n")
			case *FunctionLogEvent:
				getLog(evt.FunctionID, evt.RequestID).WriteString(evt.Line + "\n")
			case *FunctionResponseEvent:
				log := getLog(evt.FunctionID, evt.RequestID)
				log.WriteString("response " + evt.RequestID + "\n")
				log.WriteString(string(evt.Output))
				log.WriteString("\n")
				delete(logs, evt.RequestID)
			case *FunctionErrorEvent:
				getLog(evt.FunctionID, evt.RequestID).WriteString(evt.ErrorType + ": " + evt.ErrorMessage + "\n")
				delete(logs, evt.RequestID)
			}
		}
	}
}
