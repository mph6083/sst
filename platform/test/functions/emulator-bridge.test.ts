import { readFileSync } from "node:fs";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/**
 * The stub is plain CommonJS that loads the AWS SDK the emulator's sandbox supplies. The SDK is
 * replaced here by clients that record what is sent and answer from `bridgeTable`.
 */
type SentCommand = { operation: string; input: Record<string, unknown> };
type TableItem = Record<string, { S?: string; N?: string; BOOL?: boolean }>;
type LambdaContext = {
  invokedFunctionArn: string;
  functionName: string;
  awsRequestId: string;
  getRemainingTimeInMillis: () => number;
};
type BridgeStub = {
  handler: (event: unknown, context: LambdaContext) => Promise<unknown>;
  isBackgroundInvocation: (event: unknown, environment: Record<string, string | undefined>) => boolean;
  getWorkerDeadlineMs: (context: LambdaContext, startedAt: number, isBackground: boolean) => number;
  toRuntimeResponse: (event: unknown, context: LambdaContext, startedAt: number, isBackground: boolean) => string;
};

const FUNCTION_TIMEOUT_MS = 900_000;
const EMULATOR_RUN_LIMIT_MS = 30_000;
const PAST_THE_RUN_LIMIT_MS = 31_000;
const START_TIME = new Date("2026-01-01T00:00:00Z");
const MESSAGE_RESPONSE = 3;
const MESSAGE_ERROR = 4;
const SQS_BATCH_BYTE_LIMIT = 1024 * 1024;
const SQS_BATCH_ENTRY_LIMIT = 10;
const LARGE_EVENT_BODY_BYTES = 3_000_000;

const sentCommands: SentCommand[] = [];
/** The response rows the CLI has written for the request; empty while the worker is still running. */
let bridgeTable: TableItem[] = [];

function toCommand(operation: string) {
  return class {
    operation = operation;
    constructor(public input: Record<string, unknown>) {}
  };
}

class FakeClient {
  async send(command: SentCommand) {
    sentCommands.push(command);
    if (command.operation === "Query") {
      return { Items: bridgeTable };
    }
    if (command.operation === "GetItem") {
      return { Item: { at: { N: String(Date.now()) } } };
    }
    return {};
  }
}

const fakeSdk = {
  SQSClient: FakeClient,
  DynamoDBClient: FakeClient,
  SendMessageBatchCommand: toCommand("SendMessageBatch"),
  QueryCommand: toCommand("Query"),
  GetItemCommand: toCommand("GetItem"),
};

/**
 * The stub's source run as the CommonJS the Lambda runtime runs it as. It sits under a package of ES
 * modules here, so Node would not load the file itself that way.
 */
function loadStub(): BridgeStub {
  const stubSource = readFileSync(new URL("../../functions/emulator-bridge/index.js", import.meta.url), "utf8");
  const stubExports = {} as BridgeStub;
  const requireForStub = (request: string) => {
    if (request.startsWith("@aws-sdk/")) {
      return fakeSdk;
    }
    throw new Error(`The stub may only load the AWS SDK, not ${request}`);
  };
  new Function("exports", "require", stubSource)(stubExports, requireForStub);
  return stubExports;
}

const stub = loadStub();

const BUS_EVENT = { version: "0", id: "1", "detail-type": "driver.created", source: "app", detail: { driverID: "1" } };
const QUEUE_EVENT = { Records: [{ eventSource: "aws:sqs", body: "{}" }] };
const HTTP_EVENT = { version: "2.0", routeKey: "GET /drivers", requestContext: { http: { method: "GET" } } };

/** A context as the emulator hands it over: it says the whole timeout is left, whatever it will allow. */
function createContext(): LambdaContext {
  const timeoutAt = Date.now() + FUNCTION_TIMEOUT_MS;
  return {
    invokedFunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:my-function",
    functionName: "my-function",
    awsRequestId: "request-1",
    getRemainingTimeInMillis: () => timeoutAt - Date.now(),
  };
}

/** The deadline the worker was given, read back from the packets queued for the CLI. */
function readQueuedWorkerDeadline(): number {
  const queuedPackets = sentCommands
    .filter((command) => command.operation === "SendMessageBatch")
    .flatMap((command) => command.input.Entries as { MessageBody: string }[])
    .map((entry) => JSON.parse(entry.MessageBody) as { id: string; data: string });
  const invocationText = queuedPackets
    .filter((packet) => packet.id === "next-request-1")
    .map((packet) => Buffer.from(packet.data, "base64").toString("utf8"))
    .join("");
  const deadlineHeader = /Lambda-Runtime-Deadline-Ms: (\d+)/.exec(invocationText);
  return Number(deadlineHeader?.[1]);
}

function toResponseRows(type: number, body: string): TableItem[] {
  return [
    { type: { N: String(type) }, idx: { N: "0" }, data: { S: Buffer.from(body).toString("base64") }, final: { BOOL: false } },
    { type: { N: String(type) }, idx: { N: "1" }, data: { S: "" }, final: { BOOL: true } },
  ];
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(START_TIME);
  vi.spyOn(console, "log").mockImplementation(() => undefined);
  sentCommands.length = 0;
  bridgeTable = [];
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("isBackgroundInvocation", () => {
  it("treats an event bus event as background", () => {
    expect(stub.isBackgroundInvocation(BUS_EVENT, {})).toBe(true);
  });

  it("treats a schedule's own event as background", () => {
    const scheduledEvent = { "detail-type": "Scheduled Event", source: "aws.events", detail: {} };
    expect(stub.isBackgroundInvocation(scheduledEvent, {})).toBe(true);
  });

  it.each(["aws:sqs", "aws:s3", "aws:dynamodb", "aws:kinesis"])("treats a batch of %s records as background", (eventSource) => {
    expect(stub.isBackgroundInvocation({ Records: [{ eventSource }] }, {})).toBe(true);
  });

  it("treats a topic notification, which spells its source EventSource, as background", () => {
    expect(stub.isBackgroundInvocation({ Records: [{ EventSource: "aws:sns" }] }, {})).toBe(true);
  });

  it("keeps an HTTP API call waited on", () => {
    expect(stub.isBackgroundInvocation(HTTP_EVENT, {})).toBe(false);
  });

  it("keeps an event of an unknown shape waited on, as a direct invoke or a Step Functions task is", () => {
    expect(stub.isBackgroundInvocation({ type: "nightly" }, {})).toBe(false);
    expect(stub.isBackgroundInvocation({ Records: [{ eventSource: "custom" }] }, {})).toBe(false);
    expect(stub.isBackgroundInvocation({ Records: [] }, {})).toBe(false);
  });

  it("keeps an event that is not an object waited on", () => {
    expect(stub.isBackgroundInvocation(null, {})).toBe(false);
    expect(stub.isBackgroundInvocation(undefined, {})).toBe(false);
    expect(stub.isBackgroundInvocation("text", {})).toBe(false);
  });

  it("treats every event of a function flagged as background as background", () => {
    expect(stub.isBackgroundInvocation({ type: "nightly" }, { SST_LIVE_BACKGROUND: "true" })).toBe(true);
    expect(stub.isBackgroundInvocation(null, { SST_LIVE_BACKGROUND: "true" })).toBe(true);
  });

  it("ignores the flag when it is not exactly true", () => {
    expect(stub.isBackgroundInvocation({ type: "nightly" }, { SST_LIVE_BACKGROUND: "1" })).toBe(false);
  });
});

describe("getWorkerDeadlineMs", () => {
  it("gives a waited invocation the emulator's run limit, not the function's timeout", () => {
    expect(stub.getWorkerDeadlineMs(createContext(), Date.now(), false)).toBe(Date.now() + EMULATOR_RUN_LIMIT_MS);
  });

  it("gives a background invocation the function's own timeout", () => {
    expect(stub.getWorkerDeadlineMs(createContext(), Date.now(), true)).toBe(Date.now() + FUNCTION_TIMEOUT_MS);
  });
});

describe("toRuntimeResponse", () => {
  it("tells the CLI a background invocation's timeout, so its clock starts when a worker takes it", () => {
    const runtimeResponse = stub.toRuntimeResponse(QUEUE_EVENT, createContext(), Date.now(), true);
    expect(runtimeResponse).toContain(`\r\nSst-Background-Timeout-Ms: ${FUNCTION_TIMEOUT_MS}\r\n`);
  });

  it("sends no timeout with an invocation someone waits on, which keeps the stub's deadline", () => {
    const runtimeResponse = stub.toRuntimeResponse({ rawPath: "/" }, createContext(), Date.now(), false);
    expect(runtimeResponse).not.toContain("Sst-Background-Timeout-Ms");
  });
});

describe("handler", () => {
  it("reports a background invocation as done at the run limit while the worker is still running", async () => {
    const invocation = stub.handler(QUEUE_EVENT, createContext());
    await vi.advanceTimersByTimeAsync(PAST_THE_RUN_LIMIT_MS);

    await expect(invocation).resolves.toBeUndefined();
    expect(readQueuedWorkerDeadline()).toBe(START_TIME.getTime() + FUNCTION_TIMEOUT_MS);
  });

  it("fails a waited invocation at the run limit when the worker has not answered", async () => {
    const invocation = expect(stub.handler(HTTP_EVENT, createContext())).rejects.toThrow(
      "no response from the local worker for my-function",
    );
    await vi.advanceTimersByTimeAsync(PAST_THE_RUN_LIMIT_MS);

    await invocation;
    expect(readQueuedWorkerDeadline()).toBe(START_TIME.getTime() + EMULATOR_RUN_LIMIT_MS);
  });

  it("queues an event of several megabytes in batches SQS accepts, in order", async () => {
    bridgeTable = toResponseRows(MESSAGE_RESPONSE, JSON.stringify({ statusCode: 200 }));
    const largeEvent = { ...HTTP_EVENT, body: "x".repeat(LARGE_EVENT_BODY_BYTES) };

    await stub.handler(largeEvent, createContext());

    const queuedBatches = sentCommands
      .filter((command) => command.operation === "SendMessageBatch")
      .map((command) => command.input.Entries as { MessageBody: string }[]);
    const batchByteCounts = queuedBatches.map((entries) =>
      entries.reduce((byteCount, entry) => byteCount + Buffer.byteLength(entry.MessageBody, "utf8"), 0),
    );
    expect(Math.max(...batchByteCounts)).toBeLessThanOrEqual(SQS_BATCH_BYTE_LIMIT);
    expect(Math.max(...queuedBatches.map((entries) => entries.length))).toBeLessThanOrEqual(SQS_BATCH_ENTRY_LIMIT);

    const invocationPackets = queuedBatches
      .flat()
      .map((entry) => JSON.parse(entry.MessageBody) as { id: string; index: number; data: string })
      .filter((packet) => packet.id === "next-request-1");
    expect(invocationPackets.map((packet) => packet.index)).toEqual(invocationPackets.map((_packet, position) => position));
    const invocationText = invocationPackets.map((packet) => Buffer.from(packet.data, "base64").toString("utf8")).join("");
    expect(invocationText.endsWith(JSON.stringify(largeEvent))).toBe(true);
  });

  it("returns the worker's answer to a background invocation that ends inside the run limit", async () => {
    bridgeTable = toResponseRows(MESSAGE_RESPONSE, JSON.stringify({ batchItemFailures: [] }));

    await expect(stub.handler(QUEUE_EVENT, createContext())).resolves.toEqual({ batchItemFailures: [] });
  });

  it("still fails a background invocation whose worker failed inside the run limit, so the emulator retries it", async () => {
    bridgeTable = toResponseRows(MESSAGE_ERROR, JSON.stringify({ errorType: "Error", errorMessage: "handler failed" }));

    await expect(stub.handler(BUS_EVENT, createContext())).rejects.toThrow("handler failed");
  });
});
