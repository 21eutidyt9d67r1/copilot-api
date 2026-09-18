import { afterEach, beforeEach, expect, mock, test } from "bun:test"

import type { ResponsesResult } from "~/lib/types/responses"

type ListenerEvent = {
  data?: unknown
  error?: unknown
  message?: string
}

type Listener = (event: ListenerEvent) => void

type MockWebSocketInit = {
  headers?: Record<string, string>
  proxy?: string
}

const originalClearTimeout = globalThis.clearTimeout
const originalFetch = globalThis.fetch
const originalSetTimeout = globalThis.setTimeout
const originalDateNow = Date.now
const proxyEnvKeys = [
  "http_proxy",
  "HTTP_PROXY",
  "https_proxy",
  "HTTPS_PROXY",
  "npm_config_http_proxy",
  "NPM_CONFIG_HTTP_PROXY",
  "npm_config_https_proxy",
  "NPM_CONFIG_HTTPS_PROXY",
  "npm_config_proxy",
  "NPM_CONFIG_PROXY",
  "all_proxy",
  "ALL_PROXY",
  "no_proxy",
  "NO_PROXY",
  "npm_config_no_proxy",
  "NPM_CONFIG_NO_PROXY",
] as const

type ProxyEnvKey = (typeof proxyEnvKeys)[number]

class MockWebSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSING = 2
  static readonly CLOSED = 3
  static autoComplete = true
  static closeAfterComplete = false
  static failOpen = false
  static failOpenEvent: ListenerEvent | null = null
  static neverOpen = false
  static openDelayMs = 0
  static instances: Array<MockWebSocket> = []

  readonly sent: Array<string> = []
  readonly init: MockWebSocketInit
  readonly url: string
  readyState = MockWebSocket.CONNECTING

  private readonly listeners = new Map<string, Set<Listener>>()

  constructor(url: string, init: MockWebSocketInit) {
    this.init = init
    this.url = url
    MockWebSocket.instances.push(this)
    originalSetTimeout(() => {
      if (MockWebSocket.neverOpen) return
      if (MockWebSocket.failOpen) {
        this.readyState = MockWebSocket.CLOSED
        this.emit("error", MockWebSocket.failOpenEvent ?? {})
        return
      }

      this.readyState = MockWebSocket.OPEN
      this.emit("open", {})
    }, MockWebSocket.openDelayMs)
  }

  addEventListener(event: string, listener: Listener): void {
    const listeners = this.listeners.get(event) ?? new Set<Listener>()
    listeners.add(listener)
    this.listeners.set(event, listeners)
  }

  removeEventListener(event: string, listener: Listener): void {
    this.listeners.get(event)?.delete(listener)
  }

  send(data: string): void {
    this.sent.push(data)

    if (MockWebSocket.autoComplete) {
      originalSetTimeout(() => {
        this.completeLatestResponse()
      }, 0)
    }
  }

  close(): void {
    if (this.readyState === MockWebSocket.CLOSED) {
      return
    }

    this.readyState = MockWebSocket.CLOSED
    this.emit("close", {})
  }

  emitError(payload: ListenerEvent): void {
    this.emit("error", payload)
  }

  emitMessage(data: unknown): void {
    this.emit("message", { data })
  }

  listenerCount(event: string): number {
    return this.listeners.get(event)?.size ?? 0
  }

  completeLatestResponse(): void {
    const latestSent = this.sent.at(-1)
    if (!latestSent) {
      throw new Error("No websocket request to complete")
    }

    const parsed = JSON.parse(latestSent) as { model: string }
    this.emit("message", {
      data: JSON.stringify({
        response: createResponsesResult(
          parsed.model,
          `resp-${this.sent.length}`,
        ),
        sequence_number: 1,
        type: "response.completed",
      }),
    })

    if (MockWebSocket.closeAfterComplete) {
      originalSetTimeout(() => {
        this.close()
      }, 0)
    }
  }

  private emit(event: string, payload: ListenerEvent): void {
    for (const listener of this.listeners.get(event) ?? []) {
      listener(payload)
    }
  }
}

class MockAgent {
  close(): Promise<void> {
    return Promise.resolve()
  }

  destroy(): void {}
}

class MockProxyAgent extends MockAgent {
  readonly proxyUrl: string

  constructor(proxyUrl: string) {
    super()
    this.proxyUrl = proxyUrl
  }
}

const setGlobalDispatcherMock = mock((_dispatcher: unknown) => {})
const actualUndici = await import("undici")

await mock.module("undici", () => ({
  ...actualUndici,
  Agent: MockAgent,
  ProxyAgent: MockProxyAgent,
  setGlobalDispatcher: setGlobalDispatcherMock,
  WebSocket: MockWebSocket,
}))

const { state } = await import("~/lib/state")
const { createResponses } = await import("~/services/copilot/create-responses")
const {
  createPooledWebSocketStream,
  ResponsesWebSocketInactivityTimeoutError,
  ResponsesWebSocketOpenTimeoutError,
  WebSocketMessageBuffer,
} = await import("~/services/responses-websocket")
const { createResponsesSafeStream } = await import(
  "~/services/responses-websocket-helpers"
)
const { closeResponsesWebSocketBinding } = await import(
  "../src/services/copilot/create-responses"
)

const originalState = {
  accountType: state.accountType,
  copilotApiUrl: state.copilotApiUrl,
  copilotToken: state.copilotToken,
  vsCodeDeviceId: state.vsCodeDeviceId,
  vsCodeVersion: state.vsCodeVersion,
}

const createResponsesResult = (
  model: string,
  id = "resp-test",
): ResponsesResult => ({
  created_at: 0,
  error: null,
  id,
  incomplete_details: null,
  instructions: null,
  metadata: null,
  model,
  object: "response",
  output: [],
  output_text: "",
  parallel_tool_calls: false,
  status: "completed",
  temperature: null,
  tool_choice: "auto",
  tools: [],
  top_p: null,
  usage: null,
})

beforeEach(() => {
  MockWebSocket.autoComplete = true
  MockWebSocket.closeAfterComplete = false
  MockWebSocket.failOpen = false
  MockWebSocket.failOpenEvent = null
  MockWebSocket.neverOpen = false
  MockWebSocket.openDelayMs = 0
  MockWebSocket.instances = []
  state.accountType = "individual"
  state.copilotApiUrl = "https://api.githubcopilot.com"
  state.copilotToken = "test-token"
  state.vsCodeDeviceId = "device-1"
  state.vsCodeVersion = "1.120.0"
})

afterEach(() => {
  MockWebSocket.autoComplete = true
  MockWebSocket.closeAfterComplete = false
  MockWebSocket.failOpen = false
  MockWebSocket.failOpenEvent = null
  MockWebSocket.neverOpen = false
  MockWebSocket.openDelayMs = 0
  for (const websocket of MockWebSocket.instances) {
    websocket.close()
  }

  state.accountType = originalState.accountType
  state.copilotApiUrl = originalState.copilotApiUrl
  state.copilotToken = originalState.copilotToken
  state.vsCodeDeviceId = originalState.vsCodeDeviceId
  state.vsCodeVersion = originalState.vsCodeVersion
  ;(
    globalThis as unknown as { clearTimeout: typeof clearTimeout }
  ).clearTimeout = originalClearTimeout
  ;(globalThis as unknown as { setTimeout: typeof setTimeout }).setTimeout =
    originalSetTimeout
  Date.now = originalDateNow
  globalThis.fetch = originalFetch
})

test("Responses websocket pool reuses the same connection for matching pool keys", async () => {
  await collectResponsesStream("request-1")
  await collectResponsesStream("request-1")

  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(2)
})

test("Responses websocket binding closes only its upstream connection", async () => {
  await collectResponsesStream("request-binding-a", {
    connectionId: "connection-a",
  })
  await collectResponsesStream("request-binding-b", {
    connectionId: "connection-b",
  })

  closeResponsesWebSocketBinding("connection-a")
  await waitFor(
    () => MockWebSocket.instances[0]?.readyState === MockWebSocket.CLOSED,
  )

  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
  expect(MockWebSocket.instances[1]?.readyState).toBe(MockWebSocket.OPEN)
})

test("Responses websocket pool rotates a connection before the upstream lifetime limit", async () => {
  let now = 1_000
  Date.now = () => now

  await collectResponsesStream("request-1")
  now += 55 * 60_000
  await collectResponsesStream("request-1")

  expect(MockWebSocket.instances).toHaveLength(2)
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
  expect(MockWebSocket.instances[1]?.sent).toHaveLength(1)
})

test("Responses websocket remains reusable when the consumer stops after the terminal chunk", async () => {
  const stream = createResponsesSafeStream(
    createTestPooledStream("terminal-break"),
  )
  for await (const chunk of stream) {
    expect(chunk.event).toBe("response.completed")
    break
  }

  await collectStreamChunks(createTestPooledStream("terminal-break"))

  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(2)
})

test("Responses websocket does not reuse a pooled connection for an already aborted request", async () => {
  await collectStreamChunks(createTestPooledStream("already-aborted"))
  const controller = new AbortController()
  controller.abort(new Error("cancelled before start"))

  expect(
    await getRejectedError(
      collectStreamChunks(
        createTestPooledStream("already-aborted", {
          signal: controller.signal,
        }),
      ),
    ),
  ).toHaveProperty("message", "cancelled before start")
  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(1)
})

test("Responses websocket open failure includes the underlying reason", async () => {
  MockWebSocket.failOpen = true
  MockWebSocket.failOpenEvent = {
    error: new Error("tls handshake failed"),
  }

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )

  const chunks = await collectStreamChunks(response as AsyncIterable<unknown>)

  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("error")
  expect(chunks[0]?.data).toContain(
    '"message":"Failed to create responses websocket: tls handshake failed"',
  )
})

test("Responses websocket pool separates different request IDs", async () => {
  await collectResponsesStream("request-1")
  await collectResponsesStream("request-2")

  expect(MockWebSocket.instances).toHaveLength(2)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(1)
  expect(MockWebSocket.instances[1]?.sent).toHaveLength(1)
})

test("Responses websocket does not open until the stream is consumed", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )

  expect(MockWebSocket.instances).toHaveLength(0)

  const iterator = (response as AsyncIterable<unknown>)[Symbol.asyncIterator]()
  const firstChunk = iterator.next()

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(1)

  MockWebSocket.instances[0]?.completeLatestResponse()
  await firstChunk
  await iterator.next()
})

test("Responses websocket serializes concurrent requests on one connection", async () => {
  MockWebSocket.autoComplete = false

  const firstResponse = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const firstIterator = (firstResponse as AsyncIterable<unknown>)[
    Symbol.asyncIterator
  ]()
  const firstChunk = firstIterator.next()

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  const secondPromise = collectResponsesStream("request-1")
  await new Promise<void>((resolve) => originalSetTimeout(resolve, 10))
  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(1)

  MockWebSocket.instances[0]?.completeLatestResponse()
  await firstChunk
  await firstIterator.next()

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 2)
  MockWebSocket.instances[0]?.completeLatestResponse()
  await secondPromise

  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.sent).toHaveLength(2)
})

test("Responses limits oversized generations across connections", async () => {
  MockWebSocket.autoComplete = false

  const payloadBytes = 5 * 1024 * 1024
  const promises = Array.from({ length: 5 }, (_, index) =>
    collectResponsesStream(`concurrent-request-${index + 1}`, {
      payloadBytes,
    }),
  )

  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 4,
  )
  expect(MockWebSocket.instances).toHaveLength(4)

  MockWebSocket.instances[0]?.completeLatestResponse()
  await promises[0]

  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 5,
  )
  expect(MockWebSocket.instances).toHaveLength(5)

  for (const websocket of MockWebSocket.instances.slice(1)) {
    websocket.completeLatestResponse()
  }
  await Promise.all(promises.slice(1))
})

test("Responses allows normal generations to use available capacity", async () => {
  MockWebSocket.autoComplete = false

  const promises = [
    collectResponsesStream("normal-concurrent-request-1"),
    collectResponsesStream("normal-concurrent-request-2"),
    collectResponsesStream("normal-concurrent-request-3"),
  ]

  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 3,
  )
  for (const websocket of MockWebSocket.instances) {
    websocket.completeLatestResponse()
  }
  await Promise.all(promises)

  expect(MockWebSocket.instances).toHaveLength(3)
})

test("Responses prioritizes user requests over background subagents", async () => {
  MockWebSocket.autoComplete = false

  const activePromises = Array.from({ length: 12 }, (_, index) =>
    collectResponsesStream(`active-priority-request-${index + 1}`),
  )
  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 12,
  )

  const backgroundPromise = collectResponsesStream("queued-background", {
    subagentMarker: {
      agent_id: "memory-agent",
      agent_type: "memory_consolidation",
      session_id: "memory-session",
    },
  })
  const userPromise = collectResponsesStream("queued-user")
  await new Promise<void>((resolve) => originalSetTimeout(resolve, 10))
  expect(MockWebSocket.instances).toHaveLength(12)

  MockWebSocket.instances[0]?.completeLatestResponse()
  await activePromises[0]
  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 13,
  )
  const admittedUserPayload = JSON.parse(
    MockWebSocket.instances[12]?.sent[0] ?? "{}",
  ) as { initiator?: unknown }
  expect(admittedUserPayload.initiator).toBe("user")

  MockWebSocket.instances[12]?.completeLatestResponse()
  await userPromise
  await waitFor(
    () =>
      MockWebSocket.instances.filter((websocket) => websocket.sent.length > 0)
        .length === 14,
  )
  const admittedBackgroundPayload = JSON.parse(
    MockWebSocket.instances[13]?.sent[0] ?? "{}",
  ) as { initiator?: unknown }
  expect(admittedBackgroundPayload.initiator).toBe("agent")

  MockWebSocket.instances[13]?.completeLatestResponse()
  for (const websocket of MockWebSocket.instances.slice(1, 12)) {
    websocket.completeLatestResponse()
  }
  await Promise.all([...activePromises.slice(1), backgroundPromise])
})

test("Responses websocket stream failure includes the underlying reason", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  MockWebSocket.instances[0]?.emitError({
    error: new Error("socket hang up"),
  })

  const chunks = await chunksPromise

  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("error")
  expect(chunks[0]?.data).toContain(
    '"message":"Upstream connection lost, Responses websocket stream error: socket hang up"',
  )
})

test("Responses websocket closes the upstream generation when aborted", async () => {
  MockWebSocket.autoComplete = false
  const controller = new AbortController()

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-abort",
      signal: controller.signal,
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  controller.abort()
  const chunks = await chunksPromise

  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
  expect(chunks).toEqual([])
})

test("Responses websocket retries transient errors on a fresh connection", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "service_unavailable",
        message: "internal server error",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  MockWebSocket.instances[1]?.completeLatestResponse()

  const chunks = await chunksPromise

  expect(MockWebSocket.instances).toHaveLength(2)
  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("response.completed")
})

test("Responses websocket falls back to HTTP after repeated transient errors", async () => {
  MockWebSocket.autoComplete = false
  const fetchMock = mock((_url: string | URL | Request, _init?: RequestInit) =>
    Promise.resolve(
      new Response(
        `event: response.completed\ndata: ${JSON.stringify({
          response: createResponsesResult("gpt-6-astra", "resp-http"),
          sequence_number: 1,
          type: "response.completed",
        })}\n\n`,
        {
          headers: { "content-type": "text/event-stream" },
          status: 200,
        },
      ),
    ),
  )
  globalThis.fetch = fetchMock as unknown as typeof fetch

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-http-fallback",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  for (let index = 0; index < 3; index += 1) {
    await waitFor(() => MockWebSocket.instances[index]?.sent.length === 1)
    MockWebSocket.instances[index]?.emitMessage(
      JSON.stringify({
        error: {
          code: "internal_error",
          message: "internal server error",
        },
        type: "error",
      }),
    )
  }

  const chunks = await chunksPromise

  expect(MockWebSocket.instances).toHaveLength(3)
  expect(fetchMock).toHaveBeenCalledTimes(1)
  expect(chunks.at(-1)?.event).toBe("response.completed")
  const fallbackPayload = JSON.parse(
    fetchMock.mock.calls[0]?.[1]?.body as string,
  ) as Record<string, unknown>
  expect(fallbackPayload.stream).toBe(true)
  expect(fallbackPayload.type).toBeUndefined()
  expect(fallbackPayload.initiator).toBeUndefined()
})

test("Responses websocket retries response.failed internal errors", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-response-failed",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      response: {
        error: {
          code: "internal_error",
          message: "internal server error",
        },
        status: "failed",
      },
      type: "response.failed",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  MockWebSocket.instances[1]?.completeLatestResponse()

  const chunks = await chunksPromise

  expect(MockWebSocket.instances).toHaveLength(2)
  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("response.completed")
})

test("Responses websocket retries an upstream connection lifetime error", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "invalid_request_body",
        message:
          "Responses websocket connection limit reached (60 minutes). Create a new websocket connection to continue.",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  MockWebSocket.instances[1]?.completeLatestResponse()

  const chunks = await chunksPromise

  expect(MockWebSocket.instances).toHaveLength(2)
  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("response.completed")
})

test("Responses websocket recovers invalid encrypted content error codes", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: [
        { content: "Continue", role: "user", type: "message" },
        {
          encrypted_content: "gAAA-invalid-SVo=",
          id: "reasoning-1",
          type: "reasoning",
        },
      ],
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "invalid_request_body",
        message:
          "The encrypted content gAAA...SVo= could not be verified. Reason: Encrypted content could not be decrypted or parsed.",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  const retryPayload = JSON.parse(
    MockWebSocket.instances[1]?.sent[0] ?? "{}",
  ) as { input?: Array<Record<string, unknown>> }
  MockWebSocket.instances[1]?.completeLatestResponse()
  const chunks = await chunksPromise

  expect(retryPayload.input?.some((item) => "encrypted_content" in item)).toBe(
    false,
  )
  expect(chunks.at(-1)?.event).toBe("response.completed")
})

test("Responses websocket replaces all encrypted input for generic decryption errors", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: [
        { content: "Continue", role: "user", type: "message" },
        {
          author: "/root/worker",
          content: [
            {
              text: "Message Type: MESSAGE",
              type: "input_text",
            },
            {
              encrypted_content: "nested-invalid-cipher",
              type: "encrypted_content",
            },
          ],
          id: "agent-message-1",
          recipient: "/root",
          type: "agent_message",
        },
        {
          encrypted_content: "first-invalid-cipher",
          id: "reasoning-1",
          summary: [{ text: "First recovered summary", type: "summary_text" }],
          type: "reasoning",
        },
        {
          encrypted_content: "second-invalid-cipher",
          id: "reasoning-2",
          summary: [{ text: "Second recovered summary", type: "summary_text" }],
          type: "reasoning",
        },
      ],
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  const initialPayload = JSON.parse(
    MockWebSocket.instances[0]?.sent[0] ?? "{}",
  ) as { input?: Array<Record<string, unknown>> }
  expect(JSON.stringify(initialPayload.input)).not.toContain(
    "nested-invalid-cipher",
  )
  expect(JSON.stringify(initialPayload.input)).not.toContain(
    '"type":"encrypted_content"',
  )
  expect(JSON.stringify(initialPayload.input)).toContain("first-invalid-cipher")
  expect(JSON.stringify(initialPayload.input)).toContain(
    "second-invalid-cipher",
  )
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "invalid_request_body",
        message:
          "Encrypted function output content could not be decrypted or decoded.",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  const retryPayload = JSON.parse(
    MockWebSocket.instances[1]?.sent[0] ?? "{}",
  ) as { input?: Array<Record<string, unknown>> }
  MockWebSocket.instances[1]?.completeLatestResponse()
  const chunks = await chunksPromise

  expect(retryPayload.input?.some((item) => "encrypted_content" in item)).toBe(
    false,
  )
  expect(JSON.stringify(retryPayload.input)).not.toContain(
    "nested-invalid-cipher",
  )
  expect(JSON.stringify(retryPayload.input)).toContain("Message Type: MESSAGE")
  expect(
    retryPayload.input?.filter((item) => item.role === "assistant"),
  ).toHaveLength(2)
  expect(chunks.at(-1)?.event).toBe("response.completed")
})

test("Responses websocket removes an orphaned custom tool output after rejection", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: [
        {
          call_id: "call-orphaned",
          output: "stale output",
          type: "custom_tool_call_output",
        },
        { content: "Continue", role: "user", type: "message" },
      ],
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "invalid_request_body",
        message:
          "No tool call found for custom tool call output with call_id call-orphaned.",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  const retryPayload = JSON.parse(
    MockWebSocket.instances[1]?.sent[0] ?? "{}",
  ) as { input?: Array<Record<string, unknown>> }
  MockWebSocket.instances[1]?.completeLatestResponse()
  const chunks = await chunksPromise

  expect(
    retryPayload.input?.some((item) => item.call_id === "call-orphaned"),
  ).toBe(false)
  expect(chunks.at(-1)?.event).toBe("response.completed")
})

test("Responses websocket does not retry an orphaned tool output with empty context", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: [
        {
          call_id: "call-only-orphan",
          output: "stale output",
          type: "custom_tool_call_output",
        },
      ],
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "invalid_request_body",
        message:
          "No tool call found for custom tool call output with call_id call-only-orphan.",
      },
      type: "error",
    }),
  )
  const chunks = await chunksPromise

  expect(MockWebSocket.instances).toHaveLength(1)
  expect(chunks.at(-1)?.event).toBe("error")
})

test("Responses websocket retries prompt token overflow by dropping oldest complete tool groups", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: [
        {
          arguments: "{}",
          call_id: "old-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "old-call",
          output: "x".repeat(20_000),
          type: "function_call_output",
        },
        { content: "Continue", role: "user", type: "message" },
      ],
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.emitMessage(
    JSON.stringify({
      error: {
        code: "model_max_prompt_tokens_exceeded",
        message: "prompt token count of 1253375 exceeds the limit of 922000",
      },
      type: "error",
    }),
  )

  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  const retryPayload = JSON.parse(
    MockWebSocket.instances[1]?.sent[0] ?? "{}",
  ) as { input?: Array<Record<string, unknown>> }
  MockWebSocket.instances[1]?.completeLatestResponse()
  const chunks = await chunksPromise

  expect(retryPayload.input?.some((item) => item.call_id === "old-call")).toBe(
    false,
  )
  expect(retryPayload.input?.some((item) => item.role === "user")).toBe(true)
  expect(chunks.at(-1)?.event).toBe("response.completed")
})

test("Responses websocket emits an error event when the websocket closes without a terminal response", async () => {
  MockWebSocket.autoComplete = false

  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    },
  )
  const chunksPromise = collectStreamChunks(response as AsyncIterable<unknown>)

  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  MockWebSocket.instances[0]?.close()

  const chunks = await chunksPromise

  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("error")
  expect(chunks[0]?.data).toContain(
    '"message":"Responses websocket ended without a terminal response, retry your request."',
  )
})

test("Responses websocket passes HTTPS proxy env to Bun websocket init", async () => {
  const proxyEnv = clearProxyEnv()
  process.env.HTTPS_PROXY = "http://127.0.0.1:8080"

  try {
    await collectResponsesStream("proxy-request")

    expect(MockWebSocket.instances[0]?.init.proxy).toBe("http://127.0.0.1:8080")
  } finally {
    restoreProxyEnv(proxyEnv)
  }
})

test("Responses websocket honors NO_PROXY when resolving Bun websocket proxy", async () => {
  const proxyEnv = clearProxyEnv()
  process.env.HTTPS_PROXY = "http://127.0.0.1:8080"
  process.env.NO_PROXY = "api.githubcopilot.com"

  try {
    await collectResponsesStream("no-proxy-request")

    expect(MockWebSocket.instances[0]?.init.proxy).toBeUndefined()
  } finally {
    restoreProxyEnv(proxyEnv)
  }
})

test("Responses websocket opening has a real deadline", async () => {
  MockWebSocket.neverOpen = true
  const stream = createTestPooledStream("never-opens", {
    openTimeoutMs: 5,
  })

  expect(await getRejectedError(collectStreamChunks(stream))).toBeInstanceOf(
    ResponsesWebSocketOpenTimeoutError,
  )
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
})

test("Responses websocket can open just before its deadline", async () => {
  MockWebSocket.openDelayMs = 5
  const stream = createTestPooledStream("opens-in-time", {
    openTimeoutMs: 25,
  })

  const chunksPromise = collectStreamChunks(stream)
  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.completeLatestResponse()

  const chunks = await chunksPromise
  expect(chunks).toHaveLength(1)
})

test("Responses websocket active streams time out independently", async () => {
  MockWebSocket.autoComplete = false
  const stalled = createTestPooledStream("stalled", {
    streamInactivityTimeoutMs: 5,
  })
  const healthy = createTestPooledStream("healthy", {
    streamInactivityTimeoutMs: 100,
  })
  const stalledResult = collectStreamChunks(stalled)
  const healthyResult = collectStreamChunks(healthy)

  await waitFor(
    () =>
      MockWebSocket.instances.length === 2
      && MockWebSocket.instances.every(
        (websocket) => websocket.sent.length > 0,
      ),
  )
  MockWebSocket.instances[1]?.completeLatestResponse()

  expect(await getRejectedError(stalledResult)).toBeInstanceOf(
    ResponsesWebSocketInactivityTimeoutError,
  )
  expect(await healthyResult).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
  expect(MockWebSocket.instances[1]?.readyState).toBe(MockWebSocket.OPEN)
})

test("Responses websocket messages reset the active-stream deadline", async () => {
  MockWebSocket.autoComplete = false
  const chunksPromise = collectStreamChunks(
    createTestPooledStream("periodic", { streamInactivityTimeoutMs: 15 }),
  )
  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  MockWebSocket.instances[0]?.emitMessage(
    '{"type":"response.output_text.delta"}',
  )
  await delay(8)
  MockWebSocket.instances[0]?.emitMessage(
    '{"type":"response.output_text.delta"}',
  )
  await delay(8)
  MockWebSocket.instances[0]?.completeLatestResponse()

  expect(await chunksPromise).toHaveLength(3)
})

test("Responses websocket terminal events clear active timers", async () => {
  MockWebSocket.autoComplete = false
  const chunksPromise = collectStreamChunks(
    createTestPooledStream("terminal-clears", {
      streamInactivityTimeoutMs: 5,
    }),
  )
  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)
  MockWebSocket.instances[0]?.completeLatestResponse()

  expect(await chunksPromise).toHaveLength(1)
  await delay(10)
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.OPEN)
})

test("Responses websocket late idle events invalidate pooled connections", async () => {
  await collectStreamChunks(createTestPooledStream("late-event"))
  expect(MockWebSocket.instances).toHaveLength(1)
  expect(MockWebSocket.instances[0]?.listenerCount("message")).toBe(1)

  MockWebSocket.instances[0]?.emitMessage(
    '{"type":"response.output_text.delta"}',
  )
  await Promise.resolve()
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)

  await collectStreamChunks(createTestPooledStream("late-event"))
  expect(MockWebSocket.instances).toHaveLength(2)
})

test("Responses websocket cancellation is quiet when wrapped as a Responses stream", async () => {
  MockWebSocket.autoComplete = false
  const controller = new AbortController()
  const source = createTestPooledStream("cancelled", {
    signal: controller.signal,
  })
  const chunksPromise = collectStreamChunks(
    createResponsesSafeStream(source, { signal: controller.signal }),
  )
  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  controller.abort()

  expect(await chunksPromise).toEqual([])
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
})

test("Responses websocket cancellation while connecting closes the socket", async () => {
  MockWebSocket.neverOpen = true
  const controller = new AbortController()
  const chunksPromise = collectStreamChunks(
    createResponsesSafeStream(
      createTestPooledStream("cancel-connect", {
        signal: controller.signal,
      }),
      { signal: controller.signal },
    ),
  )
  await waitFor(() => MockWebSocket.instances.length === 1)

  controller.abort()

  expect(await chunksPromise).toEqual([])
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)
})

test("Responses websocket buffer tracks bytes, binary data, and dequeue order", async () => {
  const buffer = new WebSocketMessageBuffer(32, 4)
  const binary = new TextEncoder().encode("bc")

  expect(buffer.enqueue("a")).toBe(true)
  expect(buffer.enqueue(binary)).toBe(true)
  expect(buffer.bufferedBytes).toBe(3)
  expect(buffer.bufferedMessages).toBe(2)
  expect(await buffer.dequeue()).toBe("a")
  expect(buffer.bufferedBytes).toBe(2)
  expect(await buffer.dequeue()).toBe("bc")
  expect(buffer.bufferedBytes).toBe(0)
  expect(buffer.bufferedMessages).toBe(0)
})

test("Responses websocket buffer overflow emits one error and invalidates the socket", async () => {
  MockWebSocket.autoComplete = false
  const source = createTestPooledStream("overflow", {
    maxBufferedBytes: 8,
    maxBufferedMessages: 2,
  })
  const chunksPromise = collectStreamChunks(createResponsesSafeStream(source))
  await waitFor(() => MockWebSocket.instances[0]?.sent.length === 1)

  MockWebSocket.instances[0]?.emitMessage("1234")
  MockWebSocket.instances[0]?.emitMessage("5678")
  MockWebSocket.instances[0]?.emitMessage("overflow")

  const chunks = await chunksPromise
  expect(chunks).toHaveLength(1)
  expect(chunks[0]?.event).toBe("error")
  expect(chunks[0]?.data).toContain("websocket buffer exceeded")
  expect(MockWebSocket.instances[0]?.readyState).toBe(MockWebSocket.CLOSED)

  const nextChunksPromise = collectStreamChunks(
    createTestPooledStream("overflow"),
  )
  await waitFor(() => MockWebSocket.instances[1]?.sent.length === 1)
  MockWebSocket.instances[1]?.completeLatestResponse()
  await nextChunksPromise
  expect(MockWebSocket.instances).toHaveLength(2)
})

const createTestPooledStream = (
  poolKey: string,
  overrides: {
    maxBufferedBytes?: number
    maxBufferedMessages?: number
    openTimeoutMs?: number
    signal?: AbortSignal
    streamInactivityTimeoutMs?: number
  } = {},
): AsyncIterable<{ data?: string; event?: string }> =>
  createPooledWebSocketStream(
    {
      headers: {},
      payload: { model: "gpt-test" },
      poolKey: `test-${poolKey}`,
      signal: overrides.signal,
      url: "wss://api.githubcopilot.com/responses",
    },
    {
      createChunk: (data) => {
        const parsed = JSON.parse(data) as { type?: string }
        return { data, event: parsed.type }
      },
      isTerminalChunk: (chunk) => chunk.event === "response.completed",
      maxBufferedBytes: overrides.maxBufferedBytes ?? 1024,
      maxBufferedMessages: overrides.maxBufferedMessages ?? 32,
      openErrorMessage: "open failed",
      openTimeoutMs: overrides.openTimeoutMs ?? 100,
      poolIdleTimeoutMs: 1000,
      streamErrorMessage: "stream failed",
      streamInactivityTimeoutMs: overrides.streamInactivityTimeoutMs ?? 100,
      terminalChunkMissingMessage: "terminal missing",
    },
  )

const delay = async (milliseconds: number): Promise<void> =>
  await new Promise<void>((resolve) => {
    originalSetTimeout(resolve, milliseconds)
  })

const getRejectedError = async (promise: Promise<unknown>): Promise<Error> => {
  try {
    await promise
  } catch (error) {
    return error instanceof Error ? error : new Error(String(error))
  }
  throw new Error("Expected promise to reject")
}

const collectResponsesStream = async (
  requestId: string,
  options: {
    connectionId?: string
    payloadBytes?: number
    subagentMarker?: {
      agent_id: string
      agent_type: string
      session_id: string
    }
  } = {},
): Promise<void> => {
  const response = await createResponses(
    {
      input: "hello",
      model: "gpt-test",
      stream: true,
    },
    {
      initiator: "user",
      requestId,
      ...options,
      transport: "websocket",
      vision: false,
    },
  )

  for await (const _chunk of response as AsyncIterable<unknown>) {
    // consume stream
  }
}

const collectStreamChunks = async (
  stream: AsyncIterable<unknown>,
): Promise<Array<{ data?: string; event?: string; id?: string | number }>> => {
  const chunks: Array<{ data?: string; event?: string; id?: string | number }> =
    []

  for await (const chunk of stream as AsyncIterable<{
    data?: string
    event?: string
    id?: string | number
  }>) {
    chunks.push(chunk)
  }

  return chunks
}

const waitFor = async (predicate: () => boolean): Promise<void> => {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    if (predicate()) {
      return
    }

    await new Promise<void>((resolve) => {
      originalSetTimeout(resolve, 0)
    })
  }

  throw new Error("Timed out waiting for condition")
}

const clearProxyEnv = (): Map<ProxyEnvKey, string | undefined> => {
  const originalValues = new Map<ProxyEnvKey, string | undefined>()

  for (const key of proxyEnvKeys) {
    originalValues.set(key, process.env[key])
    delete process.env[key]
  }

  return originalValues
}

const restoreProxyEnv = (
  originalValues: Map<ProxyEnvKey, string | undefined>,
): void => {
  for (const key of proxyEnvKeys) {
    const value = originalValues.get(key)
    if (value === undefined) {
      delete process.env[key]
      continue
    }

    process.env[key] = value
  }
}
