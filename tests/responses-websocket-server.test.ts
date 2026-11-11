import { afterEach, describe, expect, test } from "bun:test"

import {
  closeResponsesWebSocket,
  closeResponsesPayloadWorkers,
  getResponsesStreamErrorMessage,
  handleResponsesWebSocketMessage,
  parseResponsesWebSocketPayload,
  prepareResponsesWebSocketRequest,
  readSseData,
  startResponsesWebSocketKeepAlive,
} from "~/responses-websocket-server"

afterEach(closeResponsesPayloadWorkers)

describe("Responses WebSocket server", () => {
  test("accepts response.create payloads", () => {
    expect(
      parseResponsesWebSocketPayload(
        JSON.stringify({ type: "response.create", model: "gpt-5.6-sol" }),
      ),
    ).toEqual({ type: "response.create", model: "gpt-5.6-sol" })
  })

  test("rejects unsupported event types", () => {
    expect(() =>
      parseResponsesWebSocketPayload(JSON.stringify({ type: "ping" })),
    ).toThrow("Unsupported WebSocket event type: ping")
  })

  test("accepts response.cancel payloads", () => {
    expect(
      parseResponsesWebSocketPayload(
        JSON.stringify({ type: "response.cancel" }),
      ),
    ).toEqual({ type: "response.cancel" })
  })

  test.each([0, 1024 * 1024])(
    "prepares cancellation with %i padding without starting a request",
    async (padding) => {
      const request = await prepareResponsesWebSocketRequest(
        JSON.stringify({
          type: "response.cancel",
          padding: "x".repeat(padding),
        }),
      )
      expect(request.type).toBe("response.cancel")
      expect(request.body).toBeUndefined()
    },
  )

  test("extracts data from chunked SSE events", async () => {
    const encoder = new TextEncoder()
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode("event: response.created\r\ndata: {"))
        controller.enqueue(
          encoder.encode('"type":"response.created"}\r\n\r\ndata: [DONE]\n\n'),
        )
        controller.close()
      },
    })

    const events: Array<string> = []
    for await (const event of readSseData(stream)) {
      events.push(event)
    }

    expect(events).toEqual(['{"type":"response.created"}', "[DONE]"])
  })

  test("extracts generic upstream stream errors", () => {
    expect(
      getResponsesStreamErrorMessage(
        JSON.stringify({
          type: "error",
          error: { message: "IDE token expired" },
        }),
      ),
    ).toBe("IDE token expired")
    expect(
      getResponsesStreamErrorMessage(
        JSON.stringify({ type: "response.completed" }),
      ),
    ).toBeNull()
  })

  test("forwards upstream errors before ending the request", async () => {
    const errorEvent = JSON.stringify({
      type: "error",
      error: { code: "bad_request", message: "Invalid encrypted content" },
    })
    const app = {
      fetch: () =>
        Promise.resolve(
          new Response(`event: error\ndata: ${errorEvent}\n\n`, {
            headers: { "content-type": "text/event-stream" },
          }),
        ),
    }
    const sent: Array<string> = []
    const socket = {
      data: { headers: { "session-id": "session-1" } },
      send: (data: string) => {
        sent.push(data)
        return data.length
      },
    }

    await handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({
        input: "hello",
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )

    expect(sent).toEqual([errorEvent])
  })

  test("compacts oversized input before creating the internal request", async () => {
    let forwardedPayload: Record<string, unknown> | undefined
    const app = {
      fetch: async (request: Request) => {
        forwardedPayload = (await request.json()) as Record<string, unknown>
        return new Response(
          `data: ${JSON.stringify({ type: "response.completed" })}\n\n`,
          { headers: { "content-type": "text/event-stream" } },
        )
      },
    }
    const socket = {
      data: {
        activeRequest: undefined as AbortController | undefined,
        headers: {},
      },
      send: () => 0,
    }

    await handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({
        input: [
          {
            arguments: "{}",
            call_id: "old-call",
            name: "old_tool",
            type: "function_call",
          },
          {
            call_id: "old-call",
            output: "x".repeat(31 * 1024 * 1024),
            type: "function_call_output",
          },
          { content: "Current request", role: "user", type: "message" },
        ],
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )

    expect(JSON.stringify(forwardedPayload).length).toBeLessThan(
      25 * 1024 * 1024,
    )
    expect(
      (forwardedPayload?.input as Array<Record<string, unknown>>)[0]?.role,
    ).toBe("developer")
  })

  test("offloads oversized payload preparation", async () => {
    const prepared = await prepareResponsesWebSocketRequest(
      JSON.stringify({
        input: [
          {
            arguments: "{}",
            call_id: "old-call",
            name: "old_tool",
            type: "function_call",
          },
          {
            call_id: "old-call",
            output: "x".repeat(5 * 1024 * 1024),
            type: "function_call_output",
          },
          { content: "Current request", role: "user", type: "message" },
        ],
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )

    expect(prepared.type).toBe("response.create")
    expect(prepared.estimatedPromptTokens).toBeGreaterThan(0)
    const body = JSON.parse(prepared.body ?? "{}") as Record<string, unknown>
    expect(body.stream).toBe(true)
  })

  test("reuses payload workers across requests and input errors", async () => {
    const OriginalWorker = globalThis.Worker
    let created = 0
    globalThis.Worker = new Proxy(OriginalWorker, {
      construct(target, args: ConstructorParameters<typeof OriginalWorker>) {
        created += 1
        return new target(...args)
      },
    })
    try {
      const input = "payload data ".repeat(90000)
      await prepareResponsesWebSocketRequest(
        JSON.stringify({ type: "response.create", model: "first", input }),
      )
      const error = await prepareResponsesWebSocketRequest(
        `{${" ".repeat(1024 * 1024)}`,
      ).catch((error: unknown) => error)
      expect(error).toBeInstanceOf(Error)
      const prepared = await prepareResponsesWebSocketRequest(
        JSON.stringify({ type: "response.create", model: "second", input }),
      )

      const body = JSON.parse(prepared.body ?? "{}") as Record<string, unknown>
      expect(body.model).toBe("second")
      expect(created).toBe(2)
    } finally {
      globalThis.Worker = OriginalWorker
    }
  })

  test("bounds reused workers and releases cancelled queue entries", async () => {
    const OriginalWorker = globalThis.Worker
    let created = 0
    globalThis.Worker = new Proxy(OriginalWorker, {
      construct(target, args: ConstructorParameters<typeof OriginalWorker>) {
        created += 1
        return new target(...args)
      },
    })
    try {
      const payload = JSON.stringify({
        type: "response.create",
        model: "gpt-5.6-sol",
        input: "payload data ".repeat(90000),
      })
      const active = Array.from({ length: 4 }, () =>
        prepareResponsesWebSocketRequest(payload),
      )
      const controller = new AbortController()
      const queued = prepareResponsesWebSocketRequest(
        payload,
        controller.signal,
      )
      controller.abort()
      const error = await queued.catch((error: unknown) => error)
      expect(error).toEqual(new Error("Responses payload preparation aborted"))
      await Promise.all(active)
      await prepareResponsesWebSocketRequest(payload)

      expect(created).toBe(4)
    } finally {
      globalThis.Worker = OriginalWorker
    }
  })

  test("releases worker slots when worker construction fails", async () => {
    const OriginalWorker = globalThis.Worker
    globalThis.Worker = new Proxy(OriginalWorker, {
      construct() {
        throw new Error("Worker construction failed")
      },
    })
    const payload = JSON.stringify({
      type: "response.create",
      model: "gpt-5.6-sol",
      input: "payload data ".repeat(90000),
    })
    try {
      for (let i = 0; i < 4; i += 1) {
        const error = await prepareResponsesWebSocketRequest(payload).catch(
          (error: unknown) => error,
        )
        expect(error).toEqual(new Error("Worker construction failed"))
      }
    } finally {
      globalThis.Worker = OriginalWorker
    }
    const prepared = await prepareResponsesWebSocketRequest(payload)
    expect(prepared.type).toBe("response.create")
  })

  test("proactively compacts token-dense historical tool output", async () => {
    const prepared = await prepareResponsesWebSocketRequest(
      JSON.stringify({
        input: [
          {
            arguments: "{}",
            call_id: "old-call",
            name: "old_tool",
            type: "function_call",
          },
          {
            call_id: "old-call",
            output: "x".repeat(8 * 1024 * 1024),
            type: "function_call_output",
          },
          { content: "Current request", role: "user", type: "message" },
        ],
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )

    expect(prepared.estimatedPromptTokens).toBeLessThan(850_000)
    expect(prepared.body?.length).toBeLessThan(1024 * 1024)
  })

  test("cancels the active request on response.cancel", async () => {
    let requestSignal: AbortSignal | undefined
    const app = {
      fetch: (request: Request) =>
        new Promise<Response>((_resolve, reject) => {
          requestSignal = request.signal
          request.signal.addEventListener("abort", () => {
            reject(new Error("Request aborted"))
          })
        }),
    }
    const socket = {
      data: {
        activeRequest: undefined as AbortController | undefined,
        headers: {},
      },
      send: () => 0,
    }

    const activeRequest = handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({
        input: "hello",
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )
    await Promise.resolve()

    await handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({ type: "response.cancel" }),
    )
    await activeRequest

    expect(requestSignal?.aborted).toBe(true)
    expect(socket.data.activeRequest).toBeUndefined()
  })

  test("cancels the active request when the socket closes", () => {
    const abortController = new AbortController()
    const socket = {
      data: { activeRequest: abortController, headers: {} },
      send: () => 0,
    }

    closeResponsesWebSocket(socket)

    expect(abortController.signal.aborted).toBe(true)
    expect(socket.data.activeRequest).toBeUndefined()
  })

  test("cancels oversized payload preparation when the socket closes", async () => {
    let forwarded = false
    const app = {
      fetch: () => {
        forwarded = true
        return Promise.resolve(new Response())
      },
    }
    const socket = {
      data: {
        activeRequest: undefined as AbortController | undefined,
        connectionId: "large-cancel",
        headers: {},
      },
      ping: () => 0,
      send: () => 0,
    }

    const request = handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({
        input: "x".repeat(5 * 1024 * 1024),
        model: "gpt-5.6-sol",
        type: "response.create",
      }),
    )
    await Promise.resolve()
    closeResponsesWebSocket(socket)
    await request

    expect(forwarded).toBe(false)
    expect(socket.data.activeRequest).toBeUndefined()
  })

  test("pings while a response is active and stops afterward", async () => {
    let pingCount = 0
    const socket = {
      data: { headers: {} },
      ping: () => {
        pingCount += 1
        return 0
      },
      send: () => 0,
    }

    const stop = startResponsesWebSocketKeepAlive(socket, 5)
    await Bun.sleep(16)
    stop()
    const stoppedAt = pingCount
    await Bun.sleep(10)

    expect(stoppedAt).toBeGreaterThanOrEqual(1)
    expect(pingCount).toBe(stoppedAt)
  })
})
