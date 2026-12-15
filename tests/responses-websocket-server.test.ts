import { afterEach, describe, expect, test } from "bun:test"
import { Hono } from "hono"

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

  test("forwards trailing response.failed after error and drains the response stream", async () => {
    const errorEvent = JSON.stringify({
      type: "error",
      code: "messages_translation_error",
      message: "Messages stream produced no response events for 300000ms",
    })
    const failedEvent = JSON.stringify({
      type: "response.failed",
      response: {
        id: "resp_failed",
        status: "failed",
        error: {
          code: "messages_translation_error",
          message: "Messages stream produced no response events for 300000ms",
        },
      },
    })
    let drainedToEof = false
    let cancelled = false
    const app = {
      fetch: () =>
        Promise.resolve(
          new Response(
            new ReadableStream<Uint8Array>({
              start(controller) {
                const encoder = new TextEncoder()
                controller.enqueue(
                  encoder.encode(`event: error\ndata: ${errorEvent}\n\n`),
                )
                controller.enqueue(
                  encoder.encode(
                    `event: response.failed\ndata: ${failedEvent}\n\n`,
                  ),
                )
                drainedToEof = true
                controller.close()
              },
              cancel() {
                cancelled = true
              },
            }),
            { headers: { "content-type": "text/event-stream" } },
          ),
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
        model: "gemini-4-neon",
        type: "response.create",
      }),
    )

    expect(sent).toEqual([errorEvent, failedEvent])
    expect(drainedToEof).toBe(true)
    expect(cancelled).toBe(false)
  })

  test("cancels the internal response stream when cancelled mid-stream", async () => {
    let bodyController: ReadableStreamDefaultController<Uint8Array> | undefined
    let cancelled = 0
    const app = {
      fetch: () =>
        Promise.resolve(
          new Response(
            new ReadableStream<Uint8Array>({
              start(controller) {
                bodyController = controller
                controller.enqueue(
                  new TextEncoder().encode(
                    'data: {"type":"response.created","response":{"id":"resp-1"}}\n\n',
                  ),
                )
              },
              cancel() {
                cancelled += 1
              },
            }),
            { headers: { "content-type": "text/event-stream" } },
          ),
        ),
    }
    const sent: Array<string> = []
    const socket = {
      data: {
        activeRequest: undefined as AbortController | undefined,
        headers: {},
      },
      send: (data: string) => {
        sent.push(data)
        return data.length
      },
    }

    const active = handleResponsesWebSocketMessage(
      app as unknown as Parameters<typeof handleResponsesWebSocketMessage>[0],
      socket,
      JSON.stringify({
        input: "hello",
        model: "gemini-4-neon",
        type: "response.create",
      }),
    )
    await Bun.sleep(10)
    socket.data.activeRequest?.abort()
    bodyController?.enqueue(
      new TextEncoder().encode(
        'data: {"type":"response.output_text.delta","delta":"late"}\n\n',
      ),
    )
    await active

    expect(sent).toHaveLength(1)
    expect(cancelled).toBe(1)
  })

  test("forwards HTTP replay errors without closing the WebSocket request path", async () => {
    const error = {
      type: "invalid_request_error",
      code: "previous_response_not_found",
      param: "previous_response_id",
      message: "Replay the full conversation",
    }
    const terminal = JSON.stringify({ type: "response.completed" })
    const app = new Hono()
    app.post("/v1/responses", async (c) => {
      const payload = await c.req.json<Record<string, unknown>>()
      if (payload.previous_response_id) return c.json({ error }, 400)
      return c.body(`data: ${terminal}\n\n`, 200, {
        "content-type": "text/event-stream",
      })
    })
    const sent: Array<string> = []
    const socket = {
      data: {
        activeRequest: undefined as AbortController | undefined,
        headers: {},
      },
      send: (data: string) => {
        sent.push(data)
        return data.length
      },
    }
    await handleResponsesWebSocketMessage(
      app,
      socket,
      JSON.stringify({
        type: "response.create",
        model: "gemini-4-carbon",
        previous_response_id: "resp-tool",
        input: [
          { type: "function_call_output", call_id: "call-1", output: "ok" },
        ],
      }),
    )
    expect(JSON.parse(sent[0] ?? "{}") as unknown).toEqual({
      ...error,
      type: "error",
      status: 400,
      error,
    })
    expect(socket.data.activeRequest).toBeUndefined()
    await handleResponsesWebSocketMessage(
      app,
      socket,
      JSON.stringify({
        type: "response.create",
        model: "gemini-4-carbon",
        input: "Full conversation replay",
      }),
    )
    expect(sent[1]).toBe(terminal)
  })

  test("preserves structured HTTP rate-limit errors", async () => {
    const error = {
      type: "rate_limit_error",
      code: "rate_limit_exceeded",
      message: "Too many requests",
    }
    const app = new Hono()
    app.post("/v1/responses", (c) => c.json({ error }, 429))
    const sent: Array<string> = []
    await handleResponsesWebSocketMessage(
      app,
      {
        data: { headers: {} },
        send: (data) => {
          sent.push(data)
          return data.length
        },
      },
      JSON.stringify({ type: "response.create", input: "hello" }),
    )
    expect(JSON.parse(sent[0] ?? "{}") as unknown).toMatchObject({
      type: "error",
      status: 429,
      code: error.code,
      error,
    })
  })

  test.each([
    { code: "unsupported_value", padding: 0 },
    { code: "previous_response_not_found", padding: 0 },
    { code: "unsupported_value", padding: 1024 * 1024 },
    { code: "previous_response_not_found", padding: 0, transport: "stream" },
  ])(
    "reconstructs consecutive tool deltas with %j",
    async ({ code, padding, transport }) => {
      const inputs: Array<Record<string, unknown>> = []
      const original = {
        type: "message",
        role: "user",
        content: `Keep receipt ROOT-${"x".repeat(padding)}`,
      }
      const tool = (index: number) => ({
        type: "function_call",
        id: `fc-${index}`,
        call_id: `call-${index}`,
        name: "lookup",
        arguments: "{}",
        status: "completed",
      })
      const result = (index: number) => ({
        type: "function_call_output",
        call_id: `call-${index}`,
        output: `receipt-${index}`,
      })
      let completed = 0
      let rejectedStreamCancelled = 0
      const app = new Hono()
      app.post("/v1/responses", async (c) => {
        const payload = await c.req.json<Record<string, unknown>>()
        inputs.push(payload)
        if (payload.previous_response_id) {
          if (transport === "stream") {
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(
                    new TextEncoder().encode(
                      `data: ${JSON.stringify({
                        type: "error",
                        code,
                        message:
                          "previous_response_id does not belong to this connection",
                      })}\n\n`,
                    ),
                  )
                },
                cancel() {
                  rejectedStreamCancelled += 1
                },
              }),
              { headers: { "content-type": "text/event-stream" } },
            )
          }
          return c.json(
            {
              error: {
                type: "invalid_request_error",
                code,
                param: "previous_response_id",
                message: "previous_response_id is not supported",
              },
            },
            400,
          )
        }
        completed += 1
        const response = { id: `resp-${completed}`, output: [] }
        const events = [
          { type: "response.created", response },
          {
            type: "response.output_item.done",
            output_index: 0,
            item: tool(completed),
          },
          { type: "response.completed", response },
        ]
        return c.body(
          events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join(""),
          200,
          { "content-type": "text/event-stream" },
        )
      })
      const sent: Array<{ type: string }> = []
      const socket = {
        data: { headers: {} },
        send: (data: string) => {
          sent.push(JSON.parse(data) as { type: string })
          return data.length
        },
      }
      const create = (input: unknown, previous?: string) =>
        handleResponsesWebSocketMessage(
          app,
          socket,
          JSON.stringify({
            type: "response.create",
            model: "gpt-6.2-sol",
            input,
            previous_response_id: previous,
            instructions: previous ? "Updated instructions" : "Original",
            tools: [{ type: "function", name: "lookup" }],
          }),
        )
      await create([original])
      await create([result(1)], "resp-1")
      await create([result(2)], "resp-2")

      expect(inputs).toHaveLength(4)
      expect(rejectedStreamCancelled).toBe(transport === "stream" ? 1 : 0)
      expect(inputs[1]?.input).toEqual([result(1)])
      expect(inputs[2]?.previous_response_id).toBeUndefined()
      expect(inputs[2]?.input).toEqual([original, tool(1), result(1)])
      expect(inputs[3]?.previous_response_id).toBeUndefined()
      expect(inputs[3]?.input).toEqual([
        original,
        tool(1),
        result(1),
        tool(2),
        result(2),
      ])
      expect(inputs[3]?.instructions).toBe("Updated instructions")
      expect(inputs[3]?.tools).toEqual([{ type: "function", name: "lookup" }])
      expect(sent.filter((event) => event.type === "error")).toEqual([])
      expect(
        sent.filter((event) => event.type === "response.completed"),
      ).toHaveLength(3)
    },
  )

  test.each(["upstream unavailable", '{"error":null}', '{"error":"invalid"}'])(
    "retains explicit failure for unstructured HTTP errors: %s",
    async (body) => {
      const app = new Hono()
      app.post("/v1/responses", (c) => c.body(body, 502))
      const error = await handleResponsesWebSocketMessage(
        app,
        { data: { headers: {} }, send: () => 0 },
        JSON.stringify({ type: "response.create", input: "hello" }),
      ).catch((error: unknown) => error)
      expect(error).toEqual(
        new Error(`Responses request failed with 502: ${body}`),
      )
    },
  )

  test("preserves native deltas and their full ancestry when transport later loses state", async () => {
    const inputs: Array<Record<string, unknown>> = []
    const assistant = (index: number) => ({
      type: "message",
      role: "assistant",
      content: [{ type: "output_text", text: `ack-${index}` }],
    })
    const user = (content: string) => ({
      type: "message",
      role: "user",
      content,
    })
    let completed = 0
    const app = new Hono()
    app.post("/v1/responses", async (c) => {
      inputs.push(await c.req.json<Record<string, unknown>>())
      if (inputs.length === 3) {
        return c.json(
          {
            error: {
              code: "previous_response_not_found",
              message: "Replay full input",
            },
          },
          400,
        )
      }
      completed += 1
      return c.body(
        [
          {
            type: "response.created",
            response: { id: `client-${completed}` },
          },
          {
            type: "response.completed",
            response: {
              id: `upstream-${completed}`,
              output: [assistant(completed)],
            },
          },
        ]
          .map((event) => `data: ${JSON.stringify(event)}\n\n`)
          .join(""),
        200,
        { "content-type": "text/event-stream" },
      )
    })
    const socket = { data: { headers: {} }, send: () => 0 }
    for (const [index, input] of ["ROOT", "NEXT", "LAST"].entries()) {
      await handleResponsesWebSocketMessage(
        app,
        socket,
        JSON.stringify({
          type: "response.create",
          model: "gpt-6-astra",
          input,
          ...(index ? { previous_response_id: `client-${index}` } : {}),
        }),
      )
    }
    expect(inputs).toHaveLength(4)
    expect(inputs[1]?.previous_response_id).toBe("client-1")
    expect(inputs[1]?.input).toBe("NEXT")
    expect(inputs[3]?.previous_response_id).toBeUndefined()
    expect(inputs[3]?.input).toEqual([
      user("ROOT"),
      assistant(1),
      user("NEXT"),
      assistant(2),
      user("LAST"),
    ])
  })

  test.each([
    "stale-id",
    "different-model",
    "different-socket",
    "closed-socket",
    "unrelated-error",
    "unknown-initial-ancestor",
    "response.failed",
    "response.incomplete",
    "after-response-started",
  ])("does not fabricate or cross-share history for %s", async (scenario) => {
    const inputs: Array<Record<string, unknown>> = []
    const app = new Hono()
    app.post("/v1/responses", async (c) => {
      inputs.push(await c.req.json<Record<string, unknown>>())
      if (inputs.length > 1) {
        if (scenario === "after-response-started") {
          return c.body(
            [
              {
                type: "response.created",
                response: { id: "resp-partial", output: [] },
              },
              {
                type: "error",
                code: "previous_response_not_found",
                message: "Rejected after response started",
              },
            ]
              .map((event) => `data: ${JSON.stringify(event)}\n\n`)
              .join(""),
            200,
            { "content-type": "text/event-stream" },
          )
        }
        return c.json(
          {
            error: {
              code:
                scenario === "unrelated-error" ?
                  "rate_limit_exceeded"
                : "unsupported_value",
              param: "previous_response_id",
              message: "previous_response_id is not supported",
            },
          },
          400,
        )
      }
      return c.body(
        `data: ${JSON.stringify({
          type:
            scenario.startsWith("response.") ? scenario : "response.completed",
          response: { id: "resp-known", output: [] },
        })}\n\n`,
        200,
        { "content-type": "text/event-stream" },
      )
    })
    const sent: Array<{ code?: string }> = []
    const socket = {
      data: { headers: {} },
      send: (data: string) => {
        sent.push(JSON.parse(data) as { code?: string })
        return data.length
      },
    }
    await handleResponsesWebSocketMessage(
      app,
      socket,
      JSON.stringify({
        type: "response.create",
        model: "gpt-6.2-sol",
        input: "Private original context",
        ...(scenario === "unknown-initial-ancestor" ?
          { previous_response_id: "resp-not-seen-on-this-connection" }
        : {}),
      }),
    )
    if (scenario === "closed-socket") closeResponsesWebSocket(socket)
    await handleResponsesWebSocketMessage(
      app,
      scenario === "different-socket" ?
        { ...socket, data: { headers: {} } }
      : socket,
      JSON.stringify({
        type: "response.create",
        model: scenario === "different-model" ? "gpt-6.2-astra" : "gpt-6.2-sol",
        input: "delta-only",
        previous_response_id:
          scenario === "stale-id" ? "resp-old" : "resp-known",
      }),
    )
    expect(inputs).toHaveLength(2)
    expect(inputs[1]?.input).toBe("delta-only")
    expect(sent.at(-1)?.code).toBe(
      scenario === "unrelated-error" ?
        "rate_limit_exceeded"
      : "previous_response_not_found",
    )
  })

  test("bounds internal replay to one attempt", async () => {
    let requests = 0
    const app = new Hono()
    app.post("/v1/responses", (c) => {
      requests += 1
      if (requests > 1) {
        return c.json(
          {
            error: { code: "previous_response_not_found", message: "Rejected" },
          },
          400,
        )
      }
      return c.body(
        'data: {"type":"response.completed","response":{"id":"resp-first","output":[]}}\n\n',
        200,
        { "content-type": "text/event-stream" },
      )
    })
    const sent: Array<{ code?: string }> = []
    const socket = {
      data: { headers: {} },
      send: (data: string) => {
        sent.push(JSON.parse(data) as { code?: string })
        return data.length
      },
    }
    for (const previous of [undefined, "resp-first"]) {
      await handleResponsesWebSocketMessage(
        app,
        socket,
        JSON.stringify({
          type: "response.create",
          model: "gpt-6.2-sol",
          input: "hello",
          previous_response_id: previous,
        }),
      )
    }
    expect(requests).toBe(3)
    expect(sent.at(-1)?.code).toBe("previous_response_not_found")
  })

  test("accepts legacy worker messages during no-clean deployment", async () => {
    const worker = new Worker(
      new URL("../src/responses-payload-worker.ts", import.meta.url),
    )
    try {
      const result = await new Promise<{ body: string }>((resolve, reject) => {
        worker.onmessage = (event: MessageEvent<{ body: string }>) =>
          resolve(event.data)
        worker.onerror = (event) => reject(new Error(event.message))
        worker.postMessage(
          JSON.stringify({
            type: "response.create",
            model: "gpt-6.2-sol",
            input: "legacy",
          }),
        )
      })
      expect(JSON.parse(result.body) as unknown).toMatchObject({
        model: "gpt-6.2-sol",
        input: "legacy",
        stream: true,
      })
    } finally {
      worker.terminate()
    }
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
