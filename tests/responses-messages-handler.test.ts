import { afterEach, expect, test } from "bun:test"
import { Hono } from "hono"

import { HTTPError } from "~/lib/error"
import type { ResponsesPayload } from "~/lib/types/responses"
import {
  handleResponsesViaMessages,
  messagesEventsWithProgressTimeout,
  responsesMessagesDependencies,
} from "~/routes/responses/messages-handler"
import { translateMessagesStream } from "~/routes/responses/messages-stream-translation"
import { translateResponsesToMessages } from "~/routes/responses/messages-translation"

const originalHandleCompletionPayload =
  responsesMessagesDependencies.handleCompletionPayload
const originalGetStreamProgressTimeoutMs =
  responsesMessagesDependencies.getStreamProgressTimeoutMs

afterEach(() => {
  responsesMessagesDependencies.handleCompletionPayload =
    originalHandleCompletionPayload
  responsesMessagesDependencies.getStreamProgressTimeoutMs =
    originalGetStreamProgressTimeoutMs
})

test("retries upstream 413 responses with a smaller history budget", async () => {
  const requestSizes: Array<number> = []
  responsesMessagesDependencies.handleCompletionPayload = (
    _context,
    payload,
  ) => {
    requestSizes.push(Buffer.byteLength(JSON.stringify(payload)))
    if (requestSizes.length === 1) {
      return Promise.reject(
        new HTTPError(
          "payload too large",
          new Response("Request Entity Too Large", { status: 413 }),
        ),
      )
    }
    return Promise.resolve(
      Response.json({
        id: "msg_test",
        type: "message",
        role: "assistant",
        model: "gemini-4-carbon",
        content: [{ type: "text", text: "OK" }],
        stop_reason: "end_turn",
        stop_sequence: null,
        usage: { input_tokens: 1, output_tokens: 1 },
      }),
    )
  }

  const payload: ResponsesPayload = {
    model: "gemini-4-carbon",
    input: [
      ...Array.from(
        { length: 8 },
        (_, index) =>
          ({
            type: "message",
            role: "user",
            content: `old question ${index} ${"x".repeat(600 * 1024)}`,
          }) as const,
      ),
      { type: "message", role: "user", content: "current question" },
    ],
  }
  const app = new Hono()
  app.post("/responses", (c) =>
    handleResponsesViaMessages(c, {
      payload,
      publicModel: payload.model,
      targetModel: payload.model,
    }),
  )

  const response = await app.request("/responses", { method: "POST" })

  expect(response.status).toBe(200)
  expect(requestSizes).toHaveLength(2)
  expect(requestSizes[1]).toBeLessThan(requestSizes[0])
  expect(await response.json()).toMatchObject({
    model: "gemini-4-carbon",
    status: "completed",
  })
})

test("a stalled Messages stream fails explicitly even when pings continue", async () => {
  const encoder = new TextEncoder()
  let cancelled = false
  let timer: ReturnType<typeof setInterval> | undefined
  const messageStart = {
    type: "message_start",
    message: {
      content: [],
      id: "msg_stalled",
      model: "gemini-4-carbon",
      role: "assistant",
      stop_reason: null,
      stop_sequence: null,
      type: "message",
      usage: { input_tokens: 2, output_tokens: 0 },
    },
  }
  const response = new Response(
    new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(
          encoder.encode(`data: ${JSON.stringify(messageStart)}\n\n`),
        )
        timer = setInterval(
          () =>
            controller.enqueue(
              encoder.encode('event: ping\ndata: {"type":"ping"}\n\n'),
            ),
          5,
        )
      },
      cancel() {
        cancelled = true
        clearInterval(timer)
      },
    }),
  )
  const translation = translateResponsesToMessages(
    { model: "gemini-4-carbon", input: "hello", stream: true },
    { model: "gemini-4-carbon", publicModel: "gemini-4-carbon" },
  )
  const received = []
  for await (const event of translateMessagesStream(
    messagesEventsWithProgressTimeout(response, 40),
    translation,
  )) {
    received.push(event)
  }

  expect(received.at(-1)?.type).toBe("response.failed")
  expect(JSON.stringify(received)).toContain(
    "Messages stream produced no response events for 40ms",
  )
  expect(received.some((event) => event.type === "response.completed")).toBe(
    false,
  )
  expect(cancelled).toBe(true)
})

test("Messages stream remains open while meaningful events continue", async () => {
  const encoder = new TextEncoder()
  const response = new Response(
    new ReadableStream<Uint8Array>({
      async start(controller) {
        for (const index of [1, 2, 3]) {
          controller.enqueue(
            encoder.encode(`data: {"type":"progress","index":${index}}\n\n`),
          )
          await new Promise((resolve) => setTimeout(resolve, 15))
        }
        controller.close()
      },
    }),
  )
  const received = []
  for await (const event of messagesEventsWithProgressTimeout(response, 30)) {
    received.push(event)
  }
  expect(received).toHaveLength(3)
})

test("defaults stream progress timeout to upstream stream inactivity config", () => {
  expect(
    responsesMessagesDependencies.getStreamProgressTimeoutMs(),
  ).toBeGreaterThanOrEqual(300_000)
})

test("handleResponsesViaMessages aborts upstreamAbortSignal when the Messages stream stalls", async () => {
  let capturedAbortSignal: AbortSignal | undefined
  let readerCancelled = false
  responsesMessagesDependencies.getStreamProgressTimeoutMs = () => 35
  responsesMessagesDependencies.handleCompletionPayload = (
    _context,
    _payload,
    options,
  ) => {
    capturedAbortSignal = options?.upstreamAbortSignal
    return Promise.resolve(
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            const startEvent = {
              type: "message_start",
              message: {
                content: [],
                id: "msg_timeout_abort",
                model: "gemini-4-neon",
                role: "assistant",
                stop_reason: null,
                stop_sequence: null,
                type: "message",
                usage: { input_tokens: 1, output_tokens: 0 },
              },
            }
            controller.enqueue(
              new TextEncoder().encode(
                `event: message_start\ndata: ${JSON.stringify(startEvent)}\n\n`,
              ),
            )
          },
          cancel() {
            readerCancelled = true
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      ),
    )
  }

  const app = new Hono()
  app.post("/responses", (c) =>
    handleResponsesViaMessages(c, {
      payload: {
        model: "gemini-4-neon",
        input: "generate a large tool call",
        stream: true,
      },
      publicModel: "gemini-4-neon",
      targetModel: "gemini-4-neon",
    }),
  )

  const response = await app.request("/responses", { method: "POST" })
  const text = await response.text()

  expect(response.status).toBe(200)
  expect(text).toContain("event: response.failed")
  expect(text).toContain("Messages stream produced no response events for 35ms")
  expect(capturedAbortSignal?.aborted).toBe(true)
  expect(capturedAbortSignal?.reason).toBeInstanceOf(Error)
  expect(readerCancelled).toBe(true)
})
