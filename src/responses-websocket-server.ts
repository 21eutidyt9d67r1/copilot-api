import type { Hono } from "hono"
import type { ResponsesPayload } from "~/lib/types/responses"

import { registerProcessCleanup } from "~/lib/process-cleanup"
import { limitResponsesWebSocketPayload } from "~/services/copilot/responses-payload-limit"

export interface ResponsesWebSocketData {
  activeRequest?: AbortController
  connectionId?: string
  headers: Record<string, string>
}

export interface ResponsesWebSocket {
  data: ResponsesWebSocketData
  ping?(data?: string | ArrayBuffer | Uint8Array): number
  send(data: string): number
}

const RESPONSES_WEBSOCKET_KEEPALIVE_INTERVAL_MS = 8_000

interface ResponsesWebSocketCreatePayload {
  type: "response.create"
  [key: string]: unknown
}

interface ResponsesWebSocketCancelPayload {
  type: "response.cancel"
  [key: string]: unknown
}

type ResponsesWebSocketPayload =
  | ResponsesWebSocketCreatePayload
  | ResponsesWebSocketCancelPayload

interface PreparedResponsesWebSocketRequest {
  body?: string
  estimatedPromptTokens?: number
  type: ResponsesWebSocketPayload["type"]
}

const RESPONSES_PAYLOAD_WORKER_THRESHOLD_BYTES = 1024 * 1024
const MAX_CONCURRENT_RESPONSES_PAYLOAD_WORKERS = 4
const payloadWorkerWaiters: Array<() => void> = []
const idlePayloadWorkers: Array<Worker> = []
let activePayloadWorkers = 0

export const closeResponsesPayloadWorkers = (): void => {
  for (const worker of idlePayloadWorkers.splice(0)) {
    worker.terminate()
  }
}

registerProcessCleanup(closeResponsesPayloadWorkers)

export const handleResponsesWebSocketMessage = async (
  app: Hono,
  socket: ResponsesWebSocket,
  message: string | ArrayBuffer | Uint8Array,
): Promise<void> => {
  const socketData = socket.data
  socketData.activeRequest?.abort()
  const abortController = new AbortController()
  socketData.activeRequest = abortController
  const stopKeepAlive = startResponsesWebSocketKeepAlive(socket)

  try {
    const prepared = await prepareResponsesWebSocketRequest(
      message,
      abortController.signal,
    )
    if (prepared.type === "response.cancel") {
      return
    }
    if (!prepared.body) {
      throw new Error("Responses create request returned no body")
    }

    const response = await app.fetch(
      new Request("http://localhost/v1/responses", {
        method: "POST",
        headers: {
          ...socketData.headers,
          "content-length": String(Buffer.byteLength(prepared.body)),
          "content-type": "application/json",
          ...(prepared.estimatedPromptTokens === undefined ?
            {}
          : {
              "x-gateway-estimated-prompt-tokens": String(
                prepared.estimatedPromptTokens,
              ),
            }),
        },
        body: prepared.body,
        signal: abortController.signal,
      }),
    )

    if (!response.ok) {
      throw new Error(
        `Responses request failed with ${response.status}: ${await response.text()}`,
      )
    }

    if (!response.body) {
      throw new Error("Responses request returned no stream")
    }

    for await (const data of readSseData(response.body)) {
      if (data !== "[DONE]") {
        const errorMessage = getResponsesStreamErrorMessage(data)
        socket.send(data)
        if (errorMessage) {
          return
        }
      }
    }
  } catch (error) {
    if (!abortController.signal.aborted) {
      throw error
    }
  } finally {
    stopKeepAlive()
    if (socketData.activeRequest === abortController) {
      socketData.activeRequest = undefined
    }
  }
}

export const prepareResponsesWebSocketRequest = async (
  message: string | ArrayBuffer | Uint8Array,
  signal?: AbortSignal,
): Promise<PreparedResponsesWebSocketRequest> => {
  const text =
    typeof message === "string" ? message : new TextDecoder().decode(message)
  if (Buffer.byteLength(text) >= RESPONSES_PAYLOAD_WORKER_THRESHOLD_BYTES) {
    return await prepareLargeResponsesWebSocketRequest(text, signal)
  }

  return prepareResponsesWebSocketRequestSynchronously(text)
}

const prepareResponsesWebSocketRequestSynchronously = (
  text: string,
): PreparedResponsesWebSocketRequest => {
  const payload = parseResponsesWebSocketPayload(text)
  if (payload.type === "response.cancel") {
    return { type: payload.type }
  }

  const requestPayload = limitResponsesWebSocketPayload({
    ...Object.fromEntries(
      Object.entries(payload).filter(([key]) => key !== "type"),
    ),
  } as ResponsesPayload)
  requestPayload.stream = true
  return {
    body: JSON.stringify(requestPayload),
    type: payload.type,
  }
}

const prepareLargeResponsesWebSocketRequest = async (
  text: string,
  signal?: AbortSignal,
): Promise<PreparedResponsesWebSocketRequest> => {
  const releaseWorkerSlot = await acquirePayloadWorkerSlot(signal)
  if (signal?.aborted) {
    releaseWorkerSlot()
    throw new Error("Responses payload preparation aborted")
  }
  const workerUrl =
    import.meta.url.endsWith(".ts") ?
      new URL("./responses-payload-worker.ts", import.meta.url)
    : new URL("./responses-payload-worker.js", import.meta.url)
  let worker: Worker | undefined
  let reusable = false
  let onAbort: (() => void) | undefined
  try {
    const activeWorker = idlePayloadWorkers.pop() ?? new Worker(workerUrl)
    worker = activeWorker
    activeWorker.ref()
    return await new Promise<PreparedResponsesWebSocketRequest>(
      (resolve, reject) => {
        onAbort = () => {
          reject(new Error("Responses payload preparation aborted"))
        }
        activeWorker.onmessage = (event: MessageEvent<unknown>) => {
          const result = event.data as {
            body?: unknown
            error?: unknown
            estimatedPromptTokens?: unknown
            type?: unknown
          }
          if (typeof result.error === "string") {
            reject(new Error(result.error))
            return
          }
          if (
            result.type !== "response.create"
            && result.type !== "response.cancel"
          ) {
            reject(new Error("Payload worker returned an invalid event type"))
            return
          }
          reusable = true
          resolve({
            ...(typeof result.body === "string" ? { body: result.body } : {}),
            ...(typeof result.estimatedPromptTokens === "number" ?
              { estimatedPromptTokens: result.estimatedPromptTokens }
            : {}),
            type: result.type,
          })
        }
        activeWorker.onerror = (event) => {
          reject(new Error(`Payload worker failed: ${event.message}`))
        }
        signal?.addEventListener("abort", onAbort, { once: true })
        if (signal?.aborted) {
          onAbort()
          return
        }
        activeWorker.postMessage(text)
      },
    )
  } finally {
    if (onAbort) {
      signal?.removeEventListener("abort", onAbort)
    }
    if (worker) {
      worker.onmessage = null
      worker.onerror = null
      if (reusable && !signal?.aborted) {
        worker.unref()
        idlePayloadWorkers.push(worker)
      } else {
        worker.terminate()
      }
    }
    releaseWorkerSlot()
  }
}

const acquirePayloadWorkerSlot = async (
  signal?: AbortSignal,
): Promise<() => void> => {
  if (signal?.aborted) {
    throw new Error("Responses payload preparation aborted")
  }
  if (activePayloadWorkers >= MAX_CONCURRENT_RESPONSES_PAYLOAD_WORKERS) {
    return await new Promise<() => void>((resolve, reject) => {
      const grant = () => {
        signal?.removeEventListener("abort", onAbort)
        resolve(createPayloadWorkerSlotRelease())
      }
      const onAbort = () => {
        const index = payloadWorkerWaiters.indexOf(grant)
        if (index >= 0) {
          payloadWorkerWaiters.splice(index, 1)
        }
        reject(new Error("Responses payload preparation aborted"))
      }
      payloadWorkerWaiters.push(grant)
      signal?.addEventListener("abort", onAbort, { once: true })
      if (signal?.aborted) {
        onAbort()
      }
    })
  }
  activePayloadWorkers += 1
  return createPayloadWorkerSlotRelease()
}

const createPayloadWorkerSlotRelease = (): (() => void) => {
  let released = false
  return () => {
    if (released) {
      return
    }
    released = true
    const next = payloadWorkerWaiters.shift()
    if (next) {
      next()
    } else {
      activePayloadWorkers -= 1
    }
  }
}

export const startResponsesWebSocketKeepAlive = (
  socket: ResponsesWebSocket,
  intervalMs = RESPONSES_WEBSOCKET_KEEPALIVE_INTERVAL_MS,
): (() => void) => {
  if (!socket.ping) {
    return () => {}
  }

  const timer = setInterval(() => {
    socket.ping?.()
  }, intervalMs)
  timer.unref()
  return () => {
    clearInterval(timer)
  }
}

export const closeResponsesWebSocket = (socket: ResponsesWebSocket): void => {
  socket.data.activeRequest?.abort()
  socket.data.activeRequest = undefined
}

export const getResponsesStreamErrorMessage = (data: string): string | null => {
  try {
    const event = JSON.parse(data) as {
      type?: unknown
      message?: unknown
      error?: { message?: unknown }
    }
    if (event.type !== "error") {
      return null
    }

    if (typeof event.error?.message === "string") {
      return event.error.message
    }
    if (typeof event.message === "string") {
      return event.message
    }
    return "Unknown upstream error"
  } catch {
    return null
  }
}

export const parseResponsesWebSocketPayload = (
  message: string | ArrayBuffer | Uint8Array,
): ResponsesWebSocketPayload => {
  const text =
    typeof message === "string" ? message : new TextDecoder().decode(message)
  const payload = JSON.parse(text) as Record<string, unknown>

  if (
    payload.type !== "response.create"
    && payload.type !== "response.cancel"
  ) {
    throw new Error(`Unsupported WebSocket event type: ${String(payload.type)}`)
  }

  return payload as ResponsesWebSocketPayload
}

export const readSseData = async function* (
  stream: ReadableStream<Uint8Array>,
): AsyncIterable<string> {
  const reader = stream.getReader()
  const decoder = new TextDecoder()
  let buffer = ""

  try {
    while (true) {
      const { done, value } = await reader.read()
      buffer += decoder
        .decode(value, { stream: !done })
        .replaceAll("\r\n", "\n")

      let boundary = buffer.indexOf("\n\n")
      while (boundary !== -1) {
        const event = buffer.slice(0, boundary)
        buffer = buffer.slice(boundary + 2)
        const data = event
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart())
          .join("\n")
        if (data) {
          yield data
        }
        boundary = buffer.indexOf("\n\n")
      }

      if (done) {
        break
      }
    }
  } finally {
    reader.releaseLock()
  }
}
