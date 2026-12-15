import type { Hono } from "hono"
import { Worker as NodeWorker } from "node:worker_threads"
import type {
  ResponsesPayload,
  ResponseStreamEvent,
} from "~/lib/types/responses"
import type {
  PreparedResponsesWebSocketRequest,
  ResponsesWebSocketHistory,
} from "~/lib/responses-websocket-history"

import { registerProcessCleanup } from "~/lib/process-cleanup"
import { createHandlerLogger } from "~/lib/logger"
import {
  MAX_RESPONSES_HISTORY_BYTES,
  restoreResponsesWebSocketInput,
  serializeResponsesWebSocketRequest,
} from "~/lib/responses-websocket-history"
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

const RESPONSES_PAYLOAD_WORKER_THRESHOLD_BYTES = 1024 * 1024
const MAX_CONCURRENT_RESPONSES_PAYLOAD_WORKERS = 4
const connectionHistories = new WeakMap<
  ResponsesWebSocketData,
  ResponsesWebSocketHistory
>()
const historyLogger = createHandlerLogger("responses-websocket-history")
const payloadWorkerWaiters: Array<() => void> = []
interface PayloadWorker {
  onmessage: ((event: MessageEvent<unknown>) => void) | null
  onerror: ((event: ErrorEvent) => void) | null
  postMessage(message: unknown): void
  ref(): void
  unref(): void
  terminate(): unknown
}

const idlePayloadWorkers: Array<PayloadWorker> = []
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
    const history = connectionHistories.get(socketData)
    let prepared = await prepareResponsesWebSocketRequest(
      message,
      abortController.signal,
      history?.requiresFullInput ? history : undefined,
    )
    if (prepared.type === "response.cancel") {
      return
    }
    const canReplay = (code: unknown): boolean =>
      code === "previous_response_not_found"
      && !prepared.historyApplied
      && history !== undefined
      && history.model === prepared.model
      && history.responseId === prepared.previousResponseId
      && !abortController.signal.aborted

    for (let attempt = 0; attempt < 2; attempt++) {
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
      if (abortController.signal.aborted) return

      if (!response.ok) {
        const body = await response.text()
        if (abortController.signal.aborted) return
        const errorEvent = parseResponsesHttpError(body, response.status)
        if (errorEvent) {
          if (attempt === 0 && canReplay(errorEvent.code)) {
            prepared = await prepareResponsesWebSocketRequest(
              message,
              abortController.signal,
              history,
            )
            historyLogger.info(
              "Replaying continuation from connection history",
              {
                model: prepared.model,
                status: response.status,
              },
            )
            continue
          }
          socket.send(JSON.stringify(errorEvent))
          return
        }
        throw new Error(
          `Responses request failed with ${response.status}: ${body}`,
        )
      }

      if (!response.body) {
        throw new Error("Responses request returned no stream")
      }

      const outputItems = new Map<number, string>()
      let outputBytes = 0
      let cacheable = true
      let responseId: string | undefined
      let forwardedEvent = false
      let replayStream = false
      let streamFinished = false
      try {
        for await (const data of readSseData(response.body)) {
          if (abortController.signal.aborted) return
          if (data !== "[DONE]") {
            const event = parseResponsesStreamEvent(data)
            const errorMessage = getParsedResponsesStreamErrorMessage(event)
            if (
              !forwardedEvent
              && attempt === 0
              && event?.type === "error"
              && canReplay(event.error?.code ?? event.code)
            ) {
              replayStream = true
              break
            }
            if (event?.type === "response.created") {
              responseId ||= event.response?.id
            }
            if (event?.type === "response.output_item.done" && cacheable) {
              const item = JSON.stringify(event.item)
              if (item) {
                outputBytes -= Buffer.byteLength(
                  outputItems.get(event.output_index) ?? "",
                )
                outputBytes += Buffer.byteLength(item)
                cacheable = outputBytes <= MAX_RESPONSES_HISTORY_BYTES
                if (cacheable) outputItems.set(event.output_index, item)
                else outputItems.clear()
              }
            }
            if (event?.type === "response.completed") {
              const outputJson =
                event.response?.output?.length ?
                  JSON.stringify(event.response.output)
                : `[${[...outputItems.entries()]
                    .sort(([a], [b]) => a - b)
                    .map(([, item]) => item)
                    .join(",")}]`
              if (cacheable) {
                saveResponsesWebSocketHistory(
                  socketData,
                  prepared,
                  history,
                  responseId || event.response?.id,
                  outputJson,
                )
              } else {
                connectionHistories.delete(socketData)
                historyLogger.warn(
                  "Response exceeds connection history budget",
                  {
                    model: prepared.model,
                    outputBytes,
                  },
                )
              }
            }
            if (
              errorMessage
              || event?.type === "response.failed"
              || event?.type === "response.incomplete"
            ) {
              connectionHistories.delete(socketData)
            }
            socket.send(data)
            forwardedEvent = true
          }
        }
        streamFinished = !replayStream
      } finally {
        if (!streamFinished) {
          await response.body.cancel().catch(() => {})
        }
      }
      if (replayStream) {
        prepared = await prepareResponsesWebSocketRequest(
          message,
          abortController.signal,
          history,
        )
        historyLogger.info("Replaying stream from connection history", {
          model: prepared.model,
        })
        continue
      }
      return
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
  history?: ResponsesWebSocketHistory,
): Promise<PreparedResponsesWebSocketRequest> => {
  const text =
    typeof message === "string" ? message : new TextDecoder().decode(message)
  if (
    Buffer.byteLength(text) + (history?.inputBytes ?? 0)
    >= RESPONSES_PAYLOAD_WORKER_THRESHOLD_BYTES
  ) {
    return await prepareLargeResponsesWebSocketRequest(text, signal, history)
  }

  return prepareResponsesWebSocketRequestSynchronously(text, history)
}

const prepareResponsesWebSocketRequestSynchronously = (
  text: string,
  history?: ResponsesWebSocketHistory,
): PreparedResponsesWebSocketRequest => {
  const payload = parseResponsesWebSocketPayload(text)
  if (payload.type === "response.cancel") {
    return { type: payload.type }
  }

  const restored = restoreResponsesWebSocketInput(
    {
      ...Object.fromEntries(
        Object.entries(payload).filter(([key]) => key !== "type"),
      ),
    } as ResponsesPayload,
    history,
  )
  const requestPayload = limitResponsesWebSocketPayload(restored.payload)
  requestPayload.stream = true
  return serializeResponsesWebSocketRequest(
    requestPayload,
    restored.historyApplied,
  )
}

const prepareLargeResponsesWebSocketRequest = async (
  text: string,
  signal?: AbortSignal,
  history?: ResponsesWebSocketHistory,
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
  let worker: PayloadWorker | undefined
  let reusable = false
  let onAbort: (() => void) | undefined
  try {
    const activeWorker =
      idlePayloadWorkers.pop() ?? createPayloadWorker(workerUrl)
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
            inputJson?: unknown
            model?: unknown
            previousResponseId?: unknown
            historyApplied?: unknown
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
            ...(typeof result.inputJson === "string" ?
              { inputJson: result.inputJson }
            : {}),
            ...(typeof result.model === "string" ?
              { model: result.model }
            : {}),
            ...(typeof result.previousResponseId === "string" ?
              { previousResponseId: result.previousResponseId }
            : {}),
            historyApplied: result.historyApplied === true,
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
        activeWorker.postMessage({ text, history })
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

function createPayloadWorker(url: URL): PayloadWorker {
  if (typeof Bun !== "undefined") return new Worker(url)
  const nodeWorker = new NodeWorker(url)
  const worker: PayloadWorker = {
    onmessage: null,
    onerror: null,
    postMessage: (message) => nodeWorker.postMessage(message),
    ref: () => {
      nodeWorker.ref()
    },
    unref: () => {
      nodeWorker.unref()
    },
    terminate: () => nodeWorker.terminate(),
  }
  nodeWorker.on("message", (data: unknown) => {
    worker.onmessage?.({ data } as MessageEvent<unknown>)
  })
  nodeWorker.on("error", (error) => {
    worker.onerror?.({ message: error.message } as ErrorEvent)
  })
  return worker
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
  connectionHistories.delete(socket.data)
}

const saveResponsesWebSocketHistory = (
  socketData: ResponsesWebSocketData,
  request: PreparedResponsesWebSocketRequest,
  previous: ResponsesWebSocketHistory | undefined,
  responseId: string | undefined,
  outputJson: string,
): void => {
  const prefix =
    (
      request.previousResponseId
      && previous?.responseId === request.previousResponseId
      && previous.model === request.model
    ) ?
      previous
    : undefined
  if (
    !request.model
    || !request.inputJson
    || !responseId
    || (request.previousResponseId && !prefix)
  ) {
    connectionHistories.delete(socketData)
    return
  }
  const inputBytes =
    (prefix?.inputBytes ?? 0)
    + Buffer.byteLength(request.inputJson)
    + Buffer.byteLength(outputJson)
  if (inputBytes > MAX_RESPONSES_HISTORY_BYTES) {
    connectionHistories.delete(socketData)
    historyLogger.warn("Conversation exceeds connection history budget", {
      model: request.model,
      inputBytes,
    })
    return
  }
  connectionHistories.set(socketData, {
    inputJson: [...(prefix?.inputJson ?? []), request.inputJson, outputJson],
    inputBytes,
    model: request.model,
    responseId,
    requiresFullInput:
      request.historyApplied === true
      || (previous?.model === request.model && previous.requiresFullInput),
  })
}

const parseResponsesStreamEvent = (
  data: string,
): ResponseStreamEvent | undefined => {
  try {
    return (JSON.parse(data) ?? undefined) as ResponseStreamEvent | undefined
  } catch (error) {
    if (error instanceof SyntaxError) return undefined
    throw error
  }
}

const getParsedResponsesStreamErrorMessage = (
  event: ResponseStreamEvent | undefined,
): string | null => {
  if (event?.type !== "error") {
    return null
  }
  if (typeof event.error?.message === "string") return event.error.message
  if (typeof event.message === "string") return event.message
  return "Unknown upstream error"
}

export const getResponsesStreamErrorMessage = (data: string): string | null =>
  getParsedResponsesStreamErrorMessage(parseResponsesStreamEvent(data))

function parseResponsesHttpError(
  body: string,
  status: number,
): Record<string, unknown> | null {
  let payload: unknown
  try {
    payload = JSON.parse(body)
  } catch (error) {
    if (error instanceof SyntaxError) return null
    throw error
  }
  if (
    typeof payload !== "object"
    || payload === null
    || !("error" in payload)
  ) {
    return null
  }
  const error = payload.error
  if (
    typeof error !== "object"
    || error === null
    || !("message" in error)
    || typeof error.message !== "string"
  ) {
    return null
  }
  if (
    "code" in error
    && error.code === "unsupported_value"
    && "param" in error
    && error.param === "previous_response_id"
    && error.message === "previous_response_id is not supported"
  ) {
    const replayError = { ...error, code: "previous_response_not_found" }
    return { ...replayError, type: "error", status, error: replayError }
  }
  return { ...error, type: "error", status, error }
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
