import type { ResponsesPayload } from "./lib/types/responses"
import type { ResponsesPayloadWorkerRequest } from "./lib/responses-websocket-history"

import { countTokens } from "gpt-tokenizer/encoding/o200k_base"
import { createHash } from "node:crypto"
import { parentPort } from "node:worker_threads"

import {
  restoreResponsesWebSocketInput,
  serializeResponsesWebSocketRequest,
} from "./lib/responses-websocket-history"
import {
  limitResponsesWebSocketPayload,
  ResponsesPayloadTooLargeError,
} from "./services/copilot/responses-payload-limit"

interface PayloadWorkerScope {
  onmessage:
    | ((event: MessageEvent<ResponsesPayloadWorkerRequest | string>) => void)
    | null
  postMessage(message: unknown): void
}

function processRequest(
  input: ResponsesPayloadWorkerRequest | string,
  reply: (message: unknown) => void,
): void {
  try {
    const request = typeof input === "string" ? { text: input } : input
    const payload = JSON.parse(request.text) as Record<string, unknown>
    if (
      payload.type !== "response.create"
      && payload.type !== "response.cancel"
    ) {
      throw new Error(
        `Unsupported WebSocket event type: ${String(payload.type)}`,
      )
    }
    if (payload.type === "response.cancel") {
      reply({ type: payload.type })
      return
    }

    const restored = restoreResponsesWebSocketInput(
      {
        ...Object.fromEntries(
          Object.entries(payload).filter(([key]) => key !== "type"),
        ),
        stream: true,
      } as ResponsesPayload,
      request.history,
    )
    let requestPayload = limitResponsesWebSocketPayload(restored.payload)
    let estimatedPromptTokens = estimatePromptTokens(requestPayload)
    if (estimatedPromptTokens > 850_000) {
      const originalBytes = Buffer.byteLength(JSON.stringify(requestPayload))
      const targetBytes = Math.max(
        1,
        Math.floor(originalBytes * (830_000 / estimatedPromptTokens)),
      )
      try {
        requestPayload = limitResponsesWebSocketPayload(
          requestPayload,
          targetBytes,
          0,
        )
        estimatedPromptTokens = estimatePromptTokens(requestPayload)
      } catch (error) {
        // Token estimates are advisory: retain the request that already
        // passed the hard transport limit when there is no safe reduction.
        if (!(error instanceof ResponsesPayloadTooLargeError)) throw error
      }
    }
    reply({
      ...serializeResponsesWebSocketRequest(
        requestPayload,
        restored.historyApplied,
      ),
      estimatedPromptTokens,
    })
  } catch (error) {
    reply({
      error: error instanceof Error ? error.message : String(error),
    })
  }
}

if (typeof Bun === "undefined") {
  if (!parentPort) throw new Error("Payload worker requires a parent port")
  const port = parentPort
  port.on("message", (input: ResponsesPayloadWorkerRequest | string) => {
    processRequest(input, (message) => port.postMessage(message))
  })
} else {
  const workerScope = globalThis as unknown as PayloadWorkerScope
  workerScope.onmessage = (event) => {
    processRequest(event.data, (message) => workerScope.postMessage(message))
  }
}

const TOKEN_SAMPLE_CHARS = 4096

// Workers handle successive turns of the same long conversation. Keep only
// bounded digests and counts, never the prompt or any model output.
const MAX_CACHED_COUNTS = 16_384
const tokenCounts = new Map<string, number>()

function countText(text: string): number {
  if (text.length < 128) return countTokens(text)

  // Use code units so even unpaired surrogates in a sample stay distinct.
  const digest = createHash("sha256").update(text, "utf16le").digest("base64")
  const cached = tokenCounts.get(digest)
  if (cached !== undefined) return cached

  const tokens = countTokens(text)
  if (tokenCounts.size >= MAX_CACHED_COUNTS) tokenCounts.clear()
  tokenCounts.set(digest, tokens)
  return tokens
}

const estimatePromptTokens = (payload: ResponsesPayload): number =>
  Math.ceil(estimateValueTokens(payload))

const estimateValueTokens = (value: unknown, key?: string): number => {
  if (key === "encrypted_content" || value === null || value === undefined) {
    return 0
  }
  if (typeof value === "string") {
    return estimateStringTokens(value)
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return 1
  }
  if (Array.isArray(value)) {
    return (value as Array<unknown>).reduce<number>(
      (total, item) => total + estimateValueTokens(item) + 1,
      0,
    )
  }
  if (typeof value === "object") {
    return Object.entries(value as Record<string, unknown>).reduce<number>(
      (total, [entryKey, entryValue]) =>
        total
        + countText(entryKey)
        + estimateValueTokens(entryValue, entryKey)
        + 1,
      0,
    )
  }
  return 0
}

const estimateStringTokens = (value: string): number => {
  if (value.length <= TOKEN_SAMPLE_CHARS * 2) {
    return countText(value)
  }
  const sample =
    value.slice(0, TOKEN_SAMPLE_CHARS) + value.slice(-TOKEN_SAMPLE_CHARS)
  return (countText(sample) / sample.length) * value.length
}
