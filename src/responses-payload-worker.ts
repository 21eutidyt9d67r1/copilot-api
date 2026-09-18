import type { ResponsesPayload } from "./services/copilot/create-responses"

import { encode } from "gpt-tokenizer/encoding/o200k_base"

import { limitResponsesWebSocketPayload } from "./services/copilot/create-responses"

interface PayloadWorkerScope {
  onmessage: ((event: MessageEvent<string>) => void) | null
  postMessage(message: unknown): void
}

const workerScope = globalThis as unknown as PayloadWorkerScope

workerScope.onmessage = (event: MessageEvent<string>) => {
  try {
    const payload = JSON.parse(event.data) as Record<string, unknown>
    if (
      payload.type !== "response.create"
      && payload.type !== "response.cancel"
    ) {
      throw new Error(
        `Unsupported WebSocket event type: ${String(payload.type)}`,
      )
    }
    if (payload.type === "response.cancel") {
      workerScope.postMessage({ type: payload.type })
      return
    }

    let requestPayload = limitResponsesWebSocketPayload({
      ...Object.fromEntries(
        Object.entries(payload).filter(([key]) => key !== "type"),
      ),
      stream: true,
    } as ResponsesPayload)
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
        if (
          !(error instanceof Error)
          || !error.message.includes(
            "remains too large after removing all completed historical tool groups",
          )
        ) {
          throw error
        }
      }
    }
    workerScope.postMessage({
      body: JSON.stringify(requestPayload),
      estimatedPromptTokens,
      type: payload.type,
    })
  } catch (error) {
    workerScope.postMessage({
      error: error instanceof Error ? error.message : String(error),
    })
  }
}

const TOKEN_SAMPLE_CHARS = 4096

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
        + encode(entryKey).length
        + estimateValueTokens(entryValue, entryKey)
        + 1,
      0,
    )
  }
  return 0
}

const estimateStringTokens = (value: string): number => {
  if (value.length <= TOKEN_SAMPLE_CHARS * 2) {
    return encode(value).length
  }
  const sample =
    value.slice(0, TOKEN_SAMPLE_CHARS) + value.slice(-TOKEN_SAMPLE_CHARS)
  return (encode(sample).length / sample.length) * value.length
}
