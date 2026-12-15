import type { ResponseInputItem, ResponsesPayload } from "./types/responses"

export const MAX_RESPONSES_HISTORY_BYTES = 30 * 1024 * 1024

export interface ResponsesWebSocketHistory {
  inputJson: Array<string>
  inputBytes: number
  model: string
  responseId: string
  requiresFullInput: boolean
}

export interface PreparedResponsesWebSocketRequest {
  body?: string
  estimatedPromptTokens?: number
  inputJson?: string
  model?: string
  previousResponseId?: string
  historyApplied?: boolean
  type: "response.create" | "response.cancel"
}

export interface ResponsesPayloadWorkerRequest {
  text: string
  history?: ResponsesWebSocketHistory
}

const asInputItems = (
  input: ResponsesPayload["input"],
): Array<ResponseInputItem> =>
  typeof input === "string" ?
    [{ type: "message", role: "user", content: input }]
  : (input ?? [])

export const restoreResponsesWebSocketInput = (
  payload: ResponsesPayload,
  history?: ResponsesWebSocketHistory,
): { payload: ResponsesPayload; historyApplied: boolean } => {
  if (
    !history
    || payload.model !== history.model
    || payload.previous_response_id !== history.responseId
  ) {
    return { payload, historyApplied: false }
  }

  const restored = {
    ...payload,
    input: [
      ...history.inputJson.flatMap(
        (part) => JSON.parse(part) as Array<ResponseInputItem>,
      ),
      ...asInputItems(payload.input),
    ],
  }
  delete restored.previous_response_id
  return { payload: restored, historyApplied: true }
}

export const serializeResponsesWebSocketRequest = (
  payload: ResponsesPayload,
  historyApplied: boolean,
): PreparedResponsesWebSocketRequest => ({
  body: JSON.stringify(payload),
  inputJson: JSON.stringify(asInputItems(payload.input)),
  model: payload.model,
  previousResponseId: payload.previous_response_id ?? undefined,
  historyApplied,
  type: "response.create",
})
