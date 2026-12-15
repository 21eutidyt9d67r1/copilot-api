import { createHash } from "node:crypto"

import { requestContext } from "~/lib/request-context"
import type {
  ResponseInputItem,
  ResponseOutputItem,
  ResponseStreamEvent,
  ResponsesPayload,
} from "~/lib/types/responses"
import type { PooledWebSocketConnection } from "~/services/responses-websocket"

type ContinuationItem = ResponseInputItem | ResponseOutputItem

interface ContinuationAnchor {
  type: "function_call" | "custom_tool_call" | "tool_search_call" | "reasoning"
  value: string
}

interface ContinuationState {
  responseId: string
  anchor: ContinuationAnchor
  compactionHash: string | null
}

interface ResponseIdAlias {
  clientId: string
  upstreamId: string
}

interface OutputMarker {
  anchor: ContinuationAnchor | undefined
  assistant: boolean
}

const states = new WeakMap<PooledWebSocketConnection, ContinuationState>()
const responseIdAliases = new WeakMap<
  PooledWebSocketConnection,
  ResponseIdAlias
>()

// Trace affinity identifies the current agent, independently of its root group.
export function getResponsesContinuationSession(): string | undefined {
  return requestContext.getStore()?.sessionAffinity?.trim() || undefined
}

function getAnchor(item: ContinuationItem): ContinuationAnchor | undefined {
  if (item.type === "reasoning") {
    if (typeof item.encrypted_content === "string" && item.encrypted_content)
      return { type: item.type, value: item.encrypted_content }
  } else if (
    item.type === "function_call"
    || item.type === "custom_tool_call"
    || item.type === "tool_search_call"
  ) {
    if (typeof item.call_id === "string" && item.call_id)
      return { type: item.type, value: item.call_id }
  }
  return undefined
}

function isAssistantItem(item: ContinuationItem): boolean {
  return (
    ("role" in item && item.role === "assistant")
    || item.type === "reasoning"
    || item.type === "function_call"
    || item.type === "custom_tool_call"
    || item.type === "tool_search_call"
    || item.type === "web_search_call"
  )
}

// SHA-256 of the latest compaction ciphertext. Null when that item is absent
// or has no string ciphertext. The ciphertext itself is not retained.
function hashCompactionCheckpoint(
  input: ReadonlyArray<ResponseInputItem>,
): string | null {
  const item = input.findLast(
    (candidate) => "type" in candidate && candidate.type === "compaction",
  )
  if (
    !item
    || !("encrypted_content" in item)
    || typeof item.encrypted_content !== "string"
  )
    return null
  return createHash("sha256").update(item.encrypted_content).digest("hex")
}

function findDeltaStart(
  input: ReadonlyArray<ResponseInputItem>,
  anchor: ContinuationAnchor,
): number {
  const index = input.findLastIndex((item) => {
    const candidate = getAnchor(item)
    return candidate?.type === anchor.type && candidate.value === anchor.value
  })
  if (index < 0) return -1
  let start = index + 1
  while (start < input.length && isAssistantItem(input[start])) start += 1
  return start < input.length ? start : -1
}

export function prepareResponsesContinuation<T extends ResponsesPayload>(
  payload: T,
  connection: PooledWebSocketConnection,
  forceFull: boolean,
  clientSignal?: AbortSignal,
) {
  const previous = states.get(connection)
  const { input, previous_response_id: explicitPrevious } = payload
  const alias = responseIdAliases.get(connection)
  const resolvedPayload =
    (
      typeof explicitPrevious === "string"
      && !connection.closed
      && alias?.clientId === explicitPrevious
      && alias.upstreamId !== explicitPrevious
    ) ?
      { ...payload, previous_response_id: alias.upstreamId }
    : payload
  const eligible =
    Array.isArray(input)
    && explicitPrevious == null
    && payload.generate !== false
  // Compare the checkpoint before slicing so a surviving anchor cannot drop it.
  const compactionHash =
    Array.isArray(input) ? hashCompactionCheckpoint(input) : null
  const start =
    (
      eligible
      && explicitPrevious === undefined
      && !forceFull
      && !connection.closed
      && previous
      && previous.compactionHash === compactionHash
    ) ?
      findDeltaStart(input, previous.anchor)
    : -1
  const outgoing =
    start >= 0 && previous && Array.isArray(input) ?
      {
        ...payload,
        previous_response_id: previous.responseId,
        input: input.slice(start),
      }
    : resolvedPayload
  // Track only opaque anchors and item roles, never output text.
  const outputItems = new Map<number, OutputMarker>()
  let candidate: ContinuationState | undefined
  let clientResponseId: string | undefined
  let interruptedTerminal = false
  const markOutput = (item: ContinuationItem): OutputMarker => ({
    anchor: getAnchor(item),
    assistant: isAssistantItem(item),
  })

  return {
    payload: outgoing,
    // Explicit-ID translation must never enable replaying a delta as full input.
    usedPrevious: start >= 0,
    observe(event: ResponseStreamEvent): void {
      if (!clientResponseId && "response" in event)
        clientResponseId = event.response?.id
      if (event.type === "response.output_item.done") {
        outputItems.set(event.output_index, markOutput(event.item))
      }
      if (
        event.type !== "response.completed"
        && event.type !== "response.incomplete"
      )
        return
      const interrupted =
        event.type === "response.incomplete"
        && event.response?.status === "incomplete"
        && event.response.incomplete_details?.reason === "interrupted"
      const completed =
        event.type === "response.completed"
        && event.response?.status === "completed"
      // Completed and interrupted turns advance server history even without a
      // replayable anchor. Their parent ID must never remain the latest ID.
      if (completed || interrupted) {
        states.delete(connection)
        responseIdAliases.delete(connection)
        if (event.response.id && !connection.closed) {
          responseIdAliases.set(connection, {
            clientId: clientResponseId || event.response.id,
            upstreamId: event.response.id,
          })
        }
      }
      if (
        !eligible
        || connection.closed
        || (!completed && !interrupted)
        || !event.response.id
      )
        return

      interruptedTerminal = interrupted
      if (!Array.isArray(event.response.output) && outputItems.size === 0)
        return
      // Clients replay item.done, whose opaque signature can differ from the
      // terminal response. Terminal output only fills missing item markers.
      for (const [index, item] of (event.response.output ?? []).entries()) {
        if (!outputItems.has(index)) outputItems.set(index, markOutput(item))
      }
      const output = [...outputItems.entries()].sort(([a], [b]) => a - b)
      if (output.some(([index], i) => index !== i)) return
      let anchor: ContinuationAnchor | undefined
      for (const [, item] of output) {
        if (item.anchor) anchor = item.anchor
        else if (!item.assistant) anchor = undefined
      }
      if (anchor)
        candidate = {
          responseId: event.response.id,
          anchor,
          compactionHash,
        }
    },
    finish(): void {
      if (
        candidate
        && !connection.closed
        && (interruptedTerminal || !clientSignal?.aborted)
      )
        states.set(connection, candidate)
    },
  }
}
