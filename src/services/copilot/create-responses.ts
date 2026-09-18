import consola from "consola"
import { events } from "fetch-event-stream"
import { Buffer } from "node:buffer"
import { createHash, randomUUID } from "node:crypto"

import type { SubagentMarker } from "~/lib/subagent"
import type { PooledWebSocketRequest } from "~/services/responses-websocket"

import {
  copilotBaseUrl,
  copilotHeaders,
  copilotWebSocketHeaders,
  prepareForCompact,
  prepareInteractionHeaders,
} from "~/lib/api-config"
import { COMPACT_REQUEST, type CompactType } from "~/lib/compact"
import {
  logCopilotQuotaSnapshots,
  logCopilotRateLimits,
  type CopilotQuotaSnapshot,
} from "~/lib/copilot-rate-limit"
import { HTTPError } from "~/lib/error"
import {
  FORCED_COPILOT_MODEL,
  FORCED_COPILOT_REASONING_EFFORT,
} from "~/lib/forced-copilot-model"
import { state } from "~/lib/state"
import {
  closePooledWebSocketBinding,
  createPooledWebSocketStream,
  createWebSocketUrl,
} from "~/services/responses-websocket"
import {
  prepareResponsesPayloadForGeneration,
  recordRejectedResponsesEncryptedItems,
  recordResponsesGenerationResult,
  recoverStaleResponsesPreviousId,
} from "~/services/copilot/responses-session-state"

export interface ResponsesPayload {
  model: string
  instructions?: string | null
  input?: string | Array<ResponseInputItem>
  tools?: Array<Tool> | null
  tool_choice?: ToolChoiceOptions | ToolChoiceFunction
  temperature?: number | null
  top_p?: number | null
  max_output_tokens?: number | null
  metadata?: Metadata | null
  stream?: boolean | null
  safety_identifier?: string | null
  prompt_cache_key?: string | null
  prompt_cache_retention?: "in_memory" | "24h" | null
  parallel_tool_calls?: boolean | null
  store?: boolean | null
  reasoning?: Reasoning | null
  context_management?: Array<ResponseContextManagementItem> | null
  include?: Array<ResponseIncludable>
  service_tier?: string | null // NOTE: Unsupported by GitHub Copilot
  [key: string]: unknown
}

export type ToolChoiceOptions = "none" | "auto" | "required"
export type ToolSearchExecution = "client" | "server"

export interface ToolChoiceFunction {
  name: string
  type: "function"
}

export type Tool =
  | FunctionTool
  | ToolSearchTool
  | NamespaceTool
  | Record<string, unknown>

export interface FunctionTool {
  name: string
  parameters: { [key: string]: unknown } | null
  strict: boolean | null
  type: "function"
  description?: string | null
  defer_loading?: boolean | null
}

export interface ToolSearchTool {
  type: "tool_search"
  execution?: ToolSearchExecution | null
  description?: string | null
  parameters?: { [key: string]: unknown } | null
}

export interface NamespaceTool {
  type: "namespace"
  name: string
  description?: string | null
  tools: Array<FunctionTool>
}

export type ResponseIncludable =
  | "file_search_call.results"
  | "web_search_call.results"
  | "web_search_call.action.sources"
  | "message.input_image.image_url"
  | "computer_call_output.output.image_url"
  | "reasoning.encrypted_content"
  | "code_interpreter_call.outputs"
  | "message.output_text.logprobs"

export interface Reasoning {
  effort?:
    | "none"
    | "minimal"
    | "low"
    | "medium"
    | "high"
    | "xhigh"
    | "max"
    | null
  summary?: "auto" | "concise" | "detailed" | null
  context?: "auto" | "current_turn" | "all_turns" | null
}

export interface ResponseContextManagementCompactionItem {
  type: "compaction"
  compact_threshold: number
}

export type ResponseContextManagementItem =
  ResponseContextManagementCompactionItem

export interface ResponseInputMessage {
  type?: "message"
  role: "user" | "assistant" | "system" | "developer"
  content?: string | Array<ResponseInputContent>
  status?: string
  phase?: "commentary" | "final_answer"
}

export interface ResponseFunctionToolCallItem {
  type: "function_call"
  call_id: string
  name: string
  arguments: string
  status?: "in_progress" | "completed" | "incomplete"
  namespace?: string | null
}

export interface ResponseFunctionCallOutputItem {
  type: "function_call_output"
  call_id: string
  output: string | Array<ResponseInputContent>
  status?: "in_progress" | "completed" | "incomplete"
}

export interface ResponseToolSearchCallItem {
  type: "tool_search_call"
  call_id: string
  arguments: Record<string, unknown> | string
  execution?: ToolSearchExecution | null
  status?: "in_progress" | "completed" | "incomplete"
}

export interface ResponseToolSearchOutputItem {
  type: "tool_search_output"
  call_id: string
  tools: Array<Tool>
  execution?: ToolSearchExecution | null
  status?: "in_progress" | "completed" | "incomplete"
}

export interface ResponseInputReasoning {
  id?: string
  type: "reasoning"
  summary: Array<{
    type: "summary_text"
    text: string
  }>
  encrypted_content: string
}

export interface ResponseInputCompaction {
  id: string
  type: "compaction"
  encrypted_content: string
}

export interface ResponseInputCompactionTrigger {
  type: "compaction_trigger"
}

export interface ResponseInputAdditionalTools {
  id?: string
  role: "developer"
  tools: Array<Tool>
  type: "additional_tools"
}

export type ResponseInputItem =
  | ResponseInputMessage
  | ResponseFunctionToolCallItem
  | ResponseFunctionCallOutputItem
  | ResponseToolSearchCallItem
  | ResponseToolSearchOutputItem
  | ResponseInputReasoning
  | ResponseInputCompaction
  | ResponseInputCompactionTrigger
  | ResponseInputAdditionalTools
  | Record<string, unknown>

export type ResponseInputContent =
  | ResponseInputText
  | ResponseInputImage
  | ResponseInputFile
  | Record<string, unknown>

export interface ResponseInputText {
  type: "input_text" | "output_text"
  text: string
}

export interface ResponseInputImage {
  type: "input_image"
  image_url?: string | null
  file_id?: string | null
  detail: "low" | "high" | "auto"
}

export interface ResponseInputFile {
  type: "input_file"
  file_data?: string | null
  file_id?: string | null
  filename?: string | null
}

export interface ResponsesResult {
  id: string
  object: "response"
  created_at: number
  model: string
  output: Array<ResponseOutputItem>
  output_text: string
  status: string
  copilot_usage?: CopilotUsage | null
  usage?: ResponseUsage | null
  error: ResponseError | null
  incomplete_details: IncompleteDetails | null
  instructions: string | null
  metadata: Metadata | null
  parallel_tool_calls: boolean
  temperature: number | null
  tool_choice: unknown
  tools: Array<Tool>
  top_p: number | null
}

export interface CopilotUsage {
  total_nano_aiu?: number | null
}

export type Metadata = { [key: string]: string }

export interface IncompleteDetails {
  reason?: "max_output_tokens" | "content_filter"
}

export interface ResponseError {
  code: string | null
  message: string
}

export type ResponseOutputItem =
  | ResponseOutputMessage
  | ResponseOutputReasoning
  | ResponseOutputFunctionCall
  | ResponseOutputToolSearchCall
  | ResponseOutputToolSearchOutput
  | ResponseOutputWebSearchCall
  | ResponseOutputCompaction

export interface ResponseOutputMessage {
  id: string
  type: "message"
  role: "assistant"
  status: "completed" | "in_progress" | "incomplete"
  content?: Array<ResponseOutputContentBlock>
}

export interface ResponseOutputReasoning {
  id: string
  type: "reasoning"
  summary?: Array<ResponseReasoningBlock>
  encrypted_content?: string
  status?: "completed" | "in_progress" | "incomplete"
}

export interface ResponseReasoningBlock {
  type: string
  text?: string
}

export interface ResponseOutputFunctionCall {
  id?: string
  type: "function_call"
  call_id: string
  name: string
  arguments: string
  status?: "in_progress" | "completed" | "incomplete"
  namespace?: string | null
}

export interface ResponseOutputToolSearchCall {
  id?: string
  type: "tool_search_call"
  call_id: string
  arguments: Record<string, unknown> | string
  execution?: ToolSearchExecution | null
  status?: "in_progress" | "completed" | "incomplete"
}

export interface ResponseOutputToolSearchOutput {
  id?: string
  type: "tool_search_output"
  call_id: string
  tools: Array<Tool>
  execution?: ToolSearchExecution | null
  status?: "in_progress" | "completed" | "incomplete"
}

export interface ResponseOutputWebSearchCall {
  id?: string
  type: "web_search_call"
  action?: {
    query?: string
    queries?: Array<string>
    sources?: Array<{ type?: "url"; url: string }>
    type?: string
    url?: string
    pattern?: string
  }
  status?: "in_progress" | "searching" | "completed" | "failed"
}

export interface ResponseOutputCompaction {
  id: string
  type: "compaction"
  encrypted_content: string
}

export type ResponseOutputContentBlock =
  | ResponseOutputText
  | ResponseOutputRefusal
  | Record<string, unknown>

export interface ResponseOutputText {
  type: "output_text"
  text: string
  annotations: Array<unknown>
}

export interface ResponseOutputRefusal {
  type: "refusal"
  refusal: string
}

export interface ResponseUsage {
  input_tokens: number
  output_tokens?: number
  total_tokens: number
  input_tokens_details?: {
    cached_tokens: number
    cache_write_tokens?: number
  }
  output_tokens_details?: {
    reasoning_tokens: number
  }
}

export type ResponseStreamEvent =
  | ResponseCompletedEvent
  | ResponseIncompleteEvent
  | ResponseCreatedEvent
  | ResponseInProgressEvent
  | ResponseErrorEvent
  | ResponseFunctionCallArgumentsDeltaEvent
  | ResponseFunctionCallArgumentsDoneEvent
  | ResponseFailedEvent
  | ResponseOutputItemAddedEvent
  | ResponseOutputItemDoneEvent
  | ResponseContentPartAddedEvent
  | ResponseOutputTextAnnotationAddedEvent
  | ResponseContentPartDoneEvent
  | ResponseWebSearchCallInProgressEvent
  | ResponseWebSearchCallSearchingEvent
  | ResponseWebSearchCallCompletedEvent
  | ResponseReasoningSummaryPartAddedEvent
  | ResponseReasoningSummaryPartDoneEvent
  | ResponseReasoningSummaryTextDeltaEvent
  | ResponseReasoningSummaryTextDoneEvent
  | ResponseTextDeltaEvent
  | ResponseTextDoneEvent

export interface ResponseCompletedEvent {
  copilot_quota_snapshots?: Record<string, CopilotQuotaSnapshot>
  copilot_usage?: CopilotUsage | null
  response: ResponsesResult
  sequence_number: number
  type: "response.completed"
}

export interface ResponseIncompleteEvent {
  copilot_usage?: CopilotUsage | null
  response: ResponsesResult
  sequence_number: number
  type: "response.incomplete"
}

export interface ResponseCreatedEvent {
  response: ResponsesResult
  sequence_number: number
  type: "response.created"
}

export interface ResponseInProgressEvent {
  response: ResponsesResult
  sequence_number: number
  type: "response.in_progress"
}

export interface ResponseErrorEvent {
  code: string | null
  message: string
  param: string | null
  sequence_number: number
  type: "error"
  error?: {
    type?: string | null
    code: string | null
    message: string
  }
  status_code?: number
  headers?: Record<string, string>
}

export interface ResponseFunctionCallArgumentsDeltaEvent {
  delta: string
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.function_call_arguments.delta"
}

export interface ResponseFunctionCallArgumentsDoneEvent {
  arguments: string
  item_id: string
  name: string
  output_index: number
  sequence_number: number
  type: "response.function_call_arguments.done"
}

export interface ResponseFailedEvent {
  copilot_usage?: CopilotUsage | null
  response: ResponsesResult
  sequence_number: number
  type: "response.failed"
}

export interface ResponseOutputItemAddedEvent {
  item: ResponseOutputItem
  output_index: number
  sequence_number: number
  type: "response.output_item.added"
}

export interface ResponseOutputItemDoneEvent {
  item: ResponseOutputItem
  output_index: number
  sequence_number: number
  type: "response.output_item.done"
}

export interface ResponseContentPartAddedEvent {
  content_index: number
  item_id: string
  output_index: number
  part: ResponseOutputContentBlock
  sequence_number: number
  type: "response.content_part.added"
}

export interface ResponseOutputTextAnnotationAddedEvent {
  annotation: unknown
  annotation_index?: number
  content_index: number
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.output_text.annotation.added"
}

export interface ResponseContentPartDoneEvent {
  content_index: number
  item_id: string
  output_index: number
  part: ResponseOutputContentBlock
  sequence_number: number
  type: "response.content_part.done"
}

export interface ResponseWebSearchCallInProgressEvent {
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.web_search_call.in_progress"
}

export interface ResponseWebSearchCallSearchingEvent {
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.web_search_call.searching"
}

export interface ResponseWebSearchCallCompletedEvent {
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.web_search_call.completed"
}

export interface ResponseReasoningSummaryPartAddedEvent {
  item_id: string
  output_index: number
  part: ResponseReasoningBlock
  sequence_number: number
  summary_index: number
  type: "response.reasoning_summary_part.added"
}

export interface ResponseReasoningSummaryPartDoneEvent {
  item_id: string
  output_index: number
  part: ResponseReasoningBlock
  sequence_number: number
  summary_index: number
  type: "response.reasoning_summary_part.done"
}

export interface ResponseReasoningSummaryTextDeltaEvent {
  delta: string
  item_id: string
  output_index: number
  sequence_number: number
  summary_index: number
  type: "response.reasoning_summary_text.delta"
}

export interface ResponseReasoningSummaryTextDoneEvent {
  item_id: string
  output_index: number
  sequence_number: number
  summary_index: number
  text: string
  type: "response.reasoning_summary_text.done"
}

export interface ResponseTextDeltaEvent {
  content_index: number
  delta: string
  item_id: string
  output_index: number
  sequence_number: number
  type: "response.output_text.delta"
}

export interface ResponseTextDoneEvent {
  content_index: number
  item_id: string
  output_index: number
  sequence_number: number
  text: string
  type: "response.output_text.done"
}

export type ResponsesStream = ReturnType<typeof events>
export type CreateResponsesReturn = ResponsesResult | ResponsesStream
export type ResponsesTransport = "http" | "websocket"

const RESPONSES_GENERATION_CAPACITY = 12
const MEDIUM_RESPONSES_PAYLOAD_BYTES = 1024 * 1024
const LARGE_RESPONSES_PAYLOAD_BYTES = 4 * 1024 * 1024
const RESPONSES_PRIORITY_AGING_MS = 30_000
const responsesGenerationWaiters: Array<{
  enqueuedAtMs: number
  grant: () => void
  priority: number
  sequence: number
  signal?: AbortSignal
  weight: number
}> = []
let activeResponsesGenerationWeight = 0
let responsesGenerationWaiterSequence = 0

type ResponsesStreamChunk = {
  data?: string
  event?: string
  id?: string | number
}

interface ResponsesRequestOptions {
  vision: boolean
  initiator: "agent" | "user"
  subagentMarker?: SubagentMarker | null
  requestId: string
  estimatedPromptTokens?: number
  payloadBytes?: number
  signal?: AbortSignal
  sessionId?: string
  compactType?: CompactType
  connectionId?: string
  keepWebSocketAlive?: boolean
  transport?: ResponsesTransport
}

export const createResponses = async (
  payload: ResponsesPayload,
  {
    vision,
    initiator,
    subagentMarker,
    requestId,
    estimatedPromptTokens,
    payloadBytes,
    signal,
    sessionId,
    compactType,
    connectionId,
    keepWebSocketAlive = false,
    transport = "http",
  }: ResponsesRequestOptions,
): Promise<CreateResponsesReturn> => {
  if (!state.copilotToken) throw new Error("Copilot token not found")

  payload.model = FORCED_COPILOT_MODEL
  payload.reasoning = {
    ...(payload.reasoning ?? {}),
    effort: FORCED_COPILOT_REASONING_EFFORT,
  }
  const strippedUnsupportedEncryptedContent =
    stripUnsupportedEncryptedInputContent(payload)
  if (strippedUnsupportedEncryptedContent > 0) {
    consola.debug(
      `Removed ${strippedUnsupportedEncryptedContent} unsupported encrypted input field(s) before forwarding to Copilot`,
    )
  }
  const durableSessionKey = buildResponsesDurableSessionKey({
    sessionId,
    subagentMarker,
  })
  if (durableSessionKey && !payload.prompt_cache_key) {
    payload.prompt_cache_key = createResponsesPromptCacheKey(durableSessionKey)
  }
  const generationWeight = getResponsesGenerationWeight(payloadBytes)
  const generationPriority = getResponsesGenerationPriority(
    subagentMarker,
    compactType,
  )
  if (estimatedPromptTokens && estimatedPromptTokens > 850_000) {
    consola.warn(
      `Responses prompt remains near the Copilot limit after proactive preparation: estimated ${estimatedPromptTokens} tokens`,
    )
  }

  const headers: Record<string, string> = {
    ...copilotHeaders(state, requestId, vision),
    "x-initiator": initiator,
  }

  prepareInteractionHeaders(sessionId, Boolean(subagentMarker), headers)

  prepareForCompact(headers, compactType)

  // service_tier is not supported by github copilot
  payload.service_tier = undefined
  consola.log(`<-- model: ${payload.model}`)

  const effectiveTransport =
    compactType === COMPACT_REQUEST ? "http" : transport

  if (payload.stream === true && effectiveTransport === "websocket") {
    const websocketRequest = prepareResponsesWebSocketRequest(
      payload,
      headers,
      {
        requestId,
        connectionId,
        signal,
        sessionId,
        subagentMarker,
      },
    )
    const stream = createPooledResponsesWebSocketStream(
      websocketRequest,
      keepWebSocketAlive,
    )
    return limitConcurrentResponsesStream(stream, generationWeight, {
      generationPriority,
      payloadBytes,
      requestId,
      sessionId,
      signal,
    })
  }

  const admissionStartedAtMs = Date.now()
  const releaseGeneration = await acquireResponsesGeneration(
    generationWeight,
    generationPriority,
    signal,
  )
  logResponsesGenerationAdmission({
    admissionStartedAtMs,
    generationPriority,
    generationWeight,
    payloadBytes,
    requestId,
    sessionId,
  })
  try {
    const response = await createHttpResponses(payload, headers, signal)
    if (isAsyncIterableResponsesStream(response)) {
      return releaseResponsesGenerationAfterStream(response, releaseGeneration)
    }
    releaseGeneration()
    return response
  } catch (error) {
    releaseGeneration()
    throw error
  }
}

const limitConcurrentResponsesStream = (
  source: AsyncIterable<ResponsesStreamChunk>,
  weight: number,
  options: {
    generationPriority: number
    payloadBytes?: number
    requestId: string
    sessionId?: string
    signal?: AbortSignal
  },
): ResponsesStream =>
  createResponsesSafeStream(
    acquireResponsesGenerationForStream(source, weight, options),
  )

const acquireResponsesGenerationForStream = async function* (
  source: AsyncIterable<ResponsesStreamChunk>,
  weight: number,
  options: {
    generationPriority: number
    payloadBytes?: number
    requestId: string
    sessionId?: string
    signal?: AbortSignal
  },
): AsyncGenerator<ResponsesStreamChunk, void, unknown> {
  const admissionStartedAtMs = Date.now()
  const releaseGeneration = await acquireResponsesGeneration(
    weight,
    options.generationPriority,
    options.signal,
  )
  logResponsesGenerationAdmission({
    admissionStartedAtMs,
    generationPriority: options.generationPriority,
    generationWeight: weight,
    payloadBytes: options.payloadBytes,
    requestId: options.requestId,
    sessionId: options.sessionId,
  })
  try {
    yield* source
  } finally {
    releaseGeneration()
  }
}

const releaseResponsesGenerationAfterStream = async function* <TChunk>(
  source: AsyncIterable<TChunk>,
  releaseGeneration: () => void,
): AsyncGenerator<TChunk, void, unknown> {
  try {
    yield* source
  } finally {
    releaseGeneration()
  }
}

const acquireResponsesGeneration = async (
  weight: number,
  priority: number,
  signal?: AbortSignal,
): Promise<() => void> => {
  if (signal?.aborted) {
    throw new Error("Responses request aborted while waiting for capacity")
  }
  if (
    responsesGenerationWaiters.length === 0
    && activeResponsesGenerationWeight + weight <= RESPONSES_GENERATION_CAPACITY
  ) {
    activeResponsesGenerationWeight += weight
    return createResponsesGenerationRelease(weight)
  }

  return await new Promise<() => void>((resolve, reject) => {
    const waiter = {
      enqueuedAtMs: Date.now(),
      grant: () => {
        signal?.removeEventListener("abort", onAbort)
        resolve(createResponsesGenerationRelease(weight))
      },
      priority,
      sequence: responsesGenerationWaiterSequence,
      signal,
      weight,
    }
    responsesGenerationWaiterSequence += 1
    const onAbort = () => {
      const index = responsesGenerationWaiters.indexOf(waiter)
      if (index >= 0) {
        responsesGenerationWaiters.splice(index, 1)
      }
      reject(new Error("Responses request aborted while waiting for capacity"))
    }
    responsesGenerationWaiters.push(waiter)
    admitResponsesGenerationWaiters()
    signal?.addEventListener("abort", onAbort, { once: true })
    if (signal?.aborted) {
      onAbort()
    }
  })
}

const createResponsesGenerationRelease = (weight: number): (() => void) => {
  let released = false
  return () => {
    if (released) {
      return
    }
    released = true
    activeResponsesGenerationWeight -= weight
    admitResponsesGenerationWaiters()
  }
}

const admitResponsesGenerationWaiters = (): void => {
  while (responsesGenerationWaiters.length > 0) {
    const available =
      RESPONSES_GENERATION_CAPACITY - activeResponsesGenerationWeight
    const now = Date.now()
    const candidate = responsesGenerationWaiters
      .filter((waiter) => waiter.weight <= available)
      .sort((left, right) => {
        const priorityDifference =
          getAgedResponsesPriority(left, now)
          - getAgedResponsesPriority(right, now)
        return priorityDifference || left.sequence - right.sequence
      })[0]
    if (!candidate) {
      return
    }
    responsesGenerationWaiters.splice(
      responsesGenerationWaiters.indexOf(candidate),
      1,
    )
    activeResponsesGenerationWeight += candidate.weight
    candidate.grant()
  }
}

const getAgedResponsesPriority = (
  waiter: (typeof responsesGenerationWaiters)[number],
  now: number,
): number =>
  Math.max(
    0,
    waiter.priority
      - Math.floor((now - waiter.enqueuedAtMs) / RESPONSES_PRIORITY_AGING_MS),
  )

const logResponsesGenerationAdmission = ({
  admissionStartedAtMs,
  generationPriority,
  generationWeight,
  payloadBytes,
  requestId,
  sessionId,
}: {
  admissionStartedAtMs: number
  generationPriority: number
  generationWeight: number
  payloadBytes?: number
  requestId: string
  sessionId?: string
}): void => {
  consola.info("Responses generation admitted", {
    activeGenerationWeight: activeResponsesGenerationWeight,
    generationPriority,
    generationWeight,
    payloadBytes: payloadBytes ?? null,
    queuedGenerations: responsesGenerationWaiters.length,
    queueWaitMs: Date.now() - admissionStartedAtMs,
    requestId,
    sessionId: sessionId ?? null,
  })
}

const getResponsesGenerationPriority = (
  subagentMarker?: SubagentMarker | null,
  compactType?: CompactType,
): number => {
  if (!subagentMarker && !compactType) {
    return 0
  }
  if (
    compactType
    || subagentMarker?.agent_type === "memory_consolidation"
    || subagentMarker?.agent_type === "compact"
  ) {
    return 2
  }
  return 1
}

const getResponsesGenerationWeight = (payloadBytes?: number): number => {
  if (payloadBytes && payloadBytes >= LARGE_RESPONSES_PAYLOAD_BYTES) {
    return 3
  }
  if (payloadBytes && payloadBytes >= MEDIUM_RESPONSES_PAYLOAD_BYTES) {
    return 2
  }
  return 1
}

const isAsyncIterableResponsesStream = (
  response: CreateResponsesReturn,
): response is ResponsesStream =>
  typeof (response as AsyncIterable<unknown>)[Symbol.asyncIterator]
  === "function"

const createHttpResponses = async (
  payload: ResponsesPayload,
  headers: Record<string, string>,
  signal?: AbortSignal,
): Promise<CreateResponsesReturn> => {
  let currentPayload = { ...payload }
  delete currentPayload.previous_response_id
  const recoveredEncryptedSelectors = new Set<string>()

  while (true) {
    const response = await fetch(`${copilotBaseUrl(state)}/responses`, {
      method: "POST",
      headers,
      body: JSON.stringify(currentPayload),
      signal,
    })

    logCopilotRateLimits(response.headers)

    if (!response.ok) {
      const error = await getHttpResponsesError(response)
      const invalidEncryptedContent = getInvalidEncryptedContentFromError(error)
      if (
        invalidEncryptedContent
        && !recoveredEncryptedSelectors.has(invalidEncryptedContent)
        && recoveredEncryptedSelectors.size < 8
      ) {
        const recovery = recoverInvalidEncryptedInputWithDetails(
          currentPayload,
          invalidEncryptedContent,
        )
        if (recovery) {
          recoveredEncryptedSelectors.add(invalidEncryptedContent)
          currentPayload = recovery.payload
          consola.warn(
            `Retrying HTTP Responses request after replacing encrypted input item ${recoveredEncryptedSelectors.size} rejected by Copilot`,
          )
          continue
        }
      }

      consola.error("Failed to create responses", response)
      throw new HTTPError("Failed to create responses", response)
    }

    if (currentPayload.stream) {
      return events(response)
    }

    return (await response.json()) as ResponsesResult
  }
}

const getHttpResponsesError = async (
  response: Response,
): Promise<{ code: string | null; message: string } | null> => {
  try {
    const body = (await response.clone().json()) as {
      error?: { code?: unknown; message?: unknown }
    }
    if (typeof body.error?.message !== "string") {
      return null
    }
    return {
      code: typeof body.error.code === "string" ? body.error.code : null,
      message: body.error.message,
    }
  } catch {
    return null
  }
}

type ResponsesWebSocketPayload = ResponsesPayload & {
  type: "response.create"
  initiator: "agent" | "user"
}

type ResponsesWebSocketRequest =
  PooledWebSocketRequest<ResponsesWebSocketPayload> & {
    durableSessionKey?: string
    httpHeaders: Record<string, string>
  }

export const prepareResponsesWebSocketRequest = (
  payload: ResponsesPayload,
  preparedHeaders: Record<string, string>,
  options: {
    requestId: string
    connectionId?: string
    signal?: AbortSignal
    sessionId?: string
    subagentMarker?: SubagentMarker | null
  },
): ResponsesWebSocketRequest => {
  const initiator = getResponsesWebSocketInitiator(preparedHeaders)
  const durableSessionKey = buildResponsesDurableSessionKey(options)

  return {
    ...(options.connectionId ? { bindingKey: options.connectionId } : {}),
    ...(durableSessionKey ?
      { durableSessionKey, serializationKey: durableSessionKey }
    : {}),
    headers: copilotWebSocketHeaders(preparedHeaders),
    httpHeaders: preparedHeaders,
    poolKey: buildResponsesWebSocketPoolKey(payload, options),
    payload: buildResponsesWebSocketPayload(payload, initiator),
    signal: options.signal,
    url: buildResponsesWebSocketUrl(copilotBaseUrl(state)),
  }
}

const buildResponsesDurableSessionKey = ({
  sessionId,
  subagentMarker,
}: {
  sessionId?: string
  subagentMarker?: SubagentMarker | null
}): string | undefined => {
  if (!sessionId) {
    return undefined
  }

  const subagentKey =
    subagentMarker ?
      [
        subagentMarker.session_id,
        subagentMarker.agent_id,
        subagentMarker.agent_type,
      ].join(":")
    : "main"
  return [sessionId, subagentKey].map(encodePoolKeyPart).join("|")
}

const createResponsesPromptCacheKey = (durableSessionKey: string): string =>
  `copilot-api:${createHash("sha256")
    .update(durableSessionKey)
    .digest("hex")
    .slice(0, 32)}`

export const buildResponsesWebSocketPoolKey = (
  payload: ResponsesPayload,
  {
    connectionId,
    requestId,
    sessionId,
    subagentMarker,
  }: {
    requestId: string
    connectionId?: string
    sessionId?: string
    subagentMarker?: SubagentMarker | null
  },
): string => {
  const tokenFingerprint =
    state.copilotToken ?
      createHash("sha256").update(state.copilotToken).digest("hex").slice(0, 16)
    : "missing-token"
  const subagentKey =
    subagentMarker ?
      [
        subagentMarker.session_id,
        subagentMarker.agent_id,
        subagentMarker.agent_type,
      ].join(":")
    : "main"

  return [
    tokenFingerprint,
    payload.model,
    connectionId ?? sessionId ?? requestId,
    subagentKey,
  ]
    .map(encodePoolKeyPart)
    .join("|")
}

export const closeResponsesWebSocketBinding = (connectionId: string): void => {
  closePooledWebSocketBinding(connectionId)
}

export const getResponsesWebSocketInitiator = (
  preparedHeaders: Record<string, string>,
): "agent" | "user" => {
  const initiator = getHeaderValue(preparedHeaders, "x-initiator")
  return initiator?.toLowerCase() === "agent" ? "agent" : "user"
}

const createPooledResponsesWebSocketStream = (
  request: ResponsesWebSocketRequest,
  keepAlive: boolean,
): ResponsesStream =>
  createResponsesSafeStream(
    createRecoverableResponsesWebSocketStream(request, keepAlive),
  )

const createRawResponsesWebSocketStream = (
  request: ResponsesWebSocketRequest,
  keepAlive: boolean,
): AsyncIterable<ResponsesStreamChunk> =>
  createPooledWebSocketStream(request, {
    createChunk: createResponsesWebSocketStreamChunk,
    discardTerminalChunk: (chunk) =>
      Boolean(getResponsesStreamError(chunk.data)),
    isTerminalChunk: isTerminalResponsesStreamChunk,
    openErrorMessage: "Failed to create responses websocket",
    streamErrorMessage: "Responses websocket stream error",
    terminalChunkMissingMessage:
      "Responses websocket ended without a terminal response",
    idleTimeoutMs: keepAlive ? null : undefined,
    preparePayload: async (payload, context) => {
      const compacted = limitResponsesWebSocketPayload(payload)
      const prepared =
        request.durableSessionKey ?
          await prepareResponsesPayloadForGeneration(
            request.durableSessionKey,
            context.generationId,
            compacted,
          )
        : compacted
      stripUnsupportedEncryptedInputContent(prepared)
      return limitResponsesWebSocketPayload(prepared)
    },
    onTerminalChunk: async (chunk, payload, context) => {
      if (!request.durableSessionKey) {
        return
      }
      const event = parseResponsesStreamEvent(chunk.data)
      if (!event) {
        return
      }
      await recordResponsesGenerationResult(
        request.durableSessionKey,
        context.generationId,
        payload,
        event,
      )
    },
  })

const DEFAULT_RESPONSES_WEBSOCKET_PAYLOAD_TARGET_BYTES = 25 * 1024 * 1024
const DEFAULT_RESPONSES_WEBSOCKET_PAYLOAD_TRIGGER_BYTES = 30 * 1024 * 1024
const RESPONSES_PROMPT_TOKEN_RECOVERY_TARGET = 830_000

export const limitResponsesWebSocketPayload = <
  TPayload extends ResponsesPayload,
>(
  payload: TPayload,
  targetBytes = DEFAULT_RESPONSES_WEBSOCKET_PAYLOAD_TARGET_BYTES,
  triggerBytes = DEFAULT_RESPONSES_WEBSOCKET_PAYLOAD_TRIGGER_BYTES,
): TPayload => {
  const originalBytes = Buffer.byteLength(JSON.stringify(payload))
  if (originalBytes <= triggerBytes || !Array.isArray(payload.input)) {
    return payload
  }

  const latestUserIndex = payload.input.findLastIndex(
    (item) => isRecord(item) && item.role === "user",
  )
  const toolGroups = collectHistoricalToolGroups(payload.input, latestUserIndex)
  const omittedIndices = new Set<number>()
  let prepared = payload
  let preparedBytes = originalBytes
  let estimatedBytes = originalBytes
  let omittedGroupCount = 0
  let omittedItemCount = 0
  let nextGroupIndex = 0

  while (
    estimatedBytes > targetBytes - 256
    && nextGroupIndex < toolGroups.length
  ) {
    const group = toolGroups[nextGroupIndex]
    if (!group) break
    for (const index of group.indices) {
      omittedIndices.add(index)
    }
    estimatedBytes -= group.bytes
    omittedGroupCount += 1
    omittedItemCount += group.indices.length
    nextGroupIndex += 1
  }

  if (omittedIndices.size > 0) {
    prepared = buildPayloadWithoutHistoricalTools(
      payload,
      omittedIndices,
      omittedGroupCount,
      omittedItemCount,
      latestUserIndex,
      targetBytes,
    )
    preparedBytes = Buffer.byteLength(JSON.stringify(prepared))
  }

  while (preparedBytes > targetBytes && nextGroupIndex < toolGroups.length) {
    const group = toolGroups[nextGroupIndex]
    if (!group) break
    for (const index of group.indices) {
      omittedIndices.add(index)
    }
    omittedGroupCount += 1
    omittedItemCount += group.indices.length
    nextGroupIndex += 1
    prepared = buildPayloadWithoutHistoricalTools(
      payload,
      omittedIndices,
      omittedGroupCount,
      omittedItemCount,
      latestUserIndex,
      targetBytes,
    )
    preparedBytes = Buffer.byteLength(JSON.stringify(prepared))
  }

  if (preparedBytes > targetBytes) {
    throw new Error(
      `Responses websocket payload remains too large after removing all completed historical tool groups: ${preparedBytes} bytes (target ${targetBytes})`,
    )
  }

  consola.warn(
    `Compacted oversized Responses websocket payload from ${originalBytes} to ${preparedBytes} bytes; omitted ${omittedGroupCount} oldest completed historical tool group(s) containing ${omittedItemCount} item(s)`,
  )
  return prepared
}

interface HistoricalToolGroup {
  bytes: number
  firstIndex: number
  indices: Array<number>
}

const collectHistoricalToolGroups = (
  input: Array<ResponseInputItem>,
  latestUserIndex: number,
): Array<HistoricalToolGroup> => {
  if (latestUserIndex <= 0) {
    return []
  }

  const groups = new Map<
    string,
    HistoricalToolGroup & {
      hasCall: boolean
      hasOutput: boolean
      inProgress: boolean
      lastIndex: number
    }
  >()
  for (const [index, item] of input.entries()) {
    if (!isRecord(item) || !isToolHistoryItem(item)) {
      continue
    }
    const key =
      typeof item.call_id === "string" ? `call:${item.call_id}`
      : typeof item.id === "string" ? `id:${item.id}`
      : `item:${index}`
    const group = groups.get(key) ?? {
      bytes: 0,
      firstIndex: index,
      hasCall: false,
      hasOutput: false,
      inProgress: false,
      indices: [],
      lastIndex: index,
    }
    const serializedItem = JSON.stringify(item)
    group.bytes += Buffer.byteLength(serializedItem) + 1
    group.indices.push(index)
    group.lastIndex = index
    group.inProgress ||= item.status === "in_progress"
    group.hasOutput ||= item.type.endsWith("_output")
    group.hasCall ||= item.type.endsWith("_call")
    groups.set(key, group)
  }

  return [...groups.values()]
    .filter(
      (group) =>
        group.hasCall
        && group.hasOutput
        && !group.inProgress
        && group.lastIndex < latestUserIndex,
    )
    .sort((left, right) => left.firstIndex - right.firstIndex)
    .map(({ bytes, firstIndex, indices }) => ({
      bytes,
      firstIndex,
      indices,
    }))
}

const isToolHistoryItem = (
  item: Record<string, unknown>,
): item is Record<string, unknown> & { type: string } =>
  typeof item.type === "string"
  && (item.type.endsWith("_call") || item.type.endsWith("_output"))

const buildPayloadWithoutHistoricalTools = <TPayload extends ResponsesPayload>(
  payload: TPayload,
  omittedIndices: Set<number>,
  omittedGroupCount: number,
  omittedItemCount: number,
  latestUserIndex: number,
  targetBytes: number,
): TPayload => {
  const input = payload.input as Array<ResponseInputItem>
  const preparedInput = input.filter((_, index) => !omittedIndices.has(index))
  const noticeIndex = preparedInput.findIndex(
    (_, index) => index >= latestUserIndex - omittedIndices.size,
  )
  const notice: ResponseInputMessage = {
    content: `[Gateway removed ${omittedGroupCount} oldest completed historical tool group(s), containing ${omittedItemCount} item(s), to reduce this request to the ${(targetBytes / 1024 / 1024).toFixed(2)} MiB transport target. Newer tools and all conversation messages are preserved.]`,
    role: "developer",
    type: "message",
  }
  preparedInput.splice(
    noticeIndex >= 0 ? noticeIndex : preparedInput.length,
    0,
    notice,
  )
  return { ...payload, input: preparedInput }
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  Boolean(value) && typeof value === "object"

const createRecoverableResponsesWebSocketStream = async function* (
  request: ResponsesWebSocketRequest,
  keepAlive: boolean,
): AsyncIterable<ResponsesStreamChunk> {
  let currentRequest = request
  const recoveredSelectors = new Set<string>()
  let transientErrorRetries = 0
  const recoveredMissingToolCalls = new Set<string>()
  let promptTokenRetries = 0
  let previousResponseIdRetries = 0
  let usedHttpFallback = false

  while (true) {
    let retryPayload: ResponsesWebSocketPayload | null = null

    for await (const chunk of createRawResponsesWebSocketStream(
      currentRequest,
      keepAlive,
    )) {
      const invalidEncryptedContent = getInvalidEncryptedContent(chunk.data)
      if (!invalidEncryptedContent) {
        const streamError = getResponsesStreamError(chunk.data)
        const missingToolCallId = getMissingToolCallId(streamError)
        if (
          streamError
          && (isStalePreviousResponseIdError(streamError)
            || (missingToolCallId !== null
              && typeof currentRequest.payload.previous_response_id
                === "string"))
          && previousResponseIdRetries < 1
          && request.durableSessionKey
        ) {
          const recovered = await recoverStaleResponsesPreviousId(
            request.durableSessionKey,
            currentRequest.payload,
          )
          if (recovered) {
            previousResponseIdRetries += 1
            retryPayload = recovered
            consola.warn(
              "Retrying Responses request after rebuilding a stale previous_response_id",
            )
            break
          }
        }
        if (
          missingToolCallId
          && !recoveredMissingToolCalls.has(missingToolCallId)
        ) {
          const recovered = recoverMissingToolCallOutput(
            currentRequest.payload,
            missingToolCallId,
          )
          if (recovered) {
            recoveredMissingToolCalls.add(missingToolCallId)
            retryPayload = recovered
            consola.warn(
              `Retrying Responses request after removing orphaned tool output ${missingToolCallId}`,
            )
            break
          }
        }
        const promptTokenLimit = getPromptTokenLimit(streamError)
        if (promptTokenLimit && promptTokenRetries < 2) {
          const recovered = recoverPromptTokenLimit(
            currentRequest.payload,
            promptTokenLimit,
          )
          if (recovered) {
            promptTokenRetries += 1
            retryPayload = recovered
            consola.warn(
              `Retrying Responses request after reducing ${promptTokenLimit.promptTokens} prompt tokens below the ${promptTokenLimit.limitTokens} token limit (${promptTokenRetries}/2)`,
            )
            break
          }
        }
        if (streamError) {
          const isTransient =
            isRetryableResponsesStreamErrorCode(streamError.code)
            || isWebSocketLifetimeError(streamError)
          if (isTransient && transientErrorRetries < 2) {
            transientErrorRetries += 1
            retryPayload = currentRequest.payload
            consola.warn(
              `Retrying Responses request after transient Copilot error ${streamError.code} (${transientErrorRetries}/2)`,
            )
            break
          }
          if (isTransient && !usedHttpFallback) {
            usedHttpFallback = true
            consola.warn(
              `Falling back to HTTP Responses stream after repeated Copilot websocket error ${streamError.code}`,
            )
            yield* createHttpFallbackResponsesStream(
              request,
              currentRequest.payload,
            )
            return
          }
        }

        yield chunk
        continue
      }

      if (recoveredSelectors.has(invalidEncryptedContent)) {
        yield chunk
        return
      }

      const recovery = recoverInvalidEncryptedInputWithDetails(
        currentRequest.payload,
        invalidEncryptedContent,
      )
      if (!recovery) {
        yield chunk
        return
      }
      retryPayload = recovery.payload
      if (request.durableSessionKey) {
        await recordRejectedResponsesEncryptedItems(
          request.durableSessionKey,
          recovery.encryptedContents,
        )
      }

      recoveredSelectors.add(invalidEncryptedContent)
      consola.warn(
        `Retrying Responses request after replacing encrypted input item ${recoveredSelectors.size} rejected by Copilot`,
      )
      break
    }

    if (!retryPayload) {
      return
    }

    currentRequest = { ...currentRequest, payload: retryPayload }
  }
}

interface PromptTokenLimit {
  limitTokens: number
  promptTokens: number
}

const getPromptTokenLimit = (
  error: { code: string | null; message: string } | null,
): PromptTokenLimit | null => {
  if (
    !error
    || (error.code !== "bad_request"
      && error.code !== "invalid_request_body"
      && error.code !== "model_max_prompt_tokens_exceeded")
  ) {
    return null
  }

  const match = /prompt token count of (\d+) exceeds the limit of (\d+)/u.exec(
    error.message,
  )
  if (!match?.[1] || !match[2]) {
    return null
  }

  return {
    limitTokens: Number(match[2]),
    promptTokens: Number(match[1]),
  }
}

const recoverPromptTokenLimit = <TPayload extends ResponsesPayload>(
  payload: TPayload,
  tokenLimit: PromptTokenLimit,
): TPayload | null => {
  if (
    !Array.isArray(payload.input)
    || tokenLimit.promptTokens <= tokenLimit.limitTokens
  ) {
    return null
  }

  const latestUserIndex = payload.input.findLastIndex(
    (item) => isRecord(item) && item.role === "user",
  )
  if (
    collectHistoricalToolGroups(payload.input, latestUserIndex).length === 0
  ) {
    return null
  }

  const originalBytes = Buffer.byteLength(JSON.stringify(payload))
  const targetTokens = Math.min(
    RESPONSES_PROMPT_TOKEN_RECOVERY_TARGET,
    Math.floor(tokenLimit.limitTokens * 0.95),
  )
  const targetBytes = Math.max(
    1,
    Math.floor(originalBytes * (targetTokens / tokenLimit.promptTokens)),
  )

  return limitResponsesWebSocketPayload(payload, targetBytes, 0)
}

const isRetryableResponsesStreamErrorCode = (
  code: string | null | undefined,
): boolean =>
  code === "internal_error"
  || code === "service_unavailable"
  || code === "session_expired"

const isWebSocketLifetimeError = (error: {
  code: string | null
  message: string
}): boolean =>
  error.message.includes(
    "Responses websocket connection limit reached (60 minutes)",
  )

const getMissingToolCallId = (
  error: { code: string | null; message: string } | null,
): string | null => {
  if (
    !error
    || (error.code !== "bad_request" && error.code !== "invalid_request_body")
  ) {
    return null
  }

  return (
    /No tool call found for .* tool call output with call_id ([^.]+)\./u.exec(
      error.message,
    )?.[1] ?? null
  )
}

const recoverMissingToolCallOutput = <TPayload extends ResponsesPayload>(
  payload: TPayload,
  callId: string,
): TPayload | null => {
  if (!Array.isArray(payload.input) || payload.previous_response_id) {
    return null
  }

  const matchingCallExists = payload.input.some(
    (item) =>
      isRecord(item)
      && item.call_id === callId
      && typeof item.type === "string"
      && item.type.endsWith("_call"),
  )
  if (matchingCallExists) {
    return null
  }

  const input = payload.input.filter(
    (item) =>
      !(
        isRecord(item)
        && item.call_id === callId
        && typeof item.type === "string"
        && item.type.endsWith("_output")
      ),
  )
  if (input.length === payload.input.length) {
    return null
  }
  if (
    !input.some(
      (item) =>
        !isRecord(item)
        || typeof item.type !== "string"
        || (!item.type.endsWith("_call") && !item.type.endsWith("_output")),
    )
  ) {
    return null
  }

  return { ...payload, input }
}

const isStalePreviousResponseIdError = (error: {
  code: string | null
  message: string
}): boolean =>
  error.code === "bad_request"
  && error.message.includes(
    "previous_response_id is not the most recent response in this session",
  )

const getInvalidEncryptedContent = (
  data: string | undefined,
): string | null => {
  const error = getResponsesStreamError(data)
  return getInvalidEncryptedContentFromError(error)
}

const getInvalidEncryptedContentFromError = (
  error: { code: string | null; message: string } | null,
): string | null => {
  if (error?.code !== "bad_request" && error?.code !== "invalid_request_body") {
    return null
  }

  try {
    if (
      error.message
      === "Encrypted function output content could not be decrypted or decoded."
    ) {
      return INVALID_ALL_ENCRYPTED_CONTENT
    }

    const idMatch =
      /^The encrypted content for item ([^ ]+) could not be verified\. Reason:/u.exec(
        error.message,
      )
    if (idMatch?.[1]) {
      return `id:${idMatch[1]}`
    }

    const contentMatch =
      /^The encrypted content (.+) could not be verified\. Reason:/u.exec(
        error.message,
      )
    return contentMatch?.[1] ?? null
  } catch {
    return null
  }
}

const createHttpFallbackResponsesStream = async function* (
  request: ResponsesWebSocketRequest,
  websocketPayload: ResponsesWebSocketPayload,
): AsyncIterable<ResponsesStreamChunk> {
  const generationId = randomUUID()
  const preparedPayload =
    request.durableSessionKey ?
      await prepareResponsesPayloadForGeneration(
        request.durableSessionKey,
        generationId,
        websocketPayload,
      )
    : websocketPayload
  const httpPayload: ResponsesPayload = { ...preparedPayload, stream: true }
  stripUnsupportedEncryptedInputContent(httpPayload)
  delete httpPayload.type
  delete httpPayload.initiator

  const response = await createHttpResponses(
    httpPayload,
    request.httpHeaders,
    request.signal,
  )
  if (!isAsyncIterableResponseStream(response)) {
    throw new Error("HTTP Responses fallback returned a non-streaming response")
  }

  for await (const chunk of response) {
    if (request.durableSessionKey && isTerminalResponsesStreamChunk(chunk)) {
      const event = parseResponsesStreamEvent(chunk.data)
      if (event) {
        await recordResponsesGenerationResult(
          request.durableSessionKey,
          generationId,
          httpPayload,
          event,
        )
      }
    }
    yield chunk
  }
}

const isAsyncIterableResponseStream = (
  value: CreateResponsesReturn,
): value is ResponsesStream =>
  typeof (value as ResponsesStream)[Symbol.asyncIterator] === "function"

const getResponsesStreamError = (
  data: string | undefined,
): { code: string | null; message: string } | null => {
  if (!data) {
    return null
  }
  try {
    const event = JSON.parse(data) as {
      error?: { code?: unknown; message?: unknown }
      response?: {
        error?: { code?: unknown; message?: unknown }
      }
      type?: unknown
    }
    const error =
      event.type === "error" ? event.error
      : (
        event.type === "response.failed" || event.type === "response.incomplete"
      ) ?
        event.response?.error
      : undefined
    if (typeof error?.message !== "string") {
      return null
    }
    return {
      code: typeof error.code === "string" ? error.code : null,
      message: error.message,
    }
  } catch {
    return null
  }
}

export const recoverInvalidEncryptedInput = <TPayload extends ResponsesPayload>(
  payload: TPayload,
  encryptedContent: string,
): TPayload | null =>
  recoverInvalidEncryptedInputWithDetails(payload, encryptedContent)?.payload
  ?? null

const recoverInvalidEncryptedInputWithDetails = <
  TPayload extends ResponsesPayload,
>(
  payload: TPayload,
  encryptedContent: string,
): { encryptedContents: Array<string>; payload: TPayload } | null => {
  if (!Array.isArray(payload.input)) {
    return null
  }

  const encryptedItems = payload.input.filter((item) => {
    if (!item || typeof item !== "object") {
      return false
    }
    const value = (item as Record<string, unknown>).encrypted_content
    return typeof value === "string" && value.length > 0
  })
  const exactMatches = encryptedItems.filter((item) =>
    encryptedContent.startsWith("id:") ?
      (item as Record<string, unknown>).id === encryptedContent.slice(3)
    : (item as Record<string, unknown>).encrypted_content === encryptedContent,
  )
  const redactedParts = encryptedContent.split("...")
  const redactedMatches =
    redactedParts.length === 2 ?
      encryptedItems.filter((item) => {
        const value = (item as Record<string, unknown>).encrypted_content
        return (
          typeof value === "string"
          && value.startsWith(redactedParts[0] ?? "")
          && value.endsWith(redactedParts[1] ?? "")
        )
      })
    : []
  const matchedTarget =
    exactMatches.length === 1 ? exactMatches[0]
    : redactedMatches.length === 1 ? redactedMatches[0]
    : encryptedContent.includes("...") && encryptedItems.length === 1 ?
      encryptedItems[0]
    : undefined
  const replaceAllEncrypted = encryptedContent === INVALID_ALL_ENCRYPTED_CONTENT
  const targets =
    replaceAllEncrypted ? new Set(encryptedItems)
    : matchedTarget ? new Set([matchedTarget])
    : encryptedContent.includes("...") && redactedMatches.length === 0 ?
      new Set(encryptedItems)
    : null
  if (!targets) {
    return null
  }

  let nestedReplacementCount = 0
  let replacementCount = 0
  let unavailableNoticeAdded = false
  const input = payload.input.flatMap((item): Array<ResponseInputItem> => {
    if (!targets.has(item)) {
      if (replaceAllEncrypted) {
        const sanitized = removeNestedEncryptedContent(item)
        nestedReplacementCount += sanitized.removedCount
        return [sanitized.item]
      }
      return [item]
    }

    const candidate = item as Record<string, unknown>
    replacementCount += 1
    const summary =
      Array.isArray(candidate.summary) ?
        candidate.summary.flatMap((part) => {
          if (!part || typeof part !== "object") {
            return []
          }
          const text = (part as { text?: unknown }).text
          return typeof text === "string" && text ? [text] : []
        })
      : []

    if (summary.length > 0) {
      return [
        {
          content: summary.map((text) => ({ text, type: "output_text" })),
          phase: "commentary",
          role: "assistant",
          type: "message",
        },
      ]
    }

    if (unavailableNoticeAdded) {
      return []
    }

    unavailableNoticeAdded = true
    return [createUnavailableEncryptedContextNotice()]
  })

  if (
    replacementCount !== targets.size
    || (replacementCount === 0 && nestedReplacementCount === 0)
  ) {
    return null
  }

  return {
    encryptedContents: [...targets].flatMap((item) => {
      const value = (item as Record<string, unknown>).encrypted_content
      return typeof value === "string" ? [value] : []
    }),
    payload: { ...payload, input },
  }
}

const removeNestedEncryptedContent = (
  item: ResponseInputItem,
): { item: ResponseInputItem; removedCount: number } => {
  const sanitized = sanitizeNestedEncryptedValue(item, 0)
  return {
    item: sanitized.value as ResponseInputItem,
    removedCount: sanitized.removedCount,
  }
}

const stripUnsupportedEncryptedInputContent = (
  payload: ResponsesPayload,
): number => {
  if (!Array.isArray(payload.input)) {
    return 0
  }
  let removedCount = 0
  payload.input = payload.input.flatMap((item) => {
    if (!isRecord(item)) {
      return [item]
    }
    if (item.type === "reasoning" || item.type === "compaction") {
      return [item]
    }
    if (item.type === "encrypted_content") {
      removedCount += countEncryptedContentKeys(item)
      return []
    }
    const sanitized = stripEncryptedContentKeys(item)
    removedCount += sanitized.removedCount
    return [sanitized.value as ResponseInputItem]
  })
  return removedCount
}

const stripEncryptedContentKeys = (
  value: unknown,
): { removedCount: number; value: unknown } => {
  if (Array.isArray(value)) {
    let removedCount = 0
    const result = value.flatMap((entry) => {
      if (isEncryptedContentBlock(entry)) {
        removedCount += countEncryptedContentKeys(entry)
        return []
      }
      const sanitized = stripEncryptedContentKeys(entry)
      removedCount += sanitized.removedCount
      return [sanitized.value]
    })
    return { removedCount, value: result }
  }
  if (!isRecord(value)) {
    return { removedCount: 0, value }
  }
  let removedCount = 0
  const result: Record<string, unknown> = {}
  for (const [key, entry] of Object.entries(value)) {
    if (key === "encrypted_content") {
      removedCount += 1
      continue
    }
    const sanitized = stripEncryptedContentKeys(entry)
    removedCount += sanitized.removedCount
    result[key] = sanitized.value
  }
  return { removedCount, value: result }
}

const isEncryptedContentBlock = (
  value: unknown,
): value is Record<string, unknown> =>
  isRecord(value) && value.type === "encrypted_content"

const countEncryptedContentKeys = (value: unknown): number => {
  if (Array.isArray(value)) {
    let count = 0
    const entries: unknown[] = value
    for (const entry of entries) {
      count += countEncryptedContentKeys(entry)
    }
    return count
  }
  if (!isRecord(value)) {
    return 0
  }
  return Object.entries(value).reduce(
    (count, [key, entry]) =>
      count
      + (key === "encrypted_content" ? 1 : 0)
      + countEncryptedContentKeys(entry),
    0,
  )
}

const sanitizeNestedEncryptedValue = (
  value: unknown,
  depth: number,
): { omitted: boolean; removedCount: number; value: unknown } => {
  if (depth > 0 && isEncryptedContentObject(value)) {
    return { omitted: true, removedCount: 1, value: undefined }
  }
  if (Array.isArray(value)) {
    const result: Array<unknown> = []
    let removedCount = 0
    for (const entry of value) {
      const sanitized = sanitizeNestedEncryptedValue(entry, depth + 1)
      removedCount += sanitized.removedCount
      if (!sanitized.omitted) {
        result.push(sanitized.value)
      }
    }
    return { omitted: false, removedCount, value: result }
  }
  if (!isRecord(value)) {
    return { omitted: false, removedCount: 0, value }
  }

  const result: Record<string, unknown> = {}
  let removedCount = 0
  for (const [key, entry] of Object.entries(value)) {
    const sanitized = sanitizeNestedEncryptedValue(entry, depth + 1)
    removedCount += sanitized.removedCount
    if (!sanitized.omitted) {
      result[key] = sanitized.value
    }
  }
  return { omitted: false, removedCount, value: result }
}

const isEncryptedContentObject = (
  value: unknown,
): value is Record<string, unknown> & { encrypted_content: string } =>
  isRecord(value)
  && typeof value.encrypted_content === "string"
  && value.encrypted_content.length > 0

const createUnavailableEncryptedContextNotice = (): ResponseInputMessage => ({
  content:
    "Earlier compacted context is unavailable because its encrypted state belonged to a closed upstream connection. Continue from the remaining plaintext conversation and ask for missing details if needed.",
  role: "developer",
  type: "message",
})

const INVALID_ALL_ENCRYPTED_CONTENT = "gateway:all-encrypted-input"

const createResponsesSafeStream = async function* (
  source: AsyncIterable<ResponsesStreamChunk>,
): AsyncGenerator<ResponsesStreamChunk, void, unknown> {
  try {
    yield* source
  } catch (error) {
    yield createResponsesErrorServerSentEventChunk(getErrorMessage(error))
  }
}

export const buildResponsesWebSocketPayload = (
  payload: ResponsesPayload,
  initiator: "agent" | "user",
): ResponsesWebSocketPayload => {
  const websocketPayload: ResponsesWebSocketPayload = {
    ...payload,
    type: "response.create",
    initiator,
  }

  delete websocketPayload.stream
  delete websocketPayload["background"]
  delete websocketPayload.service_tier

  return websocketPayload
}

export const buildResponsesWebSocketUrl = (baseUrl: string): string => {
  return createWebSocketUrl(`${baseUrl.replace(/\/+$/u, "")}/responses`)
}

const getHeaderValue = (
  headers: Record<string, string>,
  headerName: string,
): string | undefined => {
  const normalizedHeaderName = headerName.toLowerCase()
  const match = Object.entries(headers).find(
    ([key]) => key.toLowerCase() === normalizedHeaderName,
  )

  return match?.[1]
}

const encodePoolKeyPart = (value: string): string => encodeURIComponent(value)

const createResponsesWebSocketStreamChunk = (
  data: string,
): { data?: string; event?: string; id?: string } => {
  if (data === "[DONE]") {
    return { data }
  }

  try {
    const parsed = JSON.parse(data) as {
      copilot_quota_snapshots?: Record<string, CopilotQuotaSnapshot>
      id?: unknown
      type?: unknown
      error?: {
        code: string | null
        message: string
      }
      code?: string | null
      message?: string
    }
    if (parsed.type === "response.completed") {
      logCopilotQuotaSnapshots(parsed.copilot_quota_snapshots)
    }
    if (parsed.type === "error" && parsed.error) {
      consola.warn("Copilot responses websocket stream error:", parsed.error)
      parsed.code = parsed.error.code
      parsed.message = parsed.error.message
    }
    return {
      event: typeof parsed.type === "string" ? parsed.type : undefined,
      data: JSON.stringify(parsed),
      id: typeof parsed.id === "string" ? parsed.id : undefined,
    }
  } catch {
    return { data }
  }
}

const isTerminalResponsesStreamChunk = (chunk: { data?: string }): boolean => {
  if (!chunk.data || chunk.data === "[DONE]") {
    return false
  }

  try {
    const parsed = JSON.parse(chunk.data) as { type?: unknown }
    return (
      parsed.type === "response.completed"
      || parsed.type === "response.failed"
      || parsed.type === "response.incomplete"
      || parsed.type === "error"
    )
  } catch {
    return false
  }
}

const parseResponsesStreamEvent = (
  data: string | undefined,
): ResponseStreamEvent | null => {
  if (!data || data === "[DONE]") {
    return null
  }
  try {
    return JSON.parse(data) as ResponseStreamEvent
  } catch {
    return null
  }
}

const createResponsesErrorServerSentEventChunk = (
  message: string,
): ResponsesStreamChunk => {
  const errorEvent: ResponseErrorEvent = {
    code: null,
    message,
    param: null,
    sequence_number: 0,
    type: "error",
  }

  return {
    event: errorEvent.type,
    data: JSON.stringify(errorEvent),
  }
}

const getErrorMessage = (error: unknown): string => {
  if (error instanceof Error && error.message) {
    return error.message
  }

  return String(error)
}
