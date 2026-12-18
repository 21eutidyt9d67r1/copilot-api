import consola from "consola"

import type {
  ResponseInputItem,
  ResponseInputMessage,
  ResponsesPayload,
} from "~/lib/types/responses"

export class ResponsesPayloadTooLargeError extends Error {}

export const limitResponsesPayload = <T extends ResponsesPayload>(
  payload: T,
  targetBytes = 25 * 1024 * 1024,
  triggerBytes = 30 * 1024 * 1024,
  options: { allowAboveTarget?: boolean } = {},
): T => {
  if (!Array.isArray(payload.input)) return payload
  // Keep the single native serialization for short, ordinary requests.
  if (payload.input.length < 64 && jsonBytes(payload) <= triggerBytes) {
    return payload
  }

  // Measure the envelope and each JSON array element once. Long histories
  // need not be materialized as one enormous temporary string.
  const input = payload.input
  const sizes = input.map(inputItemBytes)
  const originalBytes =
    jsonBytes({ ...payload, input: [] })
    + Math.max(0, input.length - 1)
    + sizes.reduce((total, bytes) => total + bytes, 0)
  if (originalBytes <= triggerBytes) return payload

  const latestUserIndex = payload.input.findLastIndex(
    (item) => isRecord(item) && item.role === "user",
  )
  const groups = collectHistoricalToolGroups(input, latestUserIndex, sizes)
  const messages = collectHistoricalMessages(input, latestUserIndex, sizes)
  const omittedIndices = new Set<number>()
  let preparedInput = input
  let estimatedBytes = originalBytes
  let preparedBytes = originalBytes
  let omittedGroupCount = 0
  let omittedItemCount = 0
  let omittedMessageCount = 0
  const truncatedOutputIndices = new Set<number>()
  let truncatedOutputBytes = 0
  let nextGroupIndex = 0
  let nextMessageIndex = 0

  const omitNextGroup = (): void => {
    const group = groups[nextGroupIndex]
    for (const index of group.indices) omittedIndices.add(index)
    estimatedBytes -= group.bytes
    omittedGroupCount += 1
    omittedItemCount += group.indices.length
    nextGroupIndex += 1
  }
  const omitNextMessage = (): void => {
    const message = messages[nextMessageIndex]
    omittedIndices.add(message.index)
    estimatedBytes -= message.bytes
    omittedMessageCount += 1
    nextMessageIndex += 1
  }
  let notice: ResponseInputMessage | undefined
  const updateNotice = (): void => {
    notice = {
      content: `[Gateway removed ${omittedGroupCount} oldest completed historical tool group(s), containing ${omittedItemCount} item(s), and ${omittedMessageCount} oldest historical conversation item(s) to reduce this request to the ${(targetBytes / 1024 / 1024).toFixed(2)} MiB transport target. System/developer instructions, the latest user message, and active tools are preserved.]`,
      role: "developer",
      type: "message",
    }
    // At least the latest user item remains. Removing an item also removes
    // one comma; inserting the notice adds one back.
    preparedBytes =
      estimatedBytes + Buffer.byteLength(JSON.stringify(notice)) + 1
  }

  while (estimatedBytes > targetBytes - 256 && nextGroupIndex < groups.length) {
    omitNextGroup()
  }
  if (omittedIndices.size > 0) updateNotice()
  while (preparedBytes > targetBytes && nextGroupIndex < groups.length) {
    omitNextGroup()
    updateNotice()
  }
  while (
    estimatedBytes > targetBytes - 256
    && nextMessageIndex < messages.length
  ) {
    omitNextMessage()
  }
  if (omittedMessageCount > 0) updateNotice()
  while (preparedBytes > targetBytes && nextMessageIndex < messages.length) {
    omitNextMessage()
    updateNotice()
  }
  const truncateToolOutputsTo = (maxOutputBytes: number): void => {
    if (preparedBytes <= targetBytes) return
    const candidates = preparedInput
      .flatMap((item, index) => {
        if (
          sizes[index] <= maxOutputBytes
          || omittedIndices.has(index)
          || !isRecord(item)
          || typeof item.type !== "string"
          || !item.type.endsWith("_output")
          || item.status === "in_progress"
          || !("output" in item)
        ) {
          return []
        }
        return [
          {
            bytes: sizes[index],
            index,
          },
        ]
      })
      .sort((left, right) => right.bytes - left.bytes)

    for (const candidate of candidates) {
      if (preparedBytes <= targetBytes) break
      const item = preparedInput[candidate.index]
      if (!isRecord(item)) continue
      const output = truncateToolOutput(item.output, maxOutputBytes)
      if (output === item.output) continue
      const replacement = {
        ...item,
        output,
      } as ResponseInputItem
      const replacementBytes = Buffer.byteLength(JSON.stringify(replacement))
      if (replacementBytes >= candidate.bytes) continue
      if (preparedInput === input) preparedInput = input.slice()
      preparedInput[candidate.index] = replacement
      sizes[candidate.index] = replacementBytes
      truncatedOutputIndices.add(candidate.index)
      truncatedOutputBytes += candidate.bytes - replacementBytes
      // The item stays in the same array slot, so commas, the notice, and
      // every other serialized byte are unchanged.
      preparedBytes -= candidate.bytes - replacementBytes
    }
  }
  truncateToolOutputsTo(64 * 1024)
  truncateToolOutputsTo(8 * 1024)
  if (preparedBytes > targetBytes) {
    const message = `Responses payload remains too large after removing completed historical tool groups and old conversation items: ${preparedBytes} bytes (target ${targetBytes})`
    if (!options.allowAboveTarget)
      throw new ResponsesPayloadTooLargeError(message)
    consola.warn(`${message}; sending remaining protected content`)
  }

  consola.warn(
    `Compacted oversized Responses payload from ${originalBytes} to ${preparedBytes} bytes; omitted ${omittedGroupCount} oldest completed historical tool group(s) containing ${omittedItemCount} item(s) and ${omittedMessageCount} oldest historical conversation item(s), and truncated ${truncatedOutputIndices.size} completed tool output(s) by ${truncatedOutputBytes} bytes`,
  )
  if (notice) {
    preparedInput = preparedInput.filter(
      (_, index) => !omittedIndices.has(index),
    )
    preparedInput.splice(
      Math.max(0, latestUserIndex - omittedIndices.size),
      0,
      notice,
    )
  }
  return preparedInput === input ? payload : (
      { ...payload, input: preparedInput }
    )
}

export const limitResponsesWebSocketPayload = limitResponsesPayload

interface HistoricalToolGroup {
  bytes: number
  firstIndex: number
  indices: Array<number>
}

const collectHistoricalToolGroups = (
  input: Array<ResponseInputItem>,
  latestUserIndex: number,
  sizes: Array<number>,
): Array<HistoricalToolGroup> => {
  if (latestUserIndex <= 0) return []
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
    if (
      !isRecord(item)
      || typeof item.type !== "string"
      || !(item.type.endsWith("_call") || item.type.endsWith("_output"))
    ) {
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
    group.bytes += sizes[index] + 1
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
        group.hasOutput
        && !group.inProgress
        && group.lastIndex < latestUserIndex,
    )
    .sort((left, right) => left.firstIndex - right.firstIndex)
}

interface HistoricalMessage {
  bytes: number
  index: number
}

const collectHistoricalMessages = (
  input: Array<ResponseInputItem>,
  latestUserIndex: number,
  sizes: Array<number>,
): Array<HistoricalMessage> =>
  input.flatMap((item, index) => {
    if (index >= latestUserIndex || !isRecord(item)) return []
    const removable =
      item.type === "agent_message"
      || item.type === "reasoning"
      || (item.type === "message"
        && (item.role === "user" || item.role === "assistant"))
    if (!removable) return []
    return [{ bytes: sizes[index] + 1, index }]
  })

const isRecord = (value: unknown): value is Record<string, unknown> =>
  Boolean(value) && typeof value === "object"

const jsonBytes = (value: unknown): number =>
  Buffer.byteLength(JSON.stringify(value))

const inputItemBytes = (item: ResponseInputItem): number => {
  // Long printable ASCII fields such as encrypted context need no escaping.
  // Leave quotes, backslashes, control characters and Unicode to JSON itself.
  if (isRecord(item)) {
    for (const key of ["encrypted_content", "content", "output"]) {
      const text = item[key]
      if (
        typeof text === "string"
        && text.length >= 1024
        && !/[^\x20-\x7e]|["\\]/u.test(text)
      ) {
        return jsonBytes({ ...item, [key]: "" }) + text.length
      }
    }
  }
  return jsonBytes(item)
}

const truncateToolOutput = (output: unknown, maxBytes: number): string => {
  const serialized =
    typeof output === "string" ? output : JSON.stringify(output)
  const source = Buffer.from(serialized)
  if (source.byteLength <= maxBytes) return serialized

  const omittedBytes = source.byteLength - maxBytes
  const marker = Buffer.from(
    `\n[Gateway truncated ${omittedBytes} bytes from this completed tool output.]\n`,
  )
  const contentBytes = Math.max(0, maxBytes - marker.byteLength)
  const headBytes = Math.ceil(contentBytes / 2)
  const tailBytes = Math.floor(contentBytes / 2)
  return Buffer.concat([
    source.subarray(0, headBytes),
    marker,
    source.subarray(source.byteLength - tailBytes),
  ]).toString("utf8")
}
