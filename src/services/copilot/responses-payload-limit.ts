import consola from "consola"

import type {
  ResponseInputItem,
  ResponseInputMessage,
  ResponsesPayload,
} from "~/lib/types/responses"

export const limitResponsesWebSocketPayload = <T extends ResponsesPayload>(
  payload: T,
  targetBytes = 25 * 1024 * 1024,
  triggerBytes = 30 * 1024 * 1024,
): T => {
  const originalBytes = Buffer.byteLength(JSON.stringify(payload))
  if (originalBytes <= triggerBytes || !Array.isArray(payload.input)) {
    return payload
  }

  const latestUserIndex = payload.input.findLastIndex(
    (item) => isRecord(item) && item.role === "user",
  )
  const groups = collectHistoricalToolGroups(payload.input, latestUserIndex)
  const omittedIndices = new Set<number>()
  let prepared = payload
  let estimatedBytes = originalBytes
  let preparedBytes = originalBytes
  let omittedGroupCount = 0
  let omittedItemCount = 0
  let nextGroupIndex = 0

  const omitNextGroup = (): void => {
    const group = groups[nextGroupIndex]
    for (const index of group.indices) omittedIndices.add(index)
    estimatedBytes -= group.bytes
    omittedGroupCount += 1
    omittedItemCount += group.indices.length
    nextGroupIndex += 1
  }
  const rebuild = (): void => {
    const input = payload.input as Array<ResponseInputItem>
    const preparedInput = input.filter((_, index) => !omittedIndices.has(index))
    const notice: ResponseInputMessage = {
      content: `[Gateway removed ${omittedGroupCount} oldest completed historical tool group(s), containing ${omittedItemCount} item(s), to reduce this request to the ${(targetBytes / 1024 / 1024).toFixed(2)} MiB transport target. Newer tools and all conversation messages are preserved.]`,
      role: "developer",
      type: "message",
    }
    preparedInput.splice(latestUserIndex - omittedIndices.size, 0, notice)
    prepared = { ...payload, input: preparedInput }
    preparedBytes = Buffer.byteLength(JSON.stringify(prepared))
  }

  while (estimatedBytes > targetBytes - 256 && nextGroupIndex < groups.length) {
    omitNextGroup()
  }
  if (omittedIndices.size > 0) rebuild()
  while (preparedBytes > targetBytes && nextGroupIndex < groups.length) {
    omitNextGroup()
    rebuild()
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
    group.bytes += Buffer.byteLength(JSON.stringify(item)) + 1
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
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  Boolean(value) && typeof value === "object"
