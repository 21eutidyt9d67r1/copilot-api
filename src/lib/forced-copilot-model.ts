export const FORCED_COPILOT_MODEL = "gpt-6-astra"

const supportedReasoningEfforts = [
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
] as const

type ForcedCopilotReasoningEffort = (typeof supportedReasoningEfforts)[number]

const configuredReasoningEffort = process.env.COPILOT_REASONING_EFFORT

export const FORCED_COPILOT_REASONING_EFFORT: ForcedCopilotReasoningEffort =
  (
    supportedReasoningEfforts.includes(
      configuredReasoningEffort as ForcedCopilotReasoningEffort,
    )
  ) ?
    (configuredReasoningEffort as ForcedCopilotReasoningEffort)
  : "medium"
