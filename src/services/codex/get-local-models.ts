import { readFile } from "node:fs/promises"
import { homedir } from "node:os"
import { join } from "node:path"

import type {
  CodexModel,
  CodexModelsResponse,
  CodexReasoningEffort,
} from "~/routes/models/codex-models-types"
import type { Model } from "~/services/copilot/get-models"

interface CachedCodexModels {
  models?: Array<CodexModel>
}

const FORCED_MODEL_ID = "gpt-6-astra"
const FORCED_CONTEXT_WINDOW = 917_894
const FORCED_AUTO_COMPACT_TOKEN_LIMIT = 750_000

export async function getLocalCodexModels(
  copilotModels: Array<Model>,
): Promise<CodexModelsResponse | null> {
  const codexHome = process.env.CODEX_HOME ?? join(homedir(), ".codex")

  try {
    const cache = JSON.parse(
      await readFile(join(codexHome, "models_cache.json"), "utf8"),
    ) as CachedCodexModels
    if (!Array.isArray(cache.models)) {
      return null
    }

    return {
      models: buildCopilotCodexModels(copilotModels, cache.models),
    }
  } catch {
    return null
  }
}

export function buildCopilotCodexModels(
  copilotModels: Array<Model>,
  cachedModels: Array<CodexModel>,
): Array<CodexModel> {
  const templates = addForcedModel(cachedModels)
  const fallbackTemplate =
    templates.find((model) => model.slug === FORCED_MODEL_ID)
    ?? templates.find((model) => model.slug === "gpt-5.6-terra")
    ?? templates.find((model) => model.slug === "gpt-5.6-luna")
  if (!fallbackTemplate) {
    return []
  }

  const templatesBySlug = new Map(templates.map((model) => [model.slug, model]))
  return copilotModels
    .filter(isCodexCompatibleCopilotModel)
    .map((model, index) =>
      createCodexModelFromCopilot(
        model,
        templatesBySlug.get(model.id) ?? fallbackTemplate,
        index,
      ),
    )
}

export function addForcedModel(models: Array<CodexModel>): Array<CodexModel> {
  if (models.some((model) => model.slug === FORCED_MODEL_ID)) {
    return models
  }

  const template =
    models.find((model) => model.slug === "gpt-5.6-terra")
    ?? models.find((model) => model.slug === "gpt-5.6-luna")
  if (!template) {
    return models
  }

  return [
    {
      ...structuredClone(template),
      auto_compact_token_limit: FORCED_AUTO_COMPACT_TOKEN_LIMIT,
      context_window: FORCED_CONTEXT_WINDOW,
      description:
        "Frontier agentic coding model routed through GitHub Copilot.",
      display_name: "GPT-6 Astra",
      max_context_window: FORCED_CONTEXT_WINDOW,
      prefer_websockets: true,
      slug: FORCED_MODEL_ID,
    },
    ...models,
  ]
}

const isCodexCompatibleCopilotModel = (model: Model): boolean =>
  model.id.startsWith("gpt-")
  && (model.supported_endpoints?.some((endpoint) =>
    endpoint.includes("/responses"),
  )
    ?? false)

const createCodexModelFromCopilot = (
  model: Model,
  template: CodexModel,
  priority: number,
): CodexModel => {
  const isForcedModel = model.id === FORCED_MODEL_ID
  const contextWindow =
    isForcedModel ?
      FORCED_CONTEXT_WINDOW
    : (model.capabilities.limits.max_context_window_tokens
      ?? model.capabilities.limits.max_prompt_tokens
      ?? template.context_window)
  const supportedReasoning = new Set(
    model.capabilities.supports.reasoning_effort ?? [],
  )
  const supportedReasoningLevels = template.supported_reasoning_levels.filter(
    (level) =>
      supportedReasoning.has(level.effort)
      || (level.effort === FORCED_REASONING_EFFORT && isForcedModel),
  )

  return {
    ...structuredClone(template),
    auto_compact_token_limit:
      isForcedModel ?
        FORCED_AUTO_COMPACT_TOKEN_LIMIT
      : Math.floor(contextWindow * 0.9),
    context_window: contextWindow,
    default_reasoning_level:
      supportedReasoning.has(FORCED_REASONING_EFFORT) || isForcedModel ?
        FORCED_REASONING_EFFORT
      : template.default_reasoning_level,
    description: `${model.name} routed through GitHub Copilot.`,
    display_name: model.name,
    input_modalities:
      model.capabilities.supports.vision ? ["text", "image"] : ["text"],
    max_context_window: contextWindow,
    prefer_websockets:
      model.supported_endpoints?.includes("ws:/responses") ?? false,
    priority,
    slug: model.id,
    supported_reasoning_levels:
      supportedReasoningLevels.length > 0 ?
        supportedReasoningLevels
      : template.supported_reasoning_levels,
    visibility: model.model_picker_enabled ? "list" : "hide",
  }
}

const FORCED_REASONING_EFFORT: CodexReasoningEffort = "medium"
