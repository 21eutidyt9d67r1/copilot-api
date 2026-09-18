import { describe, expect, test } from "bun:test"

import type { CodexModel } from "~/routes/models/codex-models-types"
import type { Model } from "~/services/copilot/get-models"
import {
  addForcedModel,
  buildCopilotCodexModels,
} from "~/services/codex/get-local-models"

const createModel = (slug: string): CodexModel =>
  ({
    auto_compact_token_limit: null,
    context_window: 272_000,
    description: slug,
    display_name: slug,
    max_context_window: 272_000,
    prefer_websockets: false,
    slug,
  }) as CodexModel

describe("local Codex models", () => {
  test("adds the forced model aligned to the upstream prompt limit", () => {
    const models = addForcedModel([createModel("gpt-5.6-terra")])

    expect(models[0]).toMatchObject({
      auto_compact_token_limit: 750_000,
      context_window: 917_894,
      display_name: "GPT-6 Astra",
      max_context_window: 917_894,
      prefer_websockets: true,
      slug: "gpt-6-astra",
    })
  })

  test("does not duplicate the forced model", () => {
    const astra = createModel("gpt-6-astra")

    expect(addForcedModel([astra])).toEqual([astra])
  })

  test("builds the Codex picker from Copilot response models", () => {
    const terraTemplate = {
      ...createModel("gpt-5.6-terra"),
      default_reasoning_level: "medium",
      input_modalities: ["text"],
      supported_reasoning_levels: [
        { description: "High", effort: "high" },
        { description: "Extra high", effort: "xhigh" },
      ],
      visibility: "list",
    } as CodexModel
    const copilotModels = [
      createCopilotModel("gpt-6-astra", true),
      createCopilotModel("gpt-5.4", false),
      createCopilotModel("claude-opus-4.7", true),
    ]

    const models = buildCopilotCodexModels(copilotModels, [terraTemplate])

    expect(models.map((model) => model.slug)).toEqual([
      "gpt-6-astra",
      "gpt-5.4",
    ])
    expect(models[0]).toMatchObject({
      auto_compact_token_limit: 750_000,
      context_window: 917_894,
      default_reasoning_level: "medium",
      input_modalities: ["text", "image"],
      max_context_window: 917_894,
      slug: "gpt-6-astra",
    })
  })
})

const createCopilotModel = (id: string, vision: boolean): Model => ({
  capabilities: {
    family: "gpt",
    limits: {
      max_context_window_tokens: 400_000,
    },
    object: "model_capabilities",
    supports: {
      reasoning_effort: ["low", "medium", "high", "xhigh"],
      vision,
    },
    tokenizer: "o200k_base",
    type: "chat",
  },
  id,
  model_picker_enabled: true,
  name: id,
  object: "model",
  preview: false,
  supported_endpoints: ["ws:/responses"],
  vendor: "openai",
  version: "test",
})
