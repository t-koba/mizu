import { estimateContextTokens } from '@earendil-works/pi-ai/utils/estimate';
import { LiveDoc, ProviderDoc } from '@earendil-works/pi-durable';
import { serializeConversation } from '@earendil-works/pi-coding-agent';

// Python resolves role > profile > default. Empty or absent delegates to the SDK.
export const MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS = 4000;

export function validateCompactionSummaryInstructions(value) {
  if (value === undefined || value === '') return value;
  if (typeof value !== 'string' || !value.trim() || [...value].length > MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS) {
    throw new Error('Invalid compaction summary instructions');
  }
  return value;
}

export function isValidSummaryText(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

export function extractSummaryText(response) {
  if (!response || typeof response !== 'object' || response.stopReason !== 'stop') return undefined;
  const content = response.content;
  if (Array.isArray(content)) {
    if (content.some(block => block && typeof block === 'object' && block.type === 'toolCall')) {
      return undefined;
    }
    const text = content.flatMap(block =>
      block && typeof block === 'object' && block.type === 'text' && typeof block.text === 'string'
        ? [block.text] : []).join('\n').trim();
    return text || undefined;
  }
  if (typeof content === 'string') return content.trim() || undefined;
  return undefined;
}

/** Use the pinned SDK's serializer, matching the built-in durable summarizer. */
export function serializeMessagesForSummary(messages) {
  if (!Array.isArray(messages)) return '';
  return serializeConversation(messages);
}

export function buildCompactionPrompt({ messages }) {
  const conversationText = serializeMessagesForSummary(messages);
  return `<conversation>\n${conversationText}\n</conversation>`;
}

// The pinned Models.completeSimple forwards its context to streamSimple.
// Identify our requests there without adding provider fields or relying on
// mutable global turn state while background work overlaps generation.
const summaries = new WeakSet();
export const isSummaryRequest = request => summaries.has(request);

// The hook's range has entry order. Generation moves the baseline system
// message (including tools) to the front. Take Pi's actual request order,
// checking that the prefix still contains exactly the selected messages.
async function prefixRequest(compaction, api, context, model, instruction, options) {
  if (compaction.reason !== 'threshold' || api.settings?.stream?.cacheRetention === 'none' ||
      !api.context) return;
  const view = await api.context(api.conversationId, context);
  const last = view.messages.findLast(message => message.role === 'assistant');
  if (!last || last.provider !== model.provider || last.model !== model.id ||
      view.messages[0]?.role !== 'system') return;
  const selected = new Set(compaction.messages);
  const messages = view.messages.slice(0, compaction.messages.length);
  if (messages.length !== selected.size || !messages.every(message => selected.delete(message))) return;
  messages.push(instruction);
  if (!(estimateContextTokens(messages).tokens + options.maxTokens <= model.contextWindow)) return;
  const provider = await api.snapshot(ProviderDoc, api.conversationId, context);
  if (!provider?.sessionId) return;
  options.sessionId = provider.sessionId;
  options.cacheRetention = api.settings.stream?.cacheRetention;
  return messages;
}

/** Build a `beforeCompact` hook that uses the metered models and falls back on any doubt. */
export function createBeforeCompactHook({ model, thinkingLevel, instructions, reserveTokens = 16384, customHooks = false } = {}) {
  if (!validateCompactionSummaryInstructions(instructions)) return async () => undefined;
  const pending = new Map();
  return async (compaction, api, context) => {
    // Pi gives both tasks the same trigger. Only the blocking task may
    // adopt: it appends directly while the background write would go stale.
    if (compaction?.reason !== 'threshold' || !api?.settings?.compaction?.backgroundTokens) {
      return summarize(compaction, api, context);
    }
    const id = api.conversationId;
    // Pi only starts background work when no compaction is listed. A
    // threshold joining a known background task must therefore be blocking.
    const work = pending.get(id);
    if (!work) {
      const live = await api.snapshot(LiveDoc, id, context);
      const status = live?.compactions?.find(task => task.taskId === api.taskId);
      if (status?.blocking !== false) return summarize(compaction, api, context);
      const current = { compaction, result: summarize(compaction, api, context) };
      pending.set(id, current);
      try {
        const result = await current.result;
        return current.adopted ? { kind: 'decline' } : result;
      } finally {
        pending.delete(id);
      }
    }
    // Entry IDs identify immutable contributions. A moved cut cannot be
    // adopted: the hook can supply text but cannot change Pi's firstKept.
    const prior = work.compaction;
    if (!api.signal.aborted &&
        prior.firstKept === compaction.firstKept && prior.instructions === compaction.instructions &&
        prior.entries.length === compaction.entries.length &&
        prior.entries.every((entry, i) => entry.id === compaction.entries[i].id)) {
      work.adopted = true;
      const result = await work.result;
      if (api.signal.aborted) return undefined;
      if (result) return result;
    }
    return summarize(compaction, api, context);
  };

  async function summarize(compaction, api, context) {
    try {
      const signal = api?.signal;
      if (signal?.aborted) return undefined;
      if (!model || !api?.models || typeof api.models.completeSimple !== 'function') return undefined;
      if (!compaction || !Array.isArray(compaction.messages)) return undefined;
      const manual = typeof compaction.instructions === 'string' && compaction.instructions.trim()
        ? compaction.instructions.trim()
        : '';
      const modelLimit = Number.isFinite(model.maxTokens) && model.maxTokens > 0
        ? model.maxTokens : Number.POSITIVE_INFINITY;
      const options = { signal, cacheRetention: 'none', telemetry: context?.telemetry,
        maxTokens: Math.min(Math.floor(0.8 * reserveTokens), modelLimit) };
      if (typeof thinkingLevel === 'string' && thinkingLevel && thinkingLevel !== 'off') {
        options.reasoning = thinkingLevel;
      }
      const timestamp = typeof api.now === 'function' ? api.now() : Date.now();
      const user = text => ({ role: 'user', content: [{ type: 'text', text }], timestamp });
      let messages = !customHooks && !manual && await prefixRequest(compaction, api, context, model,
        user(`Summarize all preceding history for compaction. Return only summary text, without tool calls.\n${instructions}`),
        options);
      if (!messages) {
        const prompt = buildCompactionPrompt(compaction);
        messages = [{ role: 'system', content: instructions, timestamp },
          user(manual ? `${prompt}\n\n${manual}` : prompt)];
      }
      if (signal?.aborted) return undefined;
      const request = { messages };
      summaries.add(request);
      const response = await api.models.completeSimple(model, request, options);
      if (signal?.aborted) return undefined;
      const summary = extractSummaryText(response);
      if (!isValidSummaryText(summary)) return undefined;
      return { kind: 'summary', summary };
    } catch {
      return undefined;
    }
  }
}
