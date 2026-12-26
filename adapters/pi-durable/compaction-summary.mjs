import { LiveDoc } from '@earendil-works/pi-durable';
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

/** Build a `beforeCompact` hook that uses the metered models and falls back on any doubt. */
export function createBeforeCompactHook({ model, thinkingLevel, instructions, reserveTokens = 16384 } = {}) {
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
      const prompt = buildCompactionPrompt({ messages: compaction.messages });
      if (signal?.aborted) return undefined;
      const now = typeof api.now === 'function' ? api.now() : Date.now();
      const requestMessages = [
        { role: 'system', content: instructions, timestamp: now },
        { role: 'user', content: [{ type: 'text', text: manual ? `${prompt}\n\n${manual}` : prompt }], timestamp: now },
      ];
      const modelLimit = Number.isFinite(model.maxTokens) && model.maxTokens > 0
        ? model.maxTokens : Number.POSITIVE_INFINITY;
      const options = { signal, cacheRetention: 'none', telemetry: context?.telemetry,
        maxTokens: Math.min(Math.floor(0.8 * reserveTokens), modelLimit) };
      if (typeof thinkingLevel === 'string' && thinkingLevel && thinkingLevel !== 'off') {
        options.reasoning = thinkingLevel;
      }
      const response = await api.models.completeSimple(model, { messages: requestMessages }, options);
      if (signal?.aborted) return undefined;
      const summary = extractSummaryText(response);
      if (!isValidSummaryText(summary)) return undefined;
      return { kind: 'summary', summary };
    } catch {
      return undefined;
    }
  }
}
