import { convertToLlm, serializeConversation } from '@earendil-works/pi-coding-agent';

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

/** Use Pi's own conversion and compaction serializer to retain every context-visible message. */
export function serializeMessagesForSummary(messages) {
  if (!Array.isArray(messages)) return '';
  return serializeConversation(convertToLlm(messages));
}

function asSet(value) {
  if (value instanceof Set) return value;
  if (Array.isArray(value)) return new Set(value.filter(v => typeof v === 'string' && v));
  return new Set();
}

export function fileOperationDetails(fileOps) {
  const read = asSet(fileOps?.read);
  const written = asSet(fileOps?.written);
  const edited = asSet(fileOps?.edited);
  const modified = new Set([...edited, ...written]);
  const readFiles = [...read].filter(file => !modified.has(file)).sort();
  const modifiedFiles = [...modified].sort();
  return { readFiles, modifiedFiles };
}

export function formatFileOperations(readFiles, modifiedFiles) {
  if ((!Array.isArray(readFiles) || !readFiles.length) &&
      (!Array.isArray(modifiedFiles) || !modifiedFiles.length)) return '';
  const data = JSON.stringify({ readFiles: readFiles ?? [], modifiedFiles: modifiedFiles ?? [] });
  return `\n\n<file-operations-json>\n${data}\n</file-operations-json>`;
}

export function buildCompactionPrompt({ messages, previousSummary }) {
  const conversationText = serializeMessagesForSummary(messages);
  let prompt = `<conversation>\n${conversationText}\n</conversation>`;
  if (typeof previousSummary === 'string' && previousSummary.trim()) {
    prompt += `\n\n<previous-summary>\n${previousSummary}\n</previous-summary>`;
  }
  return prompt;
}

/** Build a `session_before_compact` handler that uses the metered registry and falls back on any doubt. */
export function createSessionBeforeCompactHandler({ instructions } = {}) {
  if (!validateCompactionSummaryInstructions(instructions)) return async () => undefined;
  return async (event, ctx) => {
    try {
      if (event?.signal?.aborted || ctx?.signal?.aborted) return undefined;
      const registry = ctx?.modelRegistry;
      const model = ctx?.model;
      if (!model || !registry || typeof registry.complete !== 'function') return undefined;
      const preparation = event?.preparation;
      if (!preparation || typeof preparation.firstKeptEntryId !== 'string' || !preparation.firstKeptEntryId) {
        return undefined;
      }
      const manual = typeof event?.customInstructions === 'string' && event.customInstructions.trim()
        ? event.customInstructions.trim()
        : '';
      const messages = [
        ...(Array.isArray(preparation.messagesToSummarize) ? preparation.messagesToSummarize : []),
        ...(preparation.isSplitTurn && Array.isArray(preparation.turnPrefixMessages)
          ? preparation.turnPrefixMessages
          : []),
      ];
      const prompt = buildCompactionPrompt({
        messages,
        previousSummary: preparation.previousSummary,
      });
      if (event?.signal?.aborted || ctx?.signal?.aborted) return undefined;
      const options = { signal: event?.signal ?? ctx?.signal, cacheRetention: 'none' };
      const thinkingLevel = ctx?.thinkingLevel;
      if (typeof thinkingLevel === 'string' && thinkingLevel && thinkingLevel !== 'off') {
        options.reasoning = thinkingLevel;
      }
      const context = {
        systemPrompt: instructions,
        messages: [{ role: 'user', content: [{ type: 'text', text: manual ? `${prompt}\n\n${manual}` : prompt }], timestamp: Date.now() }],
      };
      const response = await registry.complete(model, context, options);
      if (event?.signal?.aborted || ctx?.signal?.aborted) return undefined;
      const text = extractSummaryText(response);
      if (!isValidSummaryText(text)) return undefined;
      const { readFiles, modifiedFiles } = fileOperationDetails(preparation.fileOps);
      const summary = text + formatFileOperations(readFiles, modifiedFiles);
      if (!isValidSummaryText(summary)) return undefined;
      const result = {
        summary,
        firstKeptEntryId: preparation.firstKeptEntryId,
        tokensBefore: preparation.tokensBefore,
        details: { readFiles, modifiedFiles },
      };
      if (response && typeof response === 'object' && response.usage) result.usage = response.usage;
      return { compaction: result };
    } catch {
      return undefined;
    }
  };
}
