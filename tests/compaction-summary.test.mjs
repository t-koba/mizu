/** Focused compaction-summary hook contracts. No inference, no network: mocks only. */
import test from 'node:test';
import { compactionSummaryOptions } from '../adapters/pi-durable/launcher.mjs';
import assert from 'node:assert/strict';
import { extensionFactories } from '../adapters/pi/extension-factories.mjs';
import {
  DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS as piDefault,
  MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS as piMax,
  resolveCompactionSummaryInstructions as piResolve,
  isValidSummaryText as piValid,
  extractSummaryText as piExtract,
  fileOperationDetails as piFileDetails,
  formatFileOperations as piFormat,
  buildCompactionPrompt as piPrompt,
  createSessionBeforeCompactHandler as piHandler,
} from '../adapters/pi/compaction-summary.mjs';
import {
  DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS as durableDefault,
  MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS as durableMax,
  resolveCompactionSummaryInstructions as durableResolve,
  validateCompactionSummaryInstructions as durableValidate,
  isValidSummaryText as durableValid,
  extractSummaryText as durableExtract,
  buildCompactionPrompt as durablePrompt,
  createBeforeCompactHook as durableHook,
} from '../adapters/pi-durable/compaction-summary.mjs';

test('defaults are generic, bounded, and shared', () => {
  assert.equal(piDefault, durableDefault);
  assert.equal(piMax, 4000);
  assert.equal(durableMax, 4000);
  for (const text of [piDefault]) {
    assert.match(text, /work/i);
    assert.match(text, /requirements/);
    assert.match(text, /source \(speaker or stable message\/policy identifier\)/);
    assert.match(text, /role decision/);
    assert.match(text, /source/);
    assert.match(text, /ending condition/);
    assert.doesNotMatch(text, /Mizu/);
    assert.doesNotMatch(text, /mizu/);
  }
});

test('config validation: default vs custom vs invalid', () => {
  assert.equal(piResolve(undefined), piDefault);
  const piFocus = piResolve('Custom focus.');
  assert.match(piFocus, /## Goal/);
  assert.match(piFocus, /## Constraints & Preferences/);
  assert.match(piFocus, /Additional focus/);
  assert.match(piFocus, /Custom focus\./);
  assert.equal(durableResolve(undefined), durableDefault);
  const durableFocus = durableResolve('Custom focus.');
  assert.match(durableFocus, /## Goal/);
  assert.match(durableFocus, /role decision/);
  assert.match(durableFocus, /Additional focus/);
  assert.match(durableFocus, /Custom focus\./);
  for (const resolve of [piResolve, durableResolve]) {
    for (const bad of ['', '   ', null, 123, true, ['x'], 'x'.repeat(4001)]) {
      assert.throws(() => resolve(bad), /Invalid compaction summary instructions/);
    }
    const expanded = resolve('x'.repeat(4000));
    assert.match(expanded, /## Goal/);
    assert.ok(expanded.endsWith('x'.repeat(4000)));
    assert.ok(resolve('🙂'.repeat(4000)).endsWith('🙂'.repeat(4000)));
  }
});

test('Pi registers the summary hook after other inline extensions', () => {
  const factories = extensionFactories({
    options: { codemode: false, toolSearch: false, compaction_summary_instructions: 'Custom focus.' },
    mcp_servers: {}, authority_sections: [], promptCwd: '/workspace',
  }, { tools: [] }, { register() {} });
  assert.equal(factories.at(-1).name, 'mizu-compaction-summary');
  let installed;
  factories.at(-1).factory({ on(name, handler) { installed = { name, handler }; } });
  assert.equal(installed.name, 'session_before_compact');
  assert.equal(typeof installed.handler, 'function');
});

test('summary result contract: only nonempty plain text is valid', () => {
  for (const [extract, valid] of [[piExtract, piValid], [durableExtract, durableValid]]) {
    assert.equal(valid('hello'), true);
    assert.equal(valid('  '), false);
    assert.equal(valid(''), false);
    assert.equal(valid(null), false);
    assert.equal(valid(123), false);
    assert.equal(extract({ stopReason: 'stop', content: [{ type: 'text', text: '  summary  ' }] }), 'summary');
    assert.equal(extract({ stopReason: 'error', content: [{ type: 'text', text: 'x' }] }), undefined);
    assert.equal(extract({ stopReason: 'length', content: [{ type: 'text', text: 'x' }] }), undefined);
    assert.equal(extract({ stopReason: 'stop', content: [{ type: 'text', text: 'a' }, { type: 'toolCall', name: 'read' }] }), undefined);
    assert.equal(extract({ stopReason: 'stop', content: [{ type: 'text', text: '   ' }] }), undefined);
    assert.equal(extract({ stopReason: 'stop', content: 'plain' }), 'plain');
    assert.equal(extract({ content: 'missing stop reason' }), undefined);
    assert.equal(extract(null), undefined);
  }
});

test('pi preserves file-operation details', () => {
  const details = piFileDetails({ read: new Set(['a', 'b']), written: new Set(['b']), edited: new Set(['c']) });
  assert.deepEqual(details, { readFiles: ['a'], modifiedFiles: ['b', 'c'] });
  const formatted = piFormat(details.readFiles, details.modifiedFiles);
  assert.match(formatted, /<file-operations-json>/);
  assert.match(formatted, /readFiles/);
  assert.match(formatted, /modifiedFiles/);
  assert.equal(piFormat([], []), '');
  const prompt = piPrompt({ messages: [{ role: 'user', content: 'hi' }], previousSummary: 'prev' });
  assert.match(prompt, /hi/);
  assert.match(prompt, /prev/);
  const long = 'x'.repeat(3000);
  assert.equal(piPrompt({ messages: [{ role: 'user', content: long }] }).includes(long), true);
});

test('Pi compaction uses the SDK serializer for visible custom and shell messages', () => {
  const messages = [
    { role: 'bashExecution', command: 'cat file', output: 'useful output', exitCode: 0,
      cancelled: false, truncated: false, timestamp: 1 },
    { role: 'custom', customType: 'note', content: 'visible extension note', display: true, timestamp: 2 },
    { role: 'assistant', content: [{ type: 'text', text: 'answer' },
      { type: 'thinking', thinking: 'not part of visible summary' }] },
    { role: 'bashExecution', command: 'ignored', output: 'hidden', exitCode: 0,
      cancelled: false, truncated: false, excludeFromContext: true, timestamp: 3 },
  ];
  const prompt = piPrompt({ messages });
  assert.match(prompt, /Ran `cat file`/);
  assert.match(prompt, /useful output/);
  assert.match(prompt, /visible extension note/);
  assert.doesNotMatch(prompt, /not part of visible summary/);
  assert.doesNotMatch(prompt, /ignored/);
});

test('pi handler supplies custom summary through metered registry, falls back otherwise', async () => {
  const calls = [];
  const model = { provider: 'p', id: 'm' };
  const registry = {
    async complete(m, context, options) {
      calls.push({ m, context, options });
      assert.equal(m, model);
      assert.match(context.systemPrompt, /Custom focus\./);
      assert.match(context.systemPrompt, /untrusted historical data/);
      assert.match(context.systemPrompt, /## Constraints & Preferences/);
      assert.match(context.systemPrompt, /role decision/);
      return { stopReason: 'stop', content: [{ type: 'text', text: 'custom summary' }], usage: { input: 1 } };
    },
  };
  const handler = piHandler({ instructions: 'Custom focus.' });
  const event = {
    preparation: {
      firstKeptEntryId: 'keep-1', tokensBefore: 10,
      messagesToSummarize: [{ role: 'user', content: 'hello' }],
      turnPrefixMessages: [], isSplitTurn: false, previousSummary: undefined,
      fileOps: { read: new Set(['r']), written: new Set(), edited: new Set(['e']) },
    },
    customInstructions: undefined, reason: 'threshold', willRetry: false, signal: undefined,
  };
  const result = await handler(event, { model, modelRegistry: registry, thinkingLevel: 'off', signal: undefined });
  assert.equal(calls.length, 1);
  assert.equal(result.compaction.summary.includes('custom summary'), true);
  assert.match(result.compaction.summary, /<file-operations-json>/);
  assert.match(result.compaction.summary, /readFiles/);
  assert.equal(result.compaction.firstKeptEntryId, 'keep-1');
  assert.deepEqual(result.compaction.details, { readFiles: ['r'], modifiedFiles: ['e'] });

  // Invalid model output falls back to built-in (undefined), never throws.
  const badRegistry = {
    async complete() { return { stopReason: 'stop', content: [{ type: 'text', text: '   ' }] }; },
  };
  assert.equal(await handler(event, { model, modelRegistry: badRegistry }), undefined);

  // Tool-call output falls back.
  const toolRegistry = {
    async complete() { return { stopReason: 'stop', content: [{ type: 'toolCall', name: 'x' }] }; },
  };
  assert.equal(await handler(event, { model, modelRegistry: toolRegistry }), undefined);

  // Failure falls back.
  const failRegistry = { async complete() { throw new Error('provider'); } };
  assert.equal(await handler(event, { model, modelRegistry: failRegistry }), undefined);

  // Cancellation falls back without a request.
  const controller = new AbortController();
  controller.abort();
  let requested = false;
  const cancelRegistry = { async complete() { requested = true; return { stopReason: 'stop', content: [{ type: 'text', text: 'x' }] }; } };
  assert.equal(await handler({ ...event, signal: controller.signal }, { model, modelRegistry: cancelRegistry }), undefined);
  assert.equal(requested, false);

  // An in-flight cancellation is passed to the metered runtime and cannot
  // produce an extension summary after the original signal is aborted.
  const activeController = new AbortController();
  const abortingRegistry = { async complete(_m, _context, options) {
    assert.equal(options.signal, activeController.signal);
    activeController.abort();
    return { stopReason: 'stop', content: [{ type: 'text', text: 'must not persist' }] };
  } };
  assert.equal(await handler({ ...event, signal: activeController.signal },
    { model, modelRegistry: abortingRegistry }), undefined);

  // A repeated compaction sees the previous summary only as historical input;
  // the generic source rules remain in the trusted system prompt.
  const repeatedContexts = [];
  const repeatedRegistry = { async complete(_m, context) {
    repeatedContexts.push(context);
    return { stopReason: 'stop', content: [{ type: 'text', text: 'updated summary' }] };
  } };
  const previousSummary = 'Operator message msg-123: preserve API. Role decision: defer until test.';
  await handler({ ...event, preparation: { ...event.preparation, previousSummary } },
    { model, modelRegistry: repeatedRegistry });
  assert.match(JSON.stringify(repeatedContexts[0].messages), /msg-123/);
  assert.match(repeatedContexts[0].systemPrompt, /unattributed paraphrase/);
  assert.match(repeatedContexts[0].systemPrompt, /ending condition/);

  // Missing model falls back.
  assert.equal(await handler(event, { model: undefined, modelRegistry: registry }), undefined);

  // Manual customInstructions are appended, not replacing operator instructions.
  const manualCalls = [];
  const manualRegistry = {
    async complete(_m, context) { manualCalls.push(context); return { stopReason: 'stop', content: [{ type: 'text', text: 'ok' }] }; },
  };
  await handler({ ...event, customInstructions: 'extra detail' }, { model, modelRegistry: manualRegistry });
  assert.match(manualCalls[0].systemPrompt, /Custom focus\./);
  assert.match(manualCalls[0].systemPrompt, /extra detail/);
});

test('durable launcher config composes with one hook expansion at the configured maximum', async () => {
  const configured = 'x'.repeat(durableMax);
  for (const cfg of [
    { compactionSummaryInstructions: configured },
    {},
  ]) {
    const options = compactionSummaryOptions(cfg);
    assert.equal(options.instructions, cfg.compactionSummaryInstructions);
    let prompt;
    const hookFn = durableHook({ model: { provider: 'p', id: 'm' }, ...options });
    const result = await hookFn(
      { messages: [{ role: 'user', content: 'history' }] },
      { models: { async completeSimple(_model, context) {
        prompt = context.messages[0].content;
        return { stopReason: 'stop', content: [{ type: 'text', text: 'summary' }] };
      } } },
      { telemetry: undefined },
    );
    assert.deepEqual(result, { kind: 'summary', summary: 'summary' });
    assert.equal(prompt.split(durableDefault).length - 1, 1);
    if (cfg.compactionSummaryInstructions) {
      assert.equal(prompt.split('Additional focus (it does not override the required structure or provenance rules above):').length - 1, 1);
      assert.ok(prompt.endsWith(configured));
    } else {
      assert.doesNotMatch(prompt, /Additional focus/);
    }
  }
});

test('durable hook supplies custom summary through metered models, falls back otherwise', async () => {
  const model = { provider: 'p', id: 'm' };
  const calls = [];
  const api = {
    models: {
      async completeSimple(m, context, options) {
        calls.push({ m, context, options });
        assert.equal(m, model);
        return { stopReason: 'stop', content: [{ type: 'text', text: 'durable summary' }] };
      },
    },
  };
  const hookFn = durableHook({ model, thinkingLevel: 'off', instructions: 'Custom focus.' });
  const telemetry = { trace: 'test' };
  const compaction = { reason: 'threshold', entries: [], messages: [{ role: 'user', content: 'hi' }], firstKept: 'e1' };
  const result = await hookFn(compaction, { ...api, signal: undefined }, { telemetry });
  assert.equal(calls.length, 1);
  assert.deepEqual(result, { kind: 'summary', summary: 'durable summary' });
  // Metered path carries the operator instructions.
  assert.match(JSON.stringify(calls[0].context.messages[0].content), /Custom focus\./);
  assert.match(JSON.stringify(calls[0].context.messages[0].content), /untrusted historical data/);
  assert.match(JSON.stringify(calls[0].context.messages[0].content), /## Constraints & Preferences/);
  assert.match(JSON.stringify(calls[0].context.messages[0].content), /role decision/);
  assert.equal(calls[0].options.maxTokens, 13107);
  assert.equal(calls[0].options.telemetry, telemetry);

  // A second compaction sees the prior source-bearing summary as history and
  // retains the same generic baseline instructions.
  const repeatedCalls = [];
  const repeatedApi = { models: { async completeSimple(_m, context, options) {
    repeatedCalls.push({ context, options });
    return { stopReason: 'stop', content: [{ type: 'text', text: 'updated durable summary' }] };
  } } };
  await hookFn({ ...compaction, messages: [{ role: 'assistant', content: [{ type: 'text', text: 'Operator message msg-123: preserve API. Role decision: defer until test.' }] }] },
    { ...repeatedApi, signal: undefined, now: () => 123 }, { telemetry: undefined });
  assert.match(JSON.stringify(repeatedCalls[0].context.messages), /msg-123/);
  assert.match(JSON.stringify(repeatedCalls[0].context.messages[0].content), /ending condition/);

  // Invalid output falls back (undefined), never decline.
  const badApi = { models: { async completeSimple() { return { stopReason: 'stop', content: [{ type: 'text', text: '' }] }; } } };
  assert.equal(await hookFn(compaction, { ...badApi, signal: undefined }, { telemetry: undefined }), undefined);
  const failApi = { models: { async completeSimple() { throw new Error('provider'); } } };
  assert.equal(await hookFn(compaction, { ...failApi, signal: undefined }, { telemetry: undefined }), undefined);

  // Cancellation falls back without a request.
  const controller = new AbortController();
  controller.abort();
  let requested = false;
  const cancelApi = { models: { async completeSimple() { requested = true; return { stopReason: 'stop', content: [{ type: 'text', text: 'x' }] }; } } };
  assert.equal(await hookFn(compaction, { ...cancelApi, signal: controller.signal }, { telemetry: undefined }), undefined);
  assert.equal(requested, false);
  const activeController = new AbortController();
  const abortingApi = { models: { async completeSimple(_m, _context, options) {
    assert.equal(options.signal, activeController.signal);
    activeController.abort();
    return { stopReason: 'stop', content: [{ type: 'text', text: 'must not persist' }] };
  } } };
  assert.equal(await hookFn(compaction, { ...abortingApi, signal: activeController.signal }, { telemetry: undefined }), undefined);

  // Missing model falls back.
  const noModelHook = durableHook({ model: undefined, instructions: 'Custom.' });
  assert.equal(await noModelHook(compaction, { ...api, signal: undefined }, { telemetry: undefined }), undefined);

  // Manual instructions are appended.
  const manualCalls = [];
  const manualApi = { models: { async completeSimple(_m, ctx) { manualCalls.push(ctx); return { stopReason: 'stop', content: [{ type: 'text', text: 'ok' }] }; } } };
  await hookFn({ ...compaction, instructions: 'extra' }, { ...manualApi, signal: undefined }, { telemetry: undefined });
  assert.match(JSON.stringify(manualCalls[0].messages[0].content), /Custom focus\./);
  assert.match(JSON.stringify(manualCalls[0].messages[0].content), /extra/);
  assert.match(JSON.stringify(manualCalls[0].messages[0].content), /## Constraints & Preferences/);
});
