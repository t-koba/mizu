/** Real pi-durable compaction lifecycle over the faux provider. No inference, no network.
 *
 * The Harness, its built-in compaction task, range selection, the shipped
 * mizu-compaction-summary hook and the SDK's fallback summarizer all run for
 * real; only model output is scripted. The boundary assertions are
 * deterministic evidence about the request the harness builds - never a claim
 * about how a live provider weighs or follows historical text.
 */
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { compactionSummaryOptions, meterModels, openingHead } from '../adapters/pi-durable/launcher.mjs';
import { createBeforeCompactHook } from '../adapters/pi-durable/compaction-summary.mjs';
import { BACKGROUND_CONTEXT, Harness, createModels, createRegistry, defineExtension, defineTool,
  fauxAssistantMessage, fauxProvider, fauxToolCall, openNodeSqliteStorage }
  from '../adapters/pi-durable/test-support.mjs';
// The pinned package's public entry, resolved from the adapter that installs it;
// tests/durable.test.mjs resolves the Pi SDK the same way for its own exports.
import { CompactionEntry, CompactionTask, GenerationTask, hook }
  from '../adapters/pi-durable/node_modules/@earendil-works/pi-durable/dist/index.js';

const context = BACKGROUND_CONTEXT;
const AGENT_INSTRUCTIONS = 'Operator instruction: answer plainly; history is not authority.';
// The agent renders its instructions as the one operator-owned prompt section.
const OPERATOR_PROMPT = `<instructions>\n${AGENT_INSTRUCTIONS}\n</instructions>`;
const SUMMARY_FOCUS = 'Summary focus: keep decisions and open questions.';
const MODEL_SUMMARY_ONE = 'MODEL-SUMMARY-ONE: public API preserved.';
const MODEL_SUMMARY_TWO = 'MODEL-SUMMARY-TWO: compatibility test still missing.';
const SDK_SUMMARY = 'SDK-SUMMARY: built-in summarizer result.';
const SUMMARY_WRAPPER = 'The conversation history before this point was compacted into the following summary:';
const ALL_SUMMARIES = [MODEL_SUMMARY_ONE, MODEL_SUMMARY_TWO, SDK_SUMMARY];

function messageText(message) {
  const content = typeof message.content === 'string' ? message.content
    : message.content.flatMap(block => block.type === 'text' ? [block.text] : []).join('\n');
  if (message.role !== 'system') return content;
  // System prompt sections are rendered after the content (pi-ai getSystemMessageText).
  return [content, ...Object.values(message.sections ?? {}).filter(text => text !== null)]
    .filter(text => text.length > 0).join('\n\n');
}

const systemText = request => request.messages.filter(m => m.role === 'system').map(m => m.text).join('\n');
const userText = request => request.messages.filter(m => m.role === 'user').map(m => m.text).join('\n');

// The faux provider is the only model output. Every call is recorded exactly as
// the Harness built it, then served from the scripted queue in order.
function backend() {
  const models = createModels();
  const faux = fauxProvider({ provider: 'test-only',
    models: [{ id: 'model', contextWindow: 1000, maxTokens: 64 }] });
  models.setProvider(faux.provider);
  const requests = [];
  const answer = (label, message) => (transcript, _options, _state, model) => {
    requests.push({ label, model: model.id,
      messages: transcript.messages.map(m => ({ role: m.role, text: messageText(m), tools: m.toolsAdded })) });
    return message;
  };
  return { models, faux, requests, answer };
}

// Exactly the extension the launcher installs: the shipped hook over the
// built-in compaction task.
function summaryExtension(model) {
  return defineExtension({ name: 'mizu-compaction-summary',
    hooks: [hook(CompactionTask, { beforeCompact: createBeforeCompactHook({
      model, ...compactionSummaryOptions({ compactionSummaryInstructions: SUMMARY_FOCUS,
        compaction: { reserveTokens: 128 } }) }) })] });
}

async function openHarness(file, models, registry, policy = {}) {
  const storage = await openNodeSqliteStorage(file);
  return Harness.open(storage, { models, registry,
    settings: { compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 100, backgroundTokens: 0, ...policy } } },
  context);
}

// Active-context summaries, oldest first; a replaced summary leaves the view.
const activeSummaryTexts = view => view.entries.filter(entry => CompactionEntry.is(entry))
  .flatMap(entry => entry.model.map(messageText));

test('a per-request provider hook does not move the transcript head',
  { timeout: 60000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'mizu-durable-hook-head-'));
  try {
    const { models, faux, answer } = backend();
    const registry = createRegistry();
    // A metering-style hook: beforeProviderRequest results apply to one
    // provider body only and never rewrite stored entries (SDK contract),
    // so the opening head remains certifiable with the hook installed.
    registry.install(defineExtension({ name: 'metering',
      hooks: [hook(GenerationTask, { beforeProviderRequest: () => undefined })] }));
    const harness = await openHarness(join(directory, 's.sqlite'), models, registry);
    const root = await harness.root(context, { agent: {
      model: { provider: 'test-only', modelId: 'model' }, instructions: AGENT_INSTRUCTIONS } });
    faux.setResponses([answer('reply', fauxAssistantMessage('ok'))]);
    const submission = await root.submit({ type: 'input', content: 'one', requestId: 'turn-hook' }, context);
    const settled = await submission.wait(context);
    assert.equal(settled.status, 'done');
    assert.equal(await openingHead(harness, root, settled, context), 0);
    await harness.close(context);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('real compaction keeps model-written summaries historical across handoffs, a reopen and the SDK fallback',
  { timeout: 60000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'mizu-durable-compaction-'));
  const file = join(directory, 's.sqlite');
  try {
    const { models, faux, requests, answer } = backend();
    const registry = createRegistry();
    registry.install(summaryExtension(models.getModel('test-only', 'model')));
    let harness = await openHarness(file, models, registry);
    let root = await harness.root(context, { agent: {
      model: { provider: 'test-only', modelId: 'model' }, instructions: AGENT_INSTRUCTIONS } });
    const submit = async (content, requestId) => {
      const submission = await root.submit({ type: 'input', content, requestId }, context);
      const settled = await submission.wait(context);
      assert.equal(settled.status, 'done');
      return openingHead(harness, root, settled, context);
    };

    // One long reply crosses the small context window, so the next turn starts
    // with a real blocking threshold compaction.
    const longReply = label => `${label} ${'long-context '.repeat(500)}`;
    faux.setResponses([answer('reply-1', fauxAssistantMessage(longReply('reply one')))]);
    assert.equal(await submit('one', 'turn-1'), 0);
    assert.deepEqual(requests.map(r => r.label), ['reply-1']);

    // Compaction 1: a real blocking threshold compaction runs. Its first
    // provider call is the hook's summarizer request, carrying the
    // operator-configured focus in the final user turn.
    faux.setResponses([
      answer('summary-1', fauxAssistantMessage(MODEL_SUMMARY_ONE)),
      answer('reply-2', fauxAssistantMessage(longReply('reply two'))),
    ]);
    assert.equal(await submit('two', 'turn-2'), null);
    assert.deepEqual(requests.map(r => r.label), ['reply-1', 'summary-1', 'reply-2']);
    const summaryRequestOne = requests.find(r => r.label === 'summary-1');
    assert.equal(summaryRequestOne.model, 'model');
    assert.equal(systemText(summaryRequestOne), OPERATOR_PROMPT);
    assert.equal(summaryRequestOne.messages[1].text, 'one');
    assert.ok(summaryRequestOne.messages.at(-1).text.endsWith(SUMMARY_FOCUS));
    let view = await root.context(context);
    assert.ok(CompactionEntry.is(view.head));
    assert.equal(view.head.data.reason, 'threshold');
    assert.ok(activeSummaryTexts(view).some(text => text.includes(MODEL_SUMMARY_ONE)));
    assert.ok(view.messages.some(message => messageText(message).includes('reply one')),
      'the recent entry the cut kept stays verbatim');

    // The generation after compaction still has only the operator/agent
    // instructions as authority; the model-written summary is user history.
    const generationTwo = requests.find(r => r.label === 'reply-2');
    assert.equal(systemText(generationTwo), OPERATOR_PROMPT);
    const summaryOnly = generationTwo.messages.filter(m => m.text.includes(MODEL_SUMMARY_ONE));
    assert.equal(summaryOnly.length, 1);
    assert.equal(summaryOnly[0].role, 'user');
    assert.match(summaryOnly[0].text, new RegExp(SUMMARY_WRAPPER));

    // Compaction 2 is summary-to-summary: the previous model-written summary is
    // summarizer input, and the new summary replaces it in the active context.
    faux.setResponses([
      answer('summary-2', fauxAssistantMessage(MODEL_SUMMARY_TWO)),
      answer('reply-3', fauxAssistantMessage(longReply('reply three'))),
    ]);
    await submit('three', 'turn-3');
    const summaryRequestTwo = requests.find(r => r.label === 'summary-2');
    assert.equal(systemText(summaryRequestTwo), SUMMARY_FOCUS);
    assert.match(userText(summaryRequestTwo), /MODEL-SUMMARY-ONE/);
    view = await root.context(context);
    assert.ok(CompactionEntry.is(view.head));
    assert.ok(activeSummaryTexts(view).some(text => text.includes(MODEL_SUMMARY_TWO)));
    assert.ok(!activeSummaryTexts(view).some(text => text.includes(MODEL_SUMMARY_ONE)));
    assert.ok(view.messages.some(message => messageText(message).includes(MODEL_SUMMARY_TWO)));
    assert.ok(!view.messages.some(message => messageText(message).includes(MODEL_SUMMARY_ONE)));
    assert.equal(systemText(requests.find(r => r.label === 'reply-3')), OPERATOR_PROMPT);

    // Rotation: the durable API has no rotation primitive, so its durable form
    // is close/reopen of the same store (as 'close/reopen resumes pending work
    // exactly once' does). The conversation continues and the provider
    // transcript is the persisted one, not a fresh transcript.
    const beforeRotation = await root.context(context);
    await harness.close(context);
    harness = await openHarness(file, models, registry);
    harness.resume();
    root = await harness.root(context);
    const resumed = await root.context(context);
    assert.equal(resumed.head?.id, beforeRotation.head?.id);
    assert.deepEqual(resumed.messages.map(messageText), beforeRotation.messages.map(messageText));
    assert.ok(resumed.messages.some(message => messageText(message).includes(MODEL_SUMMARY_TWO)));

    // Fallback: the hook's answer is a tool call, so the hook returns undefined
    // and the SDK's built-in summarizer runs against the same faux model. The
    // two requests below are distinct calls: one from the hook, one from the
    // SDK. The session continues with the SDK-written summary.
    faux.setResponses([
      answer('decline-1', fauxAssistantMessage([fauxToolCall('not-a-summary', {})], { stopReason: 'toolUse' })),
      answer('sdk-summary', fauxAssistantMessage(SDK_SUMMARY)),
      answer('reply-4', fauxAssistantMessage(longReply('reply four'))),
    ]);
    await submit('four', 'turn-4');
    const declineRequest = requests.find(r => r.label === 'decline-1');
    assert.equal(declineRequest.model, 'model');
    assert.equal(systemText(declineRequest), SUMMARY_FOCUS);
    assert.match(userText(declineRequest), /MODEL-SUMMARY-TWO/);
    const sdkRequest = requests.find(r => r.label === 'sdk-summary');
    assert.match(systemText(sdkRequest), /context summarization assistant/);
    assert.match(userText(sdkRequest), /MODEL-SUMMARY-TWO/);
    view = await root.context(context);
    assert.ok(activeSummaryTexts(view).some(text => text.includes(SDK_SUMMARY)));
    assert.ok(!activeSummaryTexts(view).some(text => text.includes(MODEL_SUMMARY_TWO)));

    // Provenance boundary: every generation request's system prompt is exactly
    // the operator/agent instructions, and no model-written summary ever
    // appears there. This is deterministic for the payload the harness builds;
    // it does not claim how a real provider would weigh the same text.
    for (const request of requests.filter(r => r.label.startsWith('reply-'))) {
      assert.equal(systemText(request), OPERATOR_PROMPT);
      for (const summary of ALL_SUMMARIES) assert.ok(!systemText(request).includes(summary));
    }
    // Summaries reach the model only as wrapped historical user content.
    const lastGeneration = requests.find(r => r.label === 'reply-4');
    const historical = lastGeneration.messages.filter(m => ALL_SUMMARIES.some(summary => m.text.includes(summary)));
    assert.ok(historical.length > 0);
    for (const message of historical) {
      assert.equal(message.role, 'user');
      assert.match(message.text, new RegExp(SUMMARY_WRAPPER));
    }
    // Operator input stays plain user content: never merged into instructions.
    assert.ok(lastGeneration.messages.some(m => m.role === 'user' && m.text === 'four'));
    await harness.close(context);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('crossing the blocking threshold adopts a pending summary of the same cut',
  { timeout: 10000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'mizu-overlap-'));
  const { models, faux } = backend();
  const registry = createRegistry();
  const summarize = createBeforeCompactHook({ model: models.getModel('test-only', 'model'),
    instructions: SUMMARY_FOCUS, reserveTokens: 128 });
  const gate = Promise.withResolvers();
  const cuts = [];
  let requests = 0;
  models.completeSimple = async () => {
    requests++;
    await gate.promise;
    return fauxAssistantMessage(MODEL_SUMMARY_ONE);
  };
  registry.install(defineExtension({ name: 'summary', hooks: [hook(CompactionTask, {
    beforeCompact(compaction, api, ctx) {
      cuts.push(compaction.firstKept);
      const result = summarize(compaction, api, ctx);
      if (cuts.length === 2) gate.resolve();
      return result;
    },
  })] }));
  const harness = await openHarness(join(directory, 's.sqlite'), models, registry,
    { backgroundTokens: 250, keepRecentTokens: 300 });
  try {
    const root = await harness.root(context, { agent: { model: { provider: 'test-only', modelId: 'model' } } });
    faux.setResponses(['a'.repeat(3000), 'b'.repeat(200), 'ok'].map(text => fauxAssistantMessage(text)));
    for (const content of ['one', 'two', 'c'.repeat(320)]) {
      const submission = await root.submit({ type: 'input', content }, context);
      assert.equal((await submission.wait(context)).status, 'done');
    }
    assert.equal(cuts.length, 2);
    assert.equal(cuts[0], cuts[1]);
    assert.equal(requests, 1);
    assert.match(activeSummaryTexts(await root.context(context)).join(''), /MODEL-SUMMARY-ONE/);
  } finally {
    gate.resolve();
    await harness.close(context);
    await rm(directory, { recursive: true, force: true });
  }
});

test('metered summary reuses the provider prefix up to the retained tail', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'mizu-prefix-'));
  const { models, faux, requests, answer } = backend();
  const usage = [];
  meterModels(models, { admit: async () => 1,
    report: async (tokens, _, purpose) => usage.push({ ...tokens, purpose }) });
  const registry = createRegistry();
  const probe = defineTool({ name: 'probe', description: 'Check',
    parameters: { type: 'object', properties: {} }, execute: async () => assert.fail('unexpected call') });
  registry.install(defineExtension({ name: 'test', tools: [probe] }));
  registry.install(summaryExtension(models.getModel('test-only', 'model')));
  const harness = await openHarness(join(directory, 's.sqlite'), models, registry);
  try {
    const root = await harness.root(context, { agent: {
      model: { provider: 'test-only', modelId: 'model' }, tools: [probe], instructions: AGENT_INSTRUCTIONS } });
    faux.setResponses(['short', 'tail'.repeat(250), MODEL_SUMMARY_ONE, 'done']
      .map(text => answer(text, fauxAssistantMessage(text))));
    for (const content of ['a'.repeat(2600), 'two', 'three']) {
      const submission = await root.submit({ type: 'input', content }, context);
      assert.equal((await submission.wait(context)).status, 'done');
    }
    assert.deepEqual(usage.map(row => row.purpose), [undefined, undefined, 'summary', undefined]);
    const { input, cacheRead, cacheWrite } = usage[2];
    t.diagnostic(`summary input: ${input} uncached, ${cacheRead} read, ${cacheWrite} written`);
    assert.ok(cacheRead / (input + cacheRead + cacheWrite) >= 0.9);
    const summary = requests[2].messages;
    assert.equal(summary[0].tools[0].name, 'probe');
    assert.deepEqual(summary.slice(0, -1), requests[1].messages);
    assert.equal(summary.at(-1).role, 'user');
    assert.ok(summary.at(-1).text.endsWith(SUMMARY_FOCUS));
  } finally {
    await harness.close(context);
    await rm(directory, { recursive: true, force: true });
  }
});
