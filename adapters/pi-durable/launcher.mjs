/** Managed pi-durable entry point: real durable Harness over file-backed SQLite.
 *
 * One-shot protocol: `node launcher.mjs <effective.json>` runs one admitted
 * submission to settlement and prints a single JSON result document to
 * stdout (stderr carries progress only). No RPC, no JSONL event stream.
 *
 * Durable contracts (from @earendil-works/pi-durable 1.7.0):
 * - openNodeSqliteStorage(file): WAL SQLite; commits survive process crashes.
 * - Harness.open(storage, {models, registry, settings}): one Session line of
 *   commits. `settings.compaction` carries the operator live-context bound
 *   (reserve/keepRecent/background tokens); enabled stays true, absent keeps
 *   the engine/provider default with no Mizu value injected.
 * - root.submit({type:'input', content, requestId}): retried requestId
 *   returns the existing submission instead of submitting twice.
 * - submission.wait(): resolves done/unanswered. Interrupted tool calls are
 *   never rerun (default replay unsafe): the model gets an `interrupted`
 *   result, matching the Python driver's unknown-completion rule.
 * - harness.resume(): continue work a dead process left unfinished.
 * - harness.usage(): cumulative per provider/model + per tool spend.
 * - ModelRuntime resolves the pinned model from the bundled catalog plus the
 *   engine directory's models.json/cache. Unlike pi, native provider
 *   extensions are not loaded; model-catalog inspection is unsupported and
 *   diagnoses configured extension resources explicitly.
 *
 * Authority preserved from the pi engine: exact provider/model pin resolved
 * from the shared bundled/explicit sources (plus the engine directory's
 * models.json/cache, not Pi's native provider extensions), bridge tools only (native host tools refused
 * Python-side), per-request budget admission and usage reporting around every
 * provider call, mizu_finish seal required.
 */
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { ModelRuntime, serializeConversation } from '@earendil-works/pi-coding-agent';
import { BACKGROUND_CONTEXT } from '@earendil-works/chord/context';
import { AssistantEntry, CompactionTask, createRegistry, defineExtension, defineTool, DEFAULT_COMPACTION_POLICY, Harness, hook, LiveDoc } from '@earendil-works/pi-durable';
import { openNodeSqliteStorage } from '@earendil-works/pi-durable/storage/sqlite/node';
import { request, typeSchema } from './bridge-client.mjs';
import { createBeforeCompactHook, isSummaryRequest, validateCompactionSummaryInstructions } from './compaction-summary.mjs';

const CONTRACT_EXPORTS = ['Harness', 'createRegistry', 'defineExtension', 'defineTool', 'openNodeSqliteStorage', 'ModelRuntime', 'serializeConversation', 'hook', 'CompactionTask', 'DEFAULT_COMPACTION_POLICY'];
const MAX_SETTLEMENT_DETAIL_CHARS = 4000;

/** Validate the resolved system instruction before bridge or model work. */
export function compactionSummaryOptions(cfg) {
  return {
    instructions: validateCompactionSummaryInstructions(cfg.compactionSummaryInstructions),
    reserveTokens: cfg.compaction?.reserveTokens ?? DEFAULT_COMPACTION_POLICY.reserveTokens,
  };
}
// Mirrors the host's MAX_CHECK_STEER_* bounds. The launcher revalidates the
// bridge response before turning any notification into a durable input, so a
// malformed or oversized reply can never reach the model as an unchecked
// submission. These are protocol mirrors, not new policy.
export const MAX_STEER_NOTIFICATIONS = 8;
export const MAX_STEER_ID_CHARS = 128;
export const MAX_STEER_MESSAGE_BYTES = 1024;
export const STEER_REQUEST_ID_CHARS = 32;

/**
 * Resolve the pinned model from Pi's own sources.
 *
 * Schema: `cfg.authPath` (the shared engine-directory login store) and
 * `cfg.modelsPath` (the engine directory's models.json); the returned
 * `models` is Pi's model runtime and `model` the pinned definition.
 * Trust: operator-owned engine state read host-side by the launcher.
 * Failure: an unknown model refuses loudly with its provider and model;
 * a malformed catalog refuses loudly.
 */
function hasExtensionResources(cfg) {
  return Array.isArray(cfg.resources)
    && cfg.resources.some(resource => resource?.kind === 'extension');
}

export async function resolveConfiguredModel(cfg) {
  if (typeof cfg.authPath !== 'string' || !cfg.authPath) throw new Error('Effective configuration lacks authPath');
  if (typeof cfg.modelsPath !== 'string' || !cfg.modelsPath) throw new Error('Effective configuration lacks modelsPath');
  const models = await ModelRuntime.create({ authPath: cfg.authPath, modelsPath: cfg.modelsPath,
    modelsStorePath: join(dirname(cfg.modelsPath), 'models-cache.json'), allowModelNetwork: false });
  const model = models.getModel(cfg.provider, cfg.model);
  if (!model) {
    const extensionHint = hasExtensionResources(cfg)
      ? '; extension-provided models are not supported by this engine'
      : '';
    throw new Error(`Configured exact model is unavailable on pi-durable: ${cfg.provider}/${cfg.model}${extensionHint}`);
  }
  return { models, model };
}

/** Fields the pinned durable Extension type declares. */
const EXTENSION_KEYS = new Set(['name', 'namespace', 'tools', 'sections', 'hooks', 'wraps', 'tasks']);
/** Names the launcher's own bridge/summary extensions already own. */
const RESERVED_EXTENSION_NAMES = new Set(['mizu', 'mizu-compaction-summary']);

/** One bounded line of an import failure, with no absolute path left. */
function oneLineReason(error, path) {
  let text = String(error?.message ?? error);
  const url = pathToFileURL(path).href;
  text = text.split(url).join(basename(path)).split(path).join(basename(path));
  // Any remaining absolute path keeps only its last component.
  text = text.replace(/(?:file:\/\/)?(?:\/|[A-Za-z]:[\\/])(?:[^\s:'"`,;()[\]{}]+[\\/])*([^\s:'"`,;()[\]{}]+)/g, '$1');
  text = text.split('\n')[0].replace(/\s+/g, ' ').trim();
  return text.length > 240 ? `${text.slice(0, 240)}...` : text;
}

/** Why `extension` is not a pinned durable Extension, or null when it is. */
function extensionProblem(extension) {
  if (!extension || typeof extension !== 'object' || Array.isArray(extension)) {
    return 'extension entry is not an object';
  }
  if (typeof extension.name !== 'string' || !extension.name) return 'extension entry has no name';
  for (const key of Object.keys(extension)) {
    if (!EXTENSION_KEYS.has(key)) return `extension ${extension.name} has unsupported field ${key}`;
  }
  for (const key of ['tools', 'sections', 'hooks', 'wraps', 'tasks']) {
    if (extension[key] !== undefined && !Array.isArray(extension[key])) {
      return `extension ${extension.name} has an invalid ${key}`;
    }
  }
  if (extension.namespace !== undefined
      && (!extension.namespace || typeof extension.namespace !== 'object'
        || Array.isArray(extension.namespace)
        || typeof extension.namespace.name !== 'string' || !extension.namespace.name)) {
    return `extension ${extension.name} has an invalid namespace`;
  }
  for (const tool of extension.tools ?? []) {
    if (!tool || typeof tool !== 'object' || typeof tool.name !== 'string' || !tool.name) {
      return `extension ${extension.name} has an invalid tool`;
    }
  }
  return null;
}

/**
 * Import reviewed durable extension modules, in declared order.
 *
 * Every entry must be a regular file whose bytes still match the declared
 * SHA-256 (Python verified the same digest before launch). A module exports
 * `extensions`: a non-empty array of durable extensions built with the pinned
 * defineExtension API. Ordinary Pi extension modules (default-exported
 * factory functions) are refused: the durable Harness has its own extension
 * API and never runs Pi's resource loader. Refusals name the resource's
 * basename and one reason, never a stack or an absolute path. The caller
 * installs the returned extensions into the registry.
 */
export async function loadExtensionResources(cfg, bridgeToolNames = []) {
  const resources = cfg.resources === undefined ? [] : cfg.resources;
  if (!Array.isArray(resources) || resources.some(resource => !resource
      || typeof resource !== 'object' || Array.isArray(resource) || resource.kind !== 'extension')) {
    throw new Error('Resource kinds are unsupported on pi-durable');
  }
  const names = new Set(RESERVED_EXTENSION_NAMES);
  const toolNames = new Set(bridgeToolNames);
  const loaded = [];
  for (const resource of resources) {
    const path = resource.path;
    if (typeof path !== 'string' || !path) throw new Error('extension: resource entry has no path');
    const file = basename(path);
    const refuse = reason => { throw new Error(`${file}: ${reason}`); };
    if (typeof resource.sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(resource.sha256)) {
      refuse('resource entry has no valid SHA-256 digest');
    }
    let stats;
    try {
      stats = statSync(path);
    } catch {
      refuse('cannot read the resource file');
    }
    if (!stats.isFile()) refuse('resource is not a regular file');
    let bytes;
    try {
      bytes = readFileSync(path);
    } catch {
      refuse('cannot read the resource file');
    }
    if (createHash('sha256').update(bytes).digest('hex') !== resource.sha256) {
      refuse('SHA-256 digest mismatch');
    }
    let module;
    try {
      module = await import(pathToFileURL(path).href);
    } catch (error) {
      refuse(`cannot import the module (${oneLineReason(error, path)})`);
    }
    if (typeof module.default === 'function') {
      refuse('ordinary Pi extension modules are not supported');
    }
    if (!Array.isArray(module.extensions) || !module.extensions.length) {
      refuse('module must export a non-empty extensions array');
    }
    for (const extension of module.extensions) {
      const problem = extensionProblem(extension);
      if (problem) refuse(problem);
      if (RESERVED_EXTENSION_NAMES.has(extension.name)) {
        refuse(`extension name ${extension.name} is reserved`);
      }
      if (names.has(extension.name)) refuse(`duplicate extension name ${extension.name}`);
      names.add(extension.name);
      for (const tool of extension.tools ?? []) {
        if (toolNames.has(tool.name)) refuse(`tool ${tool.name} collides with an installed tool`);
      }
    }
    loaded.push(...module.extensions);
  }
  return loaded;
}

/**
 * Name the bound a shared admission refusal carries.
 *
 * The handshake message names the bound the host was given, so the launcher
 * reports that bound instead of always the request budget. Any other
 * admission failure keeps its own path.
 */
export function boundStatusFor(error) {
  const message = error && typeof error.message === 'string' ? error.message : '';
  if (message.includes('Drain bound refused the provider request')) return 'drain';
  if (message.includes('Per-run provider request budget exhausted')) return 'request_bound';
  return null;
}

/**
 * Refuse a provider without configured credentials.
 *
 * The shared login store and the environment keys are the only sources. A
 * provider with neither never reaches a model: the refusal names the provider
 * instead of the request budget, so a drained unit is not mistaken for a
 * spent budget.
 */
export async function assertProviderAuth(models, provider) {
  const auth = await models.checkAuth(provider).catch(() => undefined);
  if (!auth) throw new Error(`Provider auth is not configured for ${provider}`);
  return auth;
}

export function meterModels(models, hooks) {
  // Guarded provider metering shared by the one-shot submission path.
  // Each entry point is wrapped only when the pinned SDK provides it as a
  // function; a renamed or dropped method fails closed here instead of
  // crashing mid-run on undefined. Not shared with the pi engine's
  // meterRuntime: that wraps the Runtime (model, context, options) facade
  // with pi-virtual admission dedup, while this wraps the Models facade
  // where every stream* call is one provider request.
  if (!hooks || typeof hooks.admit !== 'function' || typeof hooks.report !== 'function') {
    throw new Error('Durable metering requires admit/report hooks');
  }
  const streams = ['stream', 'streamSimple', 'streamDeferred']
    .filter(name => typeof models?.[name] === 'function');
  if (!streams.length) throw new Error('No meterable provider entry point on pi-durable models');
  for (const name of streams) {
    const original = models[name].bind(models);
    models[name] = (...args) => {
      let sequence;
      const source = (async () => { sequence = await hooks.admit(); return original(...args); })();
      const pending = source.then(stream => stream.result()).then(async value => {
        await hooks.report(value?.usage, value, isSummaryRequest(args[1]) ? 'summary' : undefined, args[1]?.messages);
        return value;
      }).then(async value => {
        if (sequence !== undefined) await hooks.done?.(sequence, false);
        return value;
      }, async error => {
        if (sequence !== undefined) await hooks.done?.(sequence, true);
        throw error;
      });
      // The rejection stays visible to result()/iterator consumers; this
      // empty branch only stops an unconsumed stream from crashing the
      // process after the bound already tripped.
      pending.catch(() => {});
      return {
        result: () => pending,
        async *[Symbol.asyncIterator]() {
          const stream = await source;
          yield* stream;
          await pending;
        },
      };
    };
  }
  for (const name of ['classify', 'generateImages']
    .filter(name => typeof models?.[name] === 'function')) {
    const original = models[name].bind(models);
    models[name] = async (...args) => {
      const sequence = await hooks.admit();
      let failed = true;
      try {
        const result = await original(...args);
        await hooks.report(result?.usage, result);
        failed = false;
        return result;
      } finally {
        if (sequence !== undefined) await hooks.done?.(sequence, failed);
      }
    };
  }
}

function fail(message) {
  process.stderr.write(`pi-durable: ${message}\n`);
  process.exit(1);
}

const invokedAsMain = process.argv[1] !== undefined
  && resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (process.argv.includes('--check-contract') && invokedAsMain) {
  const missing = [];
  for (const [name, fn] of [
    ['Harness', Harness?.open], ['createRegistry', createRegistry],
    ['defineExtension', defineExtension], ['defineTool', defineTool],
    ['openNodeSqliteStorage', openNodeSqliteStorage], ['ModelRuntime', ModelRuntime?.create],
    ['hook', hook], ['serializeConversation', serializeConversation],
  ]) if (typeof fn !== 'function') missing.push(name);
  if (!Number.isSafeInteger(DEFAULT_COMPACTION_POLICY?.reserveTokens) || DEFAULT_COMPACTION_POLICY.reserveTokens < 0) {
    missing.push('DEFAULT_COMPACTION_POLICY');
  }
  if (!CompactionTask || CompactionTask?.definition?.name !== 'pi.compaction') missing.push('CompactionTask');
  if (missing.length) fail(`Required durable capability missing: ${missing.join(', ')}`);
  process.stdout.write(JSON.stringify({ contract: 'managed-pi-durable-sdk', backend: 'pi-durable',
    exports: CONTRACT_EXPORTS, inference: 'not_run' }) + '\n');
} else if (invokedAsMain) {
  let cfg;
  try {
    cfg = JSON.parse(readFileSync(process.argv[2], 'utf8'));
  } catch (error) {
    fail(`Cannot read effective configuration: ${error.message}`);
  }
  // Python owns absolute request/wall deadlines and bounded process cleanup.
  // A launcher-wide timer would cancel an admitted child during its join.
  try {
    process.stdout.write(JSON.stringify(await runOnce(cfg)) + '\n');
  } catch (error) {
    fail(error?.message || String(error));
  }
}

/** Build the same bridge tools for the launcher and installed-SDK contracts.
 * Only bridge I/O and finish notification are injectable; result mapping stays here.
 */
export function buildBridgeTools(cfg, bridge, { request: call = request, onFinish = () => {} } = {}) {
  return cfg.tools.map(tool => defineTool({
    name: tool.name,
    description: tool.description,
    parameters: typeSchema(tool.inputSchema),
    execute: async (args) => {
      const result = await call(bridge, tool.operation, args);
      // Pi durable uses output for model-facing blocks (coding Pi uses content).
      if (tool.operation === 'finish') {
        onFinish(result);
        return { output: [{ type: 'text', text: JSON.stringify(result) }], details: result,
          control: { terminate: true } };
      }
      return { output: [{ type: 'text', text: JSON.stringify(result) }], details: result };
    },
  }));
}

/** Preserve only bounded textual settlement detail in the one-shot result.
 * Provider error text is evidence, not a status code; Python pairs it with the
 * unchanged settlement reason for configured error predicates.
 */
function boundedSettlementDetail(value) {
  if (typeof value !== 'string') return undefined;
  let end = 0;
  let characters = 0;
  while (end < value.length && characters < MAX_SETTLEMENT_DETAIL_CHARS) {
    const point = value.codePointAt(end);
    end += point > 0xffff ? 2 : 1;
    characters++;
  }
  return value.slice(0, end);
}

export function settlementFields(settled) {
  const status = settled?.status;
  const detail = boundedSettlementDetail(settled?.detail);
  return {
    status,
    reason: status === 'done' ? null : (settled?.reason ?? 'unanswered'),
    ...(detail === undefined ? {} : { detail }),
  };
}

// Pure agent diff for in-place session updates (unit-tested below).
// Returns the AgentChange that converges the resolved agent to the wanted
// one, or {} when they already agree. Anything uncomparable converges by
// applying the wanted values: the operator's current configuration wins.
export function agentChanges(resolved, wanted) {
  const change = {};
  try {
    if (!resolved || typeof resolved !== 'object') return { ...wanted };
    if (resolved?.model?.provider !== wanted?.model?.provider
        || resolved?.model?.modelId !== wanted?.model?.modelId) {
      change.model = { provider: wanted.model.provider, modelId: wanted.model.modelId };
    }
    if ((resolved?.instructions ?? null) !== (wanted?.instructions ?? null)) {
      change.instructions = wanted.instructions ?? null;
    }
    if ((resolved?.cwd ?? null) !== (wanted?.cwd ?? null)) {
      change.cwd = wanted.cwd ?? null;
    }
    // Tools converge by value (name, description, parameters), not by
    // name alone, so bridge definition drift applies too. Uncomparable
    // shapes converge by applying the current registrations.
    const shape = (tool) => {
      if (!tool || typeof tool !== 'object' || typeof tool.name !== 'string') return null;
      let parameters = null;
      if (tool.parameters !== undefined) {
        try {
          parameters = JSON.stringify(tool.parameters);
        } catch {
          return null;
        }
      }
      return JSON.stringify({ name: tool.name, description: tool.description ?? null, parameters });
    };
    const have = Array.isArray(resolved?.tools) ? resolved.tools.map(shape) : null;
    const want = Array.isArray(wanted?.tools) ? wanted.tools.map(shape) : null;
    if (have === null || want === null
        || have.length !== want.length || have.some((entry, index) => entry === null || entry !== want[index])) {
      change.tools = wanted.tools ?? [];
    }
    if (wanted?.thinkingLevel !== undefined) {
      if (resolved?.thinkingLevel !== wanted.thinkingLevel) change.thinkingLevel = wanted.thinkingLevel;
    } else if (resolved?.thinkingLevel !== undefined && resolved?.thinkingLevel !== null
        && resolved?.thinkingLevel !== 'off') {
      // A removed override clears instead of retaining the old value.
      change.thinkingLevel = null;
    }
  } catch {
    return { ...wanted };
  }
  return change;
}

/** Per-dispatch fallback from cumulative Harness usage snapshots for one model.
 * Only known, monotone counters are returned (tokens: safe integers; cost:
 * finite numbers, both bounded by MAX_SAFE_INTEGER). Missing/malformed reads,
 * counters and regressions stay unknown, not zero. The one known-zero baseline
 * is an absent model in a valid initial models map. Optional counters missing
 * from an existing model are not assumed zero. Unknown fields are ignored.
 */
export function usageDelta(before, after, key) {
  const record = value => value !== null && typeof value === 'object' && !Array.isArray(value);
  if (!record(before?.models) || !record(after?.models)
      || !Object.hasOwn(after.models, key) || !record(after.models[key])) return null;
  const initial = !Object.hasOwn(before.models, key);
  const previous = initial ? {} : before.models[key];
  if (!record(previous)) return null;
  const current = after.models[key];
  const subtract = (old, next, fields, integer) => {
    const result = {};
    const valid = value => typeof value === 'number' && Number.isFinite(value)
      && value >= 0 && value <= Number.MAX_SAFE_INTEGER && (!integer || Number.isSafeInteger(value));
    for (const field of fields) {
      const start = initial ? 0 : (record(old) && Object.hasOwn(old, field) ? old[field] : undefined);
      const end = record(next) && Object.hasOwn(next, field) ? next[field] : undefined;
      if (valid(start) && valid(end) && end >= start) result[field] = end - start;
    }
    return result;
  };
  const delta = subtract(previous, current,
    ['input', 'output', 'cacheRead', 'cacheWrite', 'cacheWrite1h', 'reasoning', 'totalTokens'], true);
  const cost = subtract(previous.cost, current.cost, ['input', 'output', 'cacheRead', 'cacheWrite', 'total'], false);
  if (Object.keys(cost).length) delta.cost = cost;
  return Object.keys(delta).length ? delta : null;
}

/** A rotation generation is not a compaction generation. Pi places the
 * input before generation compacts, even if that input survives the cut.
 * A later head therefore invalidates the entire inherited opening baseline.
 * Never certify a moving transcript (including background compaction). */
export async function openingHead(harness, root, settled, context) {
  if (settled.type !== 'input' || settled.status !== 'done') return null;
  try {
    const live = await harness.snapshot(LiveDoc, root.id, context);
    if (!live || live.run || live.compactions) return null;
    const view = await root.context(context);
    const wake = harness.wake();
    if (wake.active || wake.at !== undefined) return null;
    const head = view.head === undefined ? 0 : view.head.id;
    return Number.isSafeInteger(head) && head >= 0 && head < settled.entry ? head : null;
  } catch {
    return null;
  }
}

/** Validate the current agent before unpausing recovery in the same session. */
export async function submitWithCurrentAgent(harness, agent, input, context, onRoot = null,
  { installed = null } = {}) {
  const root = await harness.root(context, { agent });
  // Host-owned observation hook: the caller gets the live root immediately,
  // before any agent read, resume or submit. Four-argument callers are unchanged.
  if (typeof onRoot === 'function') await onRoot(root);
  const resolved = await root.agent(context);
  let wanted = agent;
  if (installed) {
    // The Harness already resolved the stored selection (an array, or an
    // {add, remove} edit over the installed default) into extension objects:
    // a proper subset of the installed names is a narrower selection. Its
    // tools are exactly what that selection provides. Converging them would
    // persist a tools filter for a selection this run does not own, and the
    // readback could then refuse the resumed session; compare against the
    // resolved agent instead. The stored selection is never written back.
    const selected = new Set(resolved.extensions.map(extension => extension.name));
    if (installed.some(extension => !selected.has(extension.name))) {
      wanted = { ...agent, tools: resolved.tools };
    }
  }
  // Session continuity: model, tools, instructions, and cwd ride the live
  // conversation. A reopened session keeps its stored agent until told
  // otherwise, so apply the current submission's agent when it differs
  // (positional system entries keep prompt caches warm) instead of
  // refusing. New conversations already carry these values from root().
  const change = agentChanges(resolved, wanted);
  if (Object.keys(change).length) {
    await root.configure(change, context);
    // Fail closed: read back the retained conversation before recovery can
    // dispatch any unfinished work.
    const applied = await root.agent(context);
    if (Object.keys(agentChanges(applied, wanted)).length) {
      throw new Error('Durable session kept a stale agent after configure');
    }
  }
  // An unchanged first read is already the convergence check. In either case,
  // do not enable recovered work until current authority is confirmed.
  // Snapshot before resume can dispatch recovered work, not merely before
  // submit. Clone so a mutable provider/SDK result cannot move the baseline.
  let usageBefore = null;
  try { usageBefore = structuredClone(await harness.usage(context)); } catch { /* unknown */ }
  harness.resume(); // continue work a dead process left unfinished
  const submission = await root.submit(input, context);
  return { root, submission, usageBefore };
}

/** Present host-owned check notifications into the running durable session.
 *
 * `seen` is run-local: each id is submitted at most once in this unit. The
 * host keeps the automatic wake ready until _check_steer_delivered confirms a
 * durable submission; a partial batch acknowledges only successful submissions.
 * Report prior notices present in generation separately. Malformed or oversized responses
 * are refused before any submission.
 */
export async function deliverCheckSteer(bridge, root, context, seen = new Set(), {
  request: call = request, pending = new Map(), messages = [],
} = {}) {
  // A submitted steer can miss the next request (finish, compaction or
  // interruption). Confirm only exact user inputs in a completed generation.
  const read = [];
  if (pending.size) {
    for (let i = messages.length - 1; pending.size && i >= 0; i--) {
      const message = messages[i];
      if (message.role !== 'user') continue;
      const content = message.content;
      const text = typeof content === 'string' ? content : content?.length === 1 && content[0].text;
      if (pending.has(text)) {
        read.push(pending.get(text));
        pending.delete(text);
      }
    }
    pending.clear();
  }
  const response = await call(bridge, '_check_steer', read.length ? { read } : {});
  if (!response || typeof response !== 'object' || Array.isArray(response)
      || !Array.isArray(response.messages) || response.messages.length > MAX_STEER_NOTIFICATIONS) {
    throw new Error('Malformed check steer response');
  }
  const notifications = response.messages.map(entry => {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)
        || typeof entry.id !== 'string' || !entry.id || entry.id.length > MAX_STEER_ID_CHARS
        || typeof entry.message !== 'string' || !entry.message
        || Buffer.byteLength(entry.message, 'utf8') > MAX_STEER_MESSAGE_BYTES) {
      throw new Error('Malformed check steer notification');
    }
    return { id: entry.id, message: entry.message };
  });
  const submitted = [];
  const submittedIds = [];
  try {
    for (const { id, message } of notifications) {
      if (seen.has(id)) continue;
      const input = { type: 'input', content: message,
        requestId: 'steer-' + id.slice(0, STEER_REQUEST_ID_CHARS), whenBusy: 'steer' };
      await root.submit(input, context);
      seen.add(id);
      submitted.push(input);
      submittedIds.push(id);
      pending.set(message, id);
    }
  } finally {
    // A later failure must not hide an earlier durable submission. Acknowledge
    // only the ids whose own root.submit resolved; unsubmitted wakes stay ready.
    if (submittedIds.length) {
      await call(bridge, '_check_steer_delivered', { ids: submittedIds });
    }
  }
  return submitted;
}

async function runOnce(cfg) {
  for (const field of ['provider', 'model', 'instructions', 'store', 'requestId', 'prompt', 'cwd']) {
    if (typeof cfg[field] !== 'string' || !cfg[field]) throw new Error(`Effective configuration lacks ${field}`);
  }
  if (!Array.isArray(cfg.tools) || !cfg.tools.length) throw new Error('Effective configuration carries no bridge tools');
  // Live-context bound: operator compaction thresholds ride the Harness
  // policy (read at every resolution, so retuning keeps the conversation).
  // Malformed refuses loudly. Enabled stays true: disabling automatic
  // compaction is not exposed, so live context stays bounded instead of
  // failing at overflow.
  const COMPACTION_MAX = 1073741824;
  const compaction = {};
  if (cfg.compaction !== undefined) {
    if (typeof cfg.compaction !== 'object' || cfg.compaction === null || Array.isArray(cfg.compaction)) {
      throw new Error('Effective configuration carries an invalid compaction policy');
    }
    const keys = Object.keys(cfg.compaction);
    const allowed = ['reserveTokens', 'keepRecentTokens', 'backgroundTokens'];
    if (!keys.length || keys.length > allowed.length || !keys.every(k => allowed.includes(k))) {
      throw new Error('Effective configuration carries an invalid compaction policy');
    }
    for (const key of keys) {
      const value = cfg.compaction[key];
      if (!Number.isSafeInteger(value) || value < 0 || value > COMPACTION_MAX) {
        throw new Error(`Effective configuration carries an invalid compaction policy: ${key}`);
      }
      compaction[key] = value;
    }
  }
  // cacheRetention: fail closed before any bridge/auth work so a malformed
  // profile refuses even offline.
  if (cfg.cacheRetention !== undefined
      && cfg.cacheRetention !== 'none' && cfg.cacheRetention !== 'short'
      && cfg.cacheRetention !== 'long') {
    throw new Error('Effective configuration carries an invalid cacheRetention');
  }
  const summaryOptions = compactionSummaryOptions(cfg);
  if (cfg.engine_tools?.length) throw new Error('Native host tools bypass the OCI bridge');
  const extensionResourcesConfigured = hasExtensionResources(cfg);
  if (cfg.resources?.length && !extensionResourcesConfigured) {
    throw new Error('Resource kinds are unsupported on pi-durable');
  }
  if (cfg.mcp_servers && Object.keys(cfg.mcp_servers).length) throw new Error('MCP servers are unsupported on pi-durable');

  // Exact-model pin over the same source the pi engine uses: Pi's bundled
  // catalog plus the engine directory's models.json, resolved by Pi's own
  // model runtime. An operator-defined model therefore behaves the same on
  // both engines, and an unknown model still refuses loudly.
  const { models, model } = await resolveConfiguredModel(cfg);
  // Resolving first only lets an unavailable pin with any configured
  // extension report the reason instead of a generic resource error. Every
  // remaining resource is now an extension: import it (digest re-verified)
  // before any bridge or Harness work, and install it with the registry.
  const extensionResources = await loadExtensionResources(cfg,
    cfg.tools.map(tool => tool?.name).filter(name => typeof name === 'string'));
  const bridge = JSON.parse(readFileSync(process.env.MIZU_BRIDGE_CONFIG, 'utf8'));
  // Credentials resolve like pi: the shared engine-directory login store
  // (authPath) plus environment API keys. Pi's own file-backed store
  // persists OAuth refreshes under its cross-process lock, so a rotating
  // refresh token is never spent without write-back.
  await assertProviderAuth(models, cfg.provider);

  // Admission + usage metering around every provider call, mirroring the
  // pi engine: one _budget reservation before dispatch, one _model_usage
  // report after. complete* delegate to stream*, so wrapping the three
  // stream entry points meters each provider request exactly once.
  let sequence = 0;
  let requests = 0;
  let boundTripped = false;
  let drainTripped = false;
  let submission = null;
  let activeRoot = null;
  const steerSeen = new Set();
  const observations = [];
  // Steer lands at a model turn boundary. The host records wake delivery only
  // after a confirmed submission, so a delivery failure leaves the automatic
  // wake ready: never fail the model unit or disturb usage/admission accounting.
  const pending = new Map();
  async function steerTurnBoundary(messages) {
    if (!activeRoot) return;
    try {
      await deliverCheckSteer(bridge, activeRoot, context, steerSeen, { pending, messages });
    } catch (error) {
      process.stderr.write(`pi-durable: check steer delivery failed: ${error?.message ?? error}\n`);
    }
  }
  async function admit() {
    const admittedSequence = ++sequence;
    try {
      await request(bridge, '_budget', { sequence: admittedSequence });
    } catch (error) {
      // The single per-unit spend bound (requests_per_run) is reached:
      // stop Harness work instead of running unbounded inside one
      // submission. wait() below settles the aborted submission; the flag
      // maps it to request_bound. Any other admission failure keeps its
      // own path (a daily-budget refusal still defers via admission_wait).
      const status = boundStatusFor(error);
      if (!boundTripped && status) {
        boundTripped = true;
        // The bound kind travels with the shared handshake, so the result
        // names the bound the host was given instead of always the request
        // budget.
        drainTripped = status === 'drain';
        try { if (submission) await submission.abort(context); } catch {}
      }
      throw error;
    }
    requests++;
    return admittedSequence;
  }
  async function reportUsage(usage, shape, purpose, messages) {
    if (usage) {
      observations.push({ provider: shape?.provider ?? cfg.provider, model: shape?.model ?? cfg.model,
        thinkingLevel: shape?.thinkingLevel ?? cfg.thinkingLevel ?? null });
      await request(bridge, '_model_usage', { sequence: ++sequence, usage,
        model: { provider: cfg.provider, model: cfg.model, thinkingLevel: cfg.thinkingLevel ?? null, purpose } });
    }
    if (!purpose && messages && !['aborted', 'error'].includes(shape?.stopReason)) await steerTurnBoundary(messages);
  }
  meterModels(models, { admit, report: reportUsage,
    done: (sequence, failed = false) => request(bridge, '_request_done', { sequence, failed }) });

  // Bridge tools as one durable extension. Intent commits before execute;
  // interrupted executions are never rerun (replay unsafe default), so an
  // uncertain side effect surfaces as `interrupted`, never a blind repeat.
  let finishCalled = false;
  let sealed = null;
  const tools = buildBridgeTools(cfg, bridge, { onFinish: result => {
    finishCalled = true;
    sealed = result;
  } });
  const registry = createRegistry();
  registry.install(defineExtension({ name: 'mizu', tools }));
  const customHooks = extensionResources.some(ext => ext.hooks?.some(({ handlers }) =>
    handlers.beforeRequest || handlers.beforeProviderRequest));
  registry.install(defineExtension({ name: 'mizu-compaction-summary',
    hooks: [hook(CompactionTask, { beforeCompact: createBeforeCompactHook({
      model, thinkingLevel: cfg.thinkingLevel, customHooks, ...summaryOptions }) })] }));
  for (const extension of extensionResources) registry.install(extension);
  // Enable the loaded extensions' tools beside the bridge tools. The map
  // matches registry composition: a later tool of the same name replaces the
  // earlier one in place, so the enabled list has one entry per name in
  // first-declared order.
  const enabled = new Map(tools.map(tool => [tool.name, tool]));
  for (const extension of extensionResources) {
    for (const tool of extension.tools ?? []) enabled.set(tool.name, tool);
  }
  const enabledTools = [...enabled.values()];

  const storage = await openNodeSqliteStorage(cfg.store);
  const context = BACKGROUND_CONTEXT;
  // cacheRetention: profile stream preference passed natively as
  // settings.stream.cacheRetention (HarnessSettings.stream is read live at
  // every resolution, so retuning keeps the same store). Unset omits the
  // field so the engine/provider default applies (validated above).
  const cacheRetention = cfg.cacheRetention;
  // progress.persistWithinMs stays unset: Pi's 1,000 ms default batches
  // partial-answer and running-tool commits. A crash can lose up to about a
  // second of streamed content, but this one-shot launcher reports provider
  // usage when a stream completes, so deferral adds no accounting gap beyond
  // the existing crash boundary. Setting 0 would multiply storage commits.
  const settings = { compaction };
  if (cacheRetention !== undefined) settings.stream = { cacheRetention };
  const harness = await Harness.open(storage, { models, registry, settings }, context);
  try {
    // Agent tools take the installed tool registrations (not bare names);
    // the registry holds the same objects installed above.
    const agent = { model: { provider: cfg.provider, modelId: cfg.model },
      tools: enabledTools, instructions: cfg.instructions, cwd: cfg.cwd };
    if (cfg.thinkingLevel) agent.thinkingLevel = cfg.thinkingLevel;
    // Only a run that configured extension resources touches the stored
    // extension selection; otherwise resume behaves exactly as before.
    const installed = extensionResources.length ? registry.snapshot().installed() : null;
    const { root, submission: currentSubmission, usageBefore } = await submitWithCurrentAgent(harness, agent,
      { type: 'input', content: cfg.prompt, requestId: cfg.requestId }, context,
      root => { activeRoot = root; }, { installed });
    submission = currentSubmission;
    const settled = await submission.wait(context);
    if (boundTripped) {
      const usage = await harness.usage(context).catch(() => null);
      const reason = drainTripped
        ? 'Drain bound refused the provider request'
        : 'Per-run provider request budget exhausted';
      return { durable_result: true, status: drainTripped ? 'drain' : 'request_bound', reason,
        finish_called: finishCalled, sealed, requests, observed: observations,
        usage: usageDelta(usageBefore, usage, `${cfg.provider}/${cfg.model}`),
        usage_models: Object.keys(usage?.models ?? {}), answer: null };
    }
    const usage = await harness.usage(context);
    const key = `${cfg.provider}/${cfg.model}`;
    let answer = null;
    if (settled.status === 'done' && settled.type === 'input' && settled.answer !== undefined) {
      try {
        const entry = await root.commit(tx => tx.entry(AssistantEntry, settled.answer), context);
        const text = JSON.stringify(entry?.model ?? entry ?? null);
        answer = text.length > 4096 ? text.slice(0, 4096) : text;
      } catch {
        answer = null; // transcript stays in storage; evidence stays bounded
      }
    }
    return { durable_result: true, ...settlementFields(settled),
      // Per-request hooks rewrite only the request they name; they never
      // move stored entries, so they do not weaken head certification.
      openingHead: cfg.observeOpening && finishCalled
        ? await openingHead(harness, root, settled, context) : null,
      finish_called: finishCalled, sealed,
      requests, observed: observations,
      usage: usageDelta(usageBefore, usage, key),
      usage_models: Object.keys(usage?.models ?? {}), answer };
  } finally {
    await harness.close(context).catch(() => {});
  }
}
