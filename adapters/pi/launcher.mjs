/** Managed current SDK entry point. stdout belongs exclusively to runRpcMode. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { ModelRuntime, SettingsManager, SessionManager, createAgentSession,
  createAgentSessionRuntime, createAgentSessionServices, createCodemodeExtension,
  createToolSearchExtension, createMcpExtension, runRpcMode, convertToLlm, serializeConversation } from '@earendil-works/pi-coding-agent';
import { register } from './register.mjs';
import { extensionFactories, sessionToolSelection } from './extension-factories.mjs';
import { meterRuntime, installReselection, modelAuthority } from './model-runtime.mjs';
import { catalog } from './catalog.mjs';
import { resolveCompactionSummaryInstructions } from './compaction-summary.mjs';

if (process.argv.includes('--check-contract')) {
  const checked = { 'ModelRuntime': ModelRuntime.create, 'createAgentSession': createAgentSession,
    'createAgentSessionRuntime': createAgentSessionRuntime, 'runRpcMode': runRpcMode,
    'createMcpExtension': createMcpExtension, 'convertToLlm': convertToLlm,
    'serializeConversation': serializeConversation };
  for (const fn of Object.values(checked)) {
    if (typeof fn !== 'function') throw new Error('Required SDK capability missing');
  }
  process.stdout.write(JSON.stringify({ contract: 'managed-pi-sdk', exports: Object.keys(checked),
    inference: 'not_run' })+'\n');
} else if (process.argv[2] === '--model-catalog') {
  // Extension/provider diagnostics are untrusted and can contain secrets. Only
  // the bounded catalog projection is returned on this operator control path.
  const stdout = process.stdout.write;
  let report;
  process.stdout.write = process.stderr.write = () => true;
  try {
    report = await catalog(JSON.parse(readFileSync(process.argv[3], 'utf8')));
  } catch {
    report = { status: 'error', error: 'provider_setup_failed', inference: 'not_run' };
  }
  // Keep diagnostics suppressed for late provider callbacks too.
  stdout.call(process.stdout, JSON.stringify(report)+'\n');
} else {
  const cfg = JSON.parse(readFileSync(process.argv[2], 'utf8'));
  const bridge = JSON.parse(readFileSync(process.env.MIZU_BRIDGE_CONFIG, 'utf8'));
  bridge.engine_tools = cfg.engine_tools;
  // cacheRetention: pi-coding-agent createAgentSession exposes no per-session knob, but
  // pi-ai honors PI_CACHE_RETENTION=long via resolveCacheRetention. The profile is
  // authoritative: 'long' sets the supported env channel, anything else clears it so
  // the Pi default (short) applies. 'none' therefore degrades to the Pi default on
  // pi (the SDK exposes no per-session none here); pi-durable passes all three natively.
  if (cfg.options?.cacheRetention === 'long') process.env.PI_CACHE_RETENTION = 'long';
  else delete process.env.PI_CACHE_RETENTION;
  const modelRuntime = await ModelRuntime.create({ authPath: join(cfg.agentDir, 'auth.json'),
    modelsPath: join(cfg.agentDir, 'models.json'), modelsStorePath: join(cfg.agentDir, 'models-cache.json'),
    allowModelNetwork: false });
  const authority = cfg.reselection ? modelAuthority() : null;
  const meter = meterRuntime(modelRuntime, bridge, undefined, model => authority?.check(model));
  if (cfg.resources.some(r => !['extension','skill','prompt','theme'].includes(r.kind))) throw new Error('Unsupported Pi resource kind');
  // Operator compaction summary focus: bounded plain text, absent keeps the
  // generic host-driven default. Invalid fails closed before any auth or
  // model work; the mizu extension hook below supplies the custom
  // model-written summary through the metered runtime.
  resolveCompactionSummaryInstructions(cfg.options?.compaction_summary_instructions);
  const factories = extensionFactories(cfg, bridge, { register, createCodemodeExtension, createToolSearchExtension, createMcpExtension });
  // The SDK sends its session id as the provider prompt_cache_key and names the
  // transcript file after it. cacheKey (a digest stable per project, role,
  // profile and model) makes units that share a prefix share one cache
  // partition; each unit still has its own session directory and file, and a
  // resumed session keeps the id of its file.
  const manager = cfg.resume ? SessionManager.open(cfg.resume, cfg.sessionDir, cfg.cwd)
    : SessionManager.create(cfg.cwd, cfg.sessionDir, cfg.cacheKey ? { id: cfg.cacheKey } : undefined);
  const runtime = await createAgentSessionRuntime(async ({ cwd, agentDir, sessionManager }) => {
    const settingsManager = SettingsManager.inMemory(cfg.options.settings ?? {});
    const paths = kind => cfg.resources.filter(r => r.kind === kind).map(r => r.path);
    const services = await createAgentSessionServices({ cwd, agentDir, settingsManager, modelRuntime, resourceLoaderOptions: {
      noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
      additionalExtensionPaths: paths('extension'), additionalSkillPaths: paths('skill'),
      additionalPromptTemplatePaths: paths('prompt'), additionalThemePaths: paths('theme'),
      extensionFactories: factories, systemPrompt: cfg.systemPrompt } });
    const extensionErrors = services.resourceLoader.getExtensions().errors;
    services.diagnostics.push(...services.resourceLoader.getSkills().diagnostics,
      ...services.resourceLoader.getPrompts().diagnostics, ...services.resourceLoader.getThemes().diagnostics);
    if (extensionErrors.length || services.diagnostics.some(item => item.type === 'error')) {
      throw new Error(JSON.stringify({ message: 'Pi resource/provider setup failed', extensionErrors, diagnostics: services.diagnostics }));
    }
    const resourceLoader = services.resourceLoader;
    const model = modelRuntime.getModel(cfg.provider, cfg.model);
    if (!model) throw new Error('Configured exact model is unavailable');
    const result = await createAgentSession({ cwd, agentDir, modelRuntime, model,
      ...sessionToolSelection(cfg, bridge), settingsManager, sessionManager, resourceLoader });
    if (result.modelFallbackMessage) throw new Error('Session resume changed the selected model');
    if (cfg.reselection) await installReselection(result.session, modelRuntime, cfg, bridge, authority);
    result.session.subscribe(event => {
      if (event.type === 'agent_settled') meter.flush().catch(error => { process.stderr.write(String(error)); process.exitCode = 1; });
    });
    return { ...result, services, diagnostics: services.diagnostics };
  }, { cwd: cfg.cwd, agentDir: cfg.agentDir, sessionManager: manager });
  await runRpcMode(runtime);
}
