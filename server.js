import express from 'express';
import dotenv from 'dotenv';
import swaggerUi from 'swagger-ui-express';
import swaggerJsdoc from 'swagger-jsdoc';
import { OBSWebSocket, EventSubscription } from 'obs-websocket-js';
import { readFileSync, writeFileSync } from 'fs';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { request as httpsRequest } from 'https';
import { request as httpRequest } from 'http';

// Self-contained: all config (port, OBS address/password, target input) lives in
// this project's own .env, like the sibling YoloboxApi project.
dotenv.config();

const app = express();
const PORT = process.env.PORT || 4015;
const OBS_WS_ADDRESS = process.env.OBS_WS_ADDRESS || 'ws://127.0.0.1:4455';
const OBS_WS_PASSWORD = process.env.OBS_WS_PASSWORD || undefined;
const RECONNECT_INTERVAL = parseInt(process.env.RECONNECT_INTERVAL || '5000', 10);
// Where a change in OBS is pushed to (POST /api/obs/event). Self-signed cert, so not verified.
const STUDIOMATE_URL = process.env.STUDIOMATE_URL || 'https://127.0.0.1:4000';

// ============================================================================
// OBS connection + state
// ============================================================================

const obs = new OBSWebSocket();
let isObsConnected = false;
let isConnecting = false;

// The single projector StudioMate manages (OBS tab → Projectors / preview screen).
// OBS WebSocket has no GetProjectorList, so we track what we opened ourselves to
// avoid stacking duplicate windows. Cleared on disconnect (the windows are gone then).
let managedProjector = null; // { monitorIndex, sourceName } | null

// ── Master switch ───────────────────────────────────────────────────────────
// `enabled` is the user-controlled master switch (the OFF/ON button in the app).
// When OFF, ObsApi makes ZERO OBS traffic: no connect, no reconnect loop, no ping.
// Persisted to state.json so it survives restarts; defaults OFF on first run.
const STATE_FILE = join(dirname(fileURLToPath(import.meta.url)), 'state.json');
let masterEnabled = false;
try {
  masterEnabled = !!JSON.parse(readFileSync(STATE_FILE, 'utf8')).enabled;
} catch { /* no state file yet — default OFF */ }

function persistMaster() {
  try { writeFileSync(STATE_FILE, JSON.stringify({ enabled: masterEnabled })); } catch { /* ignore */ }
}

// Why the last connect attempt failed. Without this the reconnect loop swallows every
// error and /api/obs/status reports a bare connected:false — a wrong password, a firewalled
// port and "OBS isn't running" all look identical to the caller. Cleared on a good connect.
let lastError = null; // { reason, message, code, at } | null

// obs-websocket-js rejects with a WebSocket close code: 4009 is a bad password, 4008 a
// missing one. Anything at the socket layer (ECONNREFUSED) means nothing is listening.
function classifyConnectError(e) {
  const code = e?.code;
  if (code === 4009 || code === 4008 || /auth/i.test(e?.message ?? '')) {
    return { reason: 'auth', message: 'Authentication failed — OBS_WS_PASSWORD in ObsApi/.env does not match OBS (Tools → WebSocket Server Settings)' };
  }
  if (/ECONNREFUSED|ENOTFOUND|EHOSTUNREACH|timed? ?out/i.test(e?.message ?? '')) {
    return { reason: 'unreachable', message: `No WebSocket server at ${OBS_WS_ADDRESS} — is OBS running with its WebSocket Server enabled?` };
  }
  return { reason: 'error', message: e?.message ?? String(e) };
}

async function connectOBS() {
  if (!masterEnabled || isObsConnected || isConnecting) return;
  isConnecting = true;
  try {
    await obs.connect(OBS_WS_ADDRESS, OBS_WS_PASSWORD);
    isObsConnected = true;
    lastError = null;
    console.log(`[OBS] Connected to ${OBS_WS_ADDRESS}`);
    void checkCanvas('connect');
  } catch (e) {
    isObsConnected = false;
    const { reason, message } = classifyConnectError(e);
    lastError = { reason, message, code: e?.code ?? null, at: new Date().toISOString() };
    console.error(`[OBS] Connection failed (${reason}): ${message}`);
    if (masterEnabled) setTimeout(connectOBS, RECONNECT_INTERVAL);
  } finally {
    isConnecting = false;
  }
}

obs.on('ConnectionOpened', () => { isObsConnected = true; });
obs.on('ConnectionClosed', () => {
  isObsConnected = false;
  managedProjector = null; // projector windows close with OBS
  if (!masterEnabled) return; // master OFF → intentional disconnect, don't reconnect
  console.warn(`[OBS] Connection closed. Reconnecting in ${RECONNECT_INTERVAL}ms...`);
  setTimeout(connectOBS, RECONNECT_INTERVAL);
});

// A request to a half-dead OBS never settles. The socket stays ESTABLISHED — a second obs64
// that lost its window, an OBS blocked on a modal dialog — so nothing closes it, obs.call sits
// pending for ever, and every caller (including the ping below) hangs with it: status keeps
// reporting connected:true while StudioMate times out on "OBS relay unavailable".
// Every call therefore races a timeout, and a timeout is treated as a dead connection: tear the
// socket down and reconnect, which lands on whichever OBS is actually listening now.
const CALL_TIMEOUT = parseInt(process.env.OBS_CALL_TIMEOUT || '8000', 10);
const rawCall = obs.call.bind(obs);

function dropConnection(why) {
  if (!isObsConnected) return;
  console.warn(`[OBS] ${why} — dropping the socket and reconnecting.`);
  isObsConnected = false;
  managedProjector = null;
  lastError = { reason: 'timeout', message: why, code: null, at: new Date().toISOString() };
  obs.disconnect().catch(() => {});
  if (masterEnabled) setTimeout(connectOBS, 1000);
}

obs.call = (type, args) => {
  let timer;
  return Promise.race([
    rawCall(type, args),
    new Promise((_, reject) => {
      timer = setTimeout(() => {
        const why = `${type} timed out after ${CALL_TIMEOUT}ms`;
        dropConnection(why);
        reject(new Error(why));
      }, CALL_TIMEOUT);
    }),
  ]).finally(() => clearTimeout(timer));
};

// ── Canvas watcher: OBS's video settings, pushed to StudioMate when they change ─────────────
// Event-driven, never polled. obs-websocket v5 has no VideoSettingsChanged event, but the canvas
// is a PROFILE setting, so the events it does send — CurrentProfileChanged, and
// CurrentSceneCollectionChanged for a collection that carries its own profile — are the moments it
// can have changed; the connect itself is the other one. Each reads GetVideoSettings once, and a
// change in base or output size (or the first read of a connection) is POSTed to StudioMate.
// A resolution edited in Settings → Video inside the SAME profile emits nothing and is not seen
// until the next of those events.
let lastCanvas = null; // { baseWidth, baseHeight, outputWidth, outputHeight, fps } | null
let canvasBusy = false;

function canvasOf(v) {
  return {
    baseWidth: v.baseWidth, baseHeight: v.baseHeight,
    outputWidth: v.outputWidth, outputHeight: v.outputHeight,
    fps: v.fpsDenominator ? v.fpsNumerator / v.fpsDenominator : null,
  };
}
const sameCanvas = (a, b) => !!a && !!b && a.baseWidth === b.baseWidth && a.baseHeight === b.baseHeight
  && a.outputWidth === b.outputWidth && a.outputHeight === b.outputHeight;

function pushStudioMate(event, data) {
  const url = new URL('/api/obs/event', STUDIOMATE_URL);
  const body = JSON.stringify({ event, ...data, at: new Date().toISOString() });
  const req = (url.protocol === 'https:' ? httpsRequest : httpRequest)(url, {
    method: 'POST', agent: false, rejectUnauthorized: false, timeout: 3000,
    headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) },
  }, res => {
    res.resume();
    if (res.statusCode >= 300) console.warn(`[OBS] StudioMate answered ${res.statusCode} to ${event}`);
  });
  req.on('timeout', () => req.destroy(new Error('timeout')));
  // A StudioMate that is away (it restarts on every server edit) reads the canvas back from
  // /api/obs/video-settings when it returns, so a lost push is not a lost fact.
  req.on('error', e => console.warn(`[OBS] Could not push ${event} to StudioMate at ${STUDIOMATE_URL}: ${e.message}`));
  req.end(body);
}

async function checkCanvas(reason) {
  if (!isObsConnected || canvasBusy) return;
  canvasBusy = true;
  try {
    const next = canvasOf(await obs.call('GetVideoSettings'));
    if (sameCanvas(lastCanvas, next)) return;
    const initial = !lastCanvas;
    lastCanvas = next;
    console.log(`[OBS] Canvas ${next.baseWidth}×${next.baseHeight} → output ${next.outputWidth}×${next.outputHeight} @${next.fps ?? '?'}fps (${reason})`);
    pushStudioMate('VideoSettingsChanged', { ...next, reason, initial });
  } catch { /* a dead socket is already handled by the call wrapper */ }
  finally { canvasBusy = false; }
}
obs.on('ConnectionClosed', () => { lastCanvas = null; });
obs.on('CurrentProfileChanged', () => { void checkCanvas('profile'); });
obs.on('CurrentSceneCollectionChanged', () => { void checkCanvas('scene-collection'); });

// ── Audio switches: OBS's own events, pushed the moment they change ─────────────────────────
// StudioMate writes an input's mute and monitoring type and then reads them back only when
// something asks, so a change made in the OBS mixer left the desk rendering a stale copy — and a
// guest could be live to the audience and silent at the desk with nothing on screen saying so
// (BUG-1728, BUG-1729). obs-websocket emits both of these, so nothing polls and nothing has to be
// installed in OBS. They fire for OUR OWN writes too; that is wanted — the echo is the
// acknowledgement that OBS took what StudioMate asked for.
obs.on('InputMuteStateChanged', d => {
  pushStudioMate('InputMuteStateChanged', { inputName: d.inputName, inputUuid: d.inputUuid, muted: !!d.inputMuted });
});
obs.on('InputAudioMonitorTypeChanged', d => {
  pushStudioMate('InputAudioMonitorTypeChanged', { inputName: d.inputName, inputUuid: d.inputUuid, monitorType: d.monitorType });
});
// Track 1 is the mix the stream carries. Off it, a source is audible in the room and to nobody
// watching — the same split as a monitoring type of NONE, from the other side, and just as silent
// about itself. `inputAudioTracks` is the whole map, so it is passed through as OBS sends it.
obs.on('InputAudioTracksChanged', d => {
  pushStudioMate('InputAudioTracksChanged', { inputName: d.inputName, inputUuid: d.inputUuid, tracks: d.inputAudioTracks });
});

// Proactive ping — detects silent disconnects that don't fire ConnectionClosed.
// Skipped entirely while the master switch is OFF (no OBS traffic).
setInterval(async () => {
  if (!masterEnabled || !isObsConnected) return;
  try {
    await obs.call('GetVersion');
  } catch {
    console.warn('[OBS] Ping failed — marking disconnected and reconnecting.');
    dropConnection('ping failed');
  }
}, 30_000);

// Apply the master switch: ON → connect; OFF → disconnect and go quiet.
async function setMasterEnabled(enabled) {
  if (enabled === masterEnabled) {
    if (enabled && !isObsConnected && !isConnecting) connectOBS();
    return;
  }
  masterEnabled = enabled;
  persistMaster();
  if (enabled) {
    console.log('[OBS] Master switch ON — connecting.');
    connectOBS();
  } else {
    console.log('[OBS] Master switch OFF — disconnecting and going quiet.');
    try { await obs.disconnect(); } catch { /* ignore */ }
    isObsConnected = false;
    managedProjector = null;
  }
}

// ============================================================================
// Helpers (ported from StudioMate server/src/obsUtils.ts)
// ============================================================================

async function findSourceSceneItem(sourceName) {
  async function search(name, isGroup = false) {
    try {
      const data = isGroup
        ? await obs.call('GetGroupSceneItemList', { sceneName: name })
        : await obs.call('GetSceneItemList', { sceneName: name });
      const match = data.sceneItems.find((i) => i.sourceName === sourceName);
      if (match) return { item: match, locationScene: name };
      for (const item of data.sceneItems) {
        if (item.isGroup) {
          const deep = await search(item.sourceName, true);
          if (deep) return deep;
        } else if (item.sourceType === 'OBS_SOURCE_TYPE_SCENE') {
          const deep = await search(item.sourceName, false);
          if (deep) return deep;
        }
      }
    } catch { /* ignore */ }
    return null;
  }
  try {
    const { currentProgramSceneName } = await obs.call('GetCurrentProgramScene');
    let result = await search(currentProgramSceneName);
    if (!result) {
      const { scenes } = await obs.call('GetSceneList');
      for (const scene of scenes) {
        const n = scene.sceneName;
        if (n === currentProgramSceneName) continue;
        result = await search(n);
        if (result) break;
      }
    }
    if (result) return { sceneName: result.locationScene, itemId: result.item.sceneItemId };
  } catch { /* ignore */ }
  return null;
}

async function getSourceEnabled(sourceName) {
  const found = await findSourceSceneItem(sourceName);
  if (!found) return null;
  try {
    const { sceneItemEnabled } = await obs.call('GetSceneItemEnabled', {
      sceneName: found.sceneName,
      sceneItemId: found.itemId,
    });
    return sceneItemEnabled;
  } catch {
    return null;
  }
}

async function setSourceEnabled(sourceName, enabled) {
  const found = await findSourceSceneItem(sourceName);
  if (!found) return false;
  await obs.call('SetSceneItemEnabled', {
    sceneName: found.sceneName,
    sceneItemId: found.itemId,
    sceneItemEnabled: enabled,
  });
  return true;
}

async function getBrowserSources() {
  try {
    const { inputs } = await obs.call('GetInputList');
    return inputs.filter((i) => i.inputKind === 'browser_source').map((i) => i.inputName);
  } catch {
    return [];
  }
}

async function cycleBrowserSource(inputName, url, css) {
  await setSourceEnabled(inputName, false);
  await obs.call('SetInputSettings', {
    inputName,
    inputSettings: { url, ...(css ? { css } : {}) },
  });
  await new Promise((r) => setTimeout(r, 200));
  await setSourceEnabled(inputName, true);
}

// ============================================================================
// Express + Swagger
// ============================================================================

app.use(express.json());

const swaggerSpec = swaggerJsdoc({
  definition: {
    openapi: '3.0.0',
    info: {
      title: 'StudioMate OBS Control API',
      version: '1.0.0',
      description: 'REST relay over the OBS WebSocket (obs-websocket v5). Owns the single OBS connection for StudioMate; the main server calls these endpoints instead of connecting to OBS directly.',
    },
    servers: [{ url: `http://localhost:${PORT}`, description: 'Local' }],
  },
  apis: ['./server.js'],
});
app.use('/api/doc', swaggerUi.serve, swaggerUi.setup(swaggerSpec));

// Guard: fail fast with 503 when OBS isn't connected.
function requireObs(res) {
  if (!isObsConnected) {
    res.status(503).json({ success: false, error: 'OBS not connected' });
    return false;
  }
  return true;
}

/**
 * @swagger
 * /api/obs/source/screenshot:
 *   get:
 *     summary: Capture a base64 screenshot of a source/scene (rendered with its filters)
 *     parameters:
 *       - in: query
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: query
 *         name: width
 *         schema: { type: integer }
 *       - in: query
 *         name: quality
 *         description: JPEG quality 1-100 (OBS default when omitted)
 *         schema: { type: integer }
 *     responses:
 *       200: { description: "{ imageData: data:image/png;base64,... }" }
 */
app.get('/api/obs/source/screenshot', async (req, res) => {
  const sourceName = String(req.query.sourceName || '');
  if (!sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const params = { sourceName, imageFormat: String(req.query.format || 'png') };
    if (req.query.width) params.imageWidth = Math.max(8, Math.min(4096, Number(req.query.width)));
    if (req.query.height) params.imageHeight = Math.max(8, Math.min(4096, Number(req.query.height)));
    if (req.query.quality) params.imageCompressionQuality = Math.max(1, Math.min(100, Number(req.query.quality)));
    const { imageData } = await obs.call('GetSourceScreenshot', params);
    res.json({ success: true, imageData });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/status:
 *   get:
 *     summary: OBS connection status
 *     responses:
 *       200:
 *         description: Connection state
 *         content:
 *           application/json:
 *             schema:
 *               type: object
 *               properties:
 *                 success: { type: boolean, example: true }
 *                 connected: { type: boolean, example: true }
 *                 enabled: { type: boolean, example: true }
 *                 address: { type: string, example: 'ws://127.0.0.1:4455' }
 *                 lastError:
 *                   nullable: true
 *                   description: Why the last connect attempt failed (null once connected)
 *                   type: object
 *                   properties:
 *                     reason: { type: string, enum: [auth, unreachable, error], example: auth }
 *                     message: { type: string }
 *                     code: { type: integer, nullable: true, example: 4009 }
 *                     at: { type: string, format: date-time }
 */
app.get('/api/obs/status', (_req, res) => {
  res.json({
    success: true,
    connected: isObsConnected,
    enabled: masterEnabled,
    address: OBS_WS_ADDRESS,
    lastError: isObsConnected ? null : lastError,
  });
});

// ── Aitum Vertical canvas recording (separate output from OBS's main record) ──
// The vertical "Record" button belongs to the Aitum Vertical Canvas plugin, not OBS core,
// so it is only reachable through a plugin vendor request — obs-websocket's StartRecord
// controls the main (horizontal) canvas and never touches this output.
const AITUM_VERTICAL = 'aitum-vertical-canvas';
const VERTICAL_REC_REQUEST = { start: 'start_recording', stop: 'stop_recording', toggle: 'toggle_recording' };

/**
 * @swagger
 * /api/obs/vertical/record:
 *   post:
 *     summary: Start/stop/toggle the Aitum Vertical canvas recording
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [action]
 *             properties:
 *               action: { type: string, enum: [start, stop, toggle] }
 *     responses:
 *       200: { description: "{ success, action, responseData }" }
 *       400: { description: Bad action }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/vertical/record', async (req, res) => {
  if (!requireObs(res)) return;
  const { action } = req.body || {};
  const requestType = VERTICAL_REC_REQUEST[action];
  if (!requestType) return res.status(400).json({ success: false, error: 'action must be start|stop|toggle' });
  try {
    const r = await obs.call('CallVendorRequest', { vendorName: AITUM_VERTICAL, requestType, requestData: {} });
    res.json({ success: true, action, responseData: r?.responseData ?? null });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/vertical/record:
 *   get:
 *     summary: Aitum Vertical canvas recording status
 *     responses:
 *       200: { description: "{ success, recording, responseData }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/vertical/record', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const r = await obs.call('CallVendorRequest', { vendorName: AITUM_VERTICAL, requestType: 'status', requestData: {} });
    const d = r?.responseData ?? {};
    res.json({ success: true, recording: !!(d.recording ?? d.recording_active ?? d.outputActive), responseData: d });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ── StudioCall Stage visibility (the StudioCallObs plugin's vendor requests) ──
// The Stage source draws two regions: the speakers grid, and the speaking spot talkers fly out to.
// grid=false fades the grid out; stage=false keeps talkers in the grid. Both persist in the plugin.
const STUDIOCALL = 'studiocall';

/**
 * @swagger
 * /api/obs/studiocall/stage:
 *   get:
 *     summary: Is the StudioCall Stage's grid shown, and is its speaking spot in use?
 *     responses:
 *       200: { description: "{ success, grid, stage }" }
 *       503: { description: OBS not connected }
 *   post:
 *     summary: Show/hide the StudioCall Stage's grid and speaking spot (an omitted field is left alone)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             properties:
 *               grid: { type: boolean }
 *               stage: { type: boolean }
 *     responses:
 *       200: { description: "{ success, grid, stage } after the change" }
 *       400: { description: Neither grid nor stage given as a boolean }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/studiocall/stage', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const r = await obs.call('CallVendorRequest', { vendorName: STUDIOCALL, requestType: 'GetStageVisibility', requestData: {} });
    const d = r?.responseData ?? {};
    res.json({ success: true, grid: !!d.grid, stage: !!d.stage });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.post('/api/obs/studiocall/stage', async (req, res) => {
  if (!requireObs(res)) return;
  const requestData = {};
  for (const k of ['grid', 'stage']) if (typeof req.body?.[k] === 'boolean') requestData[k] = req.body[k];
  if (!Object.keys(requestData).length) return res.status(400).json({ success: false, error: 'give grid and/or stage as booleans' });
  try {
    const r = await obs.call('CallVendorRequest', { vendorName: STUDIOCALL, requestType: 'SetStageVisibility', requestData });
    const d = r?.responseData ?? {};
    res.json({ success: true, grid: !!d.grid, stage: !!d.stage });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ── Streaming output (the show leaves from OBS, not the RODECaster) ──────────
// OBS core's own stream output, i.e. the RTMP leg to YouTube. Separate from the record output
// and from the Aitum vertical canvas above: stopping this is what takes the show off air.

const STREAM_REQUEST = { start: 'StartStream', stop: 'StopStream', toggle: 'ToggleStream' };

/**
 * @swagger
 * /api/obs/stream:
 *   get:
 *     summary: Is OBS streaming, and for how long?
 *     responses:
 *       200: { description: "{ success, active, reconnecting, timecode, durationMs, bytes, skippedFrames, totalFrames }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/stream', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const d = await obs.call('GetStreamStatus');
    res.json({
      success: true,
      active: !!d.outputActive,
      reconnecting: !!d.outputReconnecting,
      timecode: d.outputTimecode ?? null,
      durationMs: d.outputDuration ?? 0,
      bytes: d.outputBytes ?? 0,
      skippedFrames: d.outputSkippedFrames ?? 0,
      totalFrames: d.outputTotalFrames ?? 0,
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/stream:
 *   post:
 *     summary: Start/stop/toggle the OBS stream output
 *     description: Already being in the asked-for state is not an error — the response says `changed:false` so a second press is a no-op rather than a 500.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [action]
 *             properties:
 *               action: { type: string, enum: [start, stop, toggle] }
 *     responses:
 *       200: { description: "{ success, action, active, changed }" }
 *       400: { description: Bad action }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/stream', async (req, res) => {
  if (!requireObs(res)) return;
  const { action } = req.body || {};
  const requestType = STREAM_REQUEST[action];
  if (!requestType) return res.status(400).json({ success: false, error: 'action must be start|stop|toggle' });
  try {
    // Pressing "end the show" twice must not throw: obs-websocket answers 501 for StopStream when
    // the output is already down, and an error there reads to the operator as "it did not stop".
    const before = await obs.call('GetStreamStatus');
    if ((action === 'start' && before.outputActive) || (action === 'stop' && !before.outputActive)) {
      return res.json({ success: true, action, active: !!before.outputActive, changed: false });
    }
    await obs.call(requestType);
    const after = await obs.call('GetStreamStatus');
    res.json({ success: true, action, active: !!after.outputActive, changed: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ── Main record output (OBS core's Record button) ────────────────────────────
// `name` becomes the file name of THIS recording only: OBS builds the file name from the profile's
// Output/FilenameFormatting at the moment the output starts, so it is set, the record started, and
// the operator's own format put straight back.

/**
 * @swagger
 * /api/obs/record:
 *   get:
 *     summary: Is OBS's main record output running?
 *     responses:
 *       200: { description: "{ success, active, paused, timecode, durationMs, bytes }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/record', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const d = await obs.call('GetRecordStatus');
    res.json({ success: true, active: !!d.outputActive, paused: !!d.outputPaused, timecode: d.outputTimecode ?? null,
      durationMs: d.outputDuration ?? 0, bytes: d.outputBytes ?? 0 });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/record:
 *   post:
 *     summary: Start or stop OBS's main record output
 *     description: "`start` with `name` records to a file named `<name> <date time>`. `stop` answers the file's full path. Already being in the asked-for state is `changed:false`, not an error."
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [action]
 *             properties:
 *               action: { type: string, enum: [start, stop] }
 *               name: { type: string }
 *     responses:
 *       200: { description: "{ success, action, active, changed, outputPath? }" }
 *       400: { description: Bad action }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/record', async (req, res) => {
  if (!requireObs(res)) return;
  const { action, name } = req.body || {};
  if (action !== 'start' && action !== 'stop') return res.status(400).json({ success: false, error: 'action must be start|stop' });
  try {
    const before = await obs.call('GetRecordStatus');
    if (action === 'stop') {
      if (!before.outputActive) return res.json({ success: true, action, active: false, changed: false });
      const { outputPath } = await obs.call('StopRecord');
      return res.json({ success: true, action, active: false, changed: true, outputPath: outputPath ?? null });
    }
    if (before.outputActive) return res.json({ success: true, action, active: true, changed: false });
    const safe = String(name || '').replace(/[\\/:*?"<>|%]+/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 120);
    let prior = null;
    if (safe) {
      prior = (await obs.call('GetProfileParameter', { parameterCategory: 'Output', parameterName: 'FilenameFormatting' })).parameterValue;
      await obs.call('SetProfileParameter', { parameterCategory: 'Output', parameterName: 'FilenameFormatting', parameterValue: `${safe} %CCYY-%MM-%DD %hh-%mm-%ss` });
    }
    try {
      await obs.call('StartRecord');
      // The frontend starts the output on its own thread after StartRecord answers; the name is read then.
      for (let i = 0; i < 30 && !(await obs.call('GetRecordStatus')).outputActive; i++) await new Promise(r => setTimeout(r, 100));
    } finally {
      if (safe) {
        await obs.call('SetProfileParameter', { parameterCategory: 'Output', parameterName: 'FilenameFormatting',
          parameterValue: prior || '%CCYY-%MM-%DD %hh-%mm-%ss' }).catch(() => {});
      }
    }
    res.json({ success: true, action, active: true, changed: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/enabled:
 *   post:
 *     summary: Master switch — connect (true) or fully disconnect + go quiet (false)
 *     description: When false, ObsApi disconnects from OBS and stops all reconnect/ping traffic. Persisted across restarts.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [enabled]
 *             properties:
 *               enabled: { type: boolean }
 *     responses:
 *       200: { description: "{ enabled, connected }" }
 *       400: { description: Missing enabled }
 */
app.post('/api/obs/enabled', async (req, res) => {
  const { enabled } = req.body || {};
  if (typeof enabled !== 'boolean') return res.status(400).json({ success: false, error: 'boolean enabled required' });
  await setMasterEnabled(enabled);
  res.json({ success: true, enabled: masterEnabled, connected: isObsConnected });
});

/**
 * @swagger
 * /api/obs/virtual-cam:
 *   get:
 *     summary: Is the OBS virtual camera output running?
 *     responses:
 *       200: { description: "{ active }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/virtual-cam', async (_req, res) => {
  if (!isObsConnected) return res.status(503).json({ success: false, error: 'OBS not connected' });
  try {
    const { outputActive } = await obs.call('GetVirtualCamStatus');
    res.json({ success: true, active: !!outputActive });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/virtual-cam:
 *   post:
 *     summary: Start or stop the OBS virtual camera output
 *     description: Idempotent — starting an already-running camera is a no-op, not an error.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [active]
 *             properties:
 *               active: { type: boolean }
 *     responses:
 *       200: { description: "{ active, changed }" }
 *       400: { description: Missing active }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/virtual-cam', async (req, res) => {
  const { active } = req.body || {};
  if (typeof active !== 'boolean') return res.status(400).json({ success: false, error: 'boolean active required' });
  if (!isObsConnected) return res.status(503).json({ success: false, error: 'OBS not connected' });
  try {
    // Read first and only act on a real change: StartVirtualCam on a running output throws,
    // and callers use this to *ensure* a state rather than to toggle one.
    const { outputActive } = await obs.call('GetVirtualCamStatus');
    let changed = false;
    if (active && !outputActive) { await obs.call('StartVirtualCam'); changed = true; }
    else if (!active && outputActive) { await obs.call('StopVirtualCam'); changed = true; }
    res.json({ success: true, active, changed });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/scenes:
 *   get:
 *     summary: List scenes and the current program scene
 *     responses:
 *       200: { description: Scene list }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/scenes', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const { scenes } = await obs.call('GetSceneList');
    const { currentProgramSceneName } = await obs.call('GetCurrentProgramScene');
    res.json({ success: true, scenes, currentProgramScene: currentProgramSceneName });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/scene:
 *   post:
 *     summary: Switch the current program scene
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sceneName]
 *             properties:
 *               sceneName: { type: string, example: "Live" }
 *     responses:
 *       200: { description: Scene switched }
 *       400: { description: Missing sceneName }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/scene', async (req, res) => {
  const { sceneName } = req.body || {};
  if (!sceneName) return res.status(400).json({ success: false, error: 'sceneName required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetCurrentProgramScene', { sceneName });
    res.json({ success: true, sceneName });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/inputs:
 *   get:
 *     summary: List browser source input names
 *     responses:
 *       200:
 *         description: Browser sources
 *         content:
 *           application/json:
 *             schema:
 *               type: object
 *               properties:
 *                 success: { type: boolean }
 *                 inputs: { type: array, items: { type: string } }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/inputs', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    res.json({ success: true, inputs: await getBrowserSources() });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/enabled:
 *   get:
 *     summary: Get the enabled state of a named source (searched across all scenes)
 *     parameters:
 *       - in: query
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: "{ enabled: boolean }" }
 *       404: { description: Source not found }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/source/enabled', async (req, res) => {
  const sourceName = String(req.query.sourceName || '');
  if (!sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const enabled = await getSourceEnabled(sourceName);
    if (enabled === null) return res.status(404).json({ success: false, error: `Source "${sourceName}" not found` });
    res.json({ success: true, enabled });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/enabled:
 *   post:
 *     summary: Enable or disable a named source (searched across all scenes)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sourceName, enabled]
 *             properties:
 *               sourceName: { type: string }
 *               enabled: { type: boolean }
 *     responses:
 *       200: { description: Toggled }
 *       404: { description: Source not found }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/source/enabled', async (req, res) => {
  const { sourceName, enabled } = req.body || {};
  if (!sourceName || typeof enabled !== 'boolean') {
    return res.status(400).json({ success: false, error: 'sourceName and boolean enabled required' });
  }
  if (!requireObs(res)) return;
  try {
    const ok = await setSourceEnabled(sourceName, enabled);
    if (!ok) return res.status(404).json({ success: false, error: `Source "${sourceName}" not found` });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/browser-source/cycle:
 *   post:
 *     summary: Set a browser source URL (+optional CSS), then cycle visibility off→200ms→on to force a reload
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, url]
 *             properties:
 *               inputName: { type: string }
 *               url: { type: string }
 *               css: { type: string }
 *     responses:
 *       200: { description: Cycled }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/browser-source/cycle', async (req, res) => {
  const { inputName, url, css } = req.body || {};
  if (!inputName || !url) return res.status(400).json({ success: false, error: 'inputName and url required' });
  if (!requireObs(res)) return;
  try {
    await cycleBrowserSource(inputName, url, css);
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/browser-source/refresh:
 *   post:
 *     summary: Press a browser source's "Refresh" button (refreshnocache) — same as clicking Refresh in OBS
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName]
 *             properties:
 *               inputName: { type: string }
 *     responses:
 *       200: { description: Refreshed }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/browser-source/refresh', async (req, res) => {
  const { inputName } = req.body || {};
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('PressInputPropertiesButton', { inputName, propertyName: 'refreshnocache' });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input/reactivate:
 *   post:
 *     summary: Close and reopen a capture device — presses the dshow source's Deactivate then Activate button
 *     description: >
 *       A video capture device that was opened while nothing was rendering it, or whose USB pipe
 *       was taken by something else, stays black until the device is reopened. This is the pair of
 *       clicks the operator would make in the source's Properties dialog.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName]
 *             properties:
 *               inputName: { type: string }
 *               delayMs: { type: integer, description: 'Wait between the two presses (default 350)' }
 *     responses:
 *       200: { description: Reopened }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/reactivate', async (req, res) => {
  const { inputName, delayMs } = req.body || {};
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  const wait = Math.min(3000, Math.max(0, Number(delayMs) || 350));
  try {
    // The dshow button is a toggle named 'activate': press = deactivate, press again = activate.
    await obs.call('PressInputPropertiesButton', { inputName, propertyName: 'activate' });
    await new Promise(r => setTimeout(r, wait));
    await obs.call('PressInputPropertiesButton', { inputName, propertyName: 'activate' });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/scene-item/enabled:
 *   post:
 *     summary: Set scene-item visibility by sceneName + sceneItemId
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sceneName, sceneItemId, enabled]
 *             properties:
 *               sceneName: { type: string }
 *               sceneItemId: { type: integer }
 *               enabled: { type: boolean }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/scene-item/enabled', async (req, res) => {
  const { sceneName, sceneItemId, enabled } = req.body || {};
  if (!sceneName || sceneItemId == null || typeof enabled !== 'boolean') {
    return res.status(400).json({ success: false, error: 'sceneName, sceneItemId, enabled required' });
  }
  if (!requireObs(res)) return;
  try {
    await obs.call('SetSceneItemEnabled', { sceneName, sceneItemId: Number(sceneItemId), sceneItemEnabled: enabled });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ── PTZ action-source presets (OBSBOT camera preset recall) ──
// A `ptz_action_source` fires its camera move when its scene item goes hidden→visible.
// We model the presets in one scene as a radio group: recall = disable every ptz preset
// in that scene, then enable the target (the off→on edge re-fires the move even if it
// was already the active one).
async function listPtzPresets() {
  const out = [];
  try {
    const { scenes } = await obs.call('GetSceneList');
    for (const scene of scenes) {
      let items;
      try { items = (await obs.call('GetSceneItemList', { sceneName: scene.sceneName })).sceneItems; }
      catch { continue; }
      for (const it of items) {
        if (it.inputKind === 'ptz_action_source') {
          out.push({ sceneName: scene.sceneName, sceneItemId: it.sceneItemId, sourceName: it.sourceName, enabled: !!it.sceneItemEnabled });
        }
      }
    }
  } catch { /* ignore */ }
  return out;
}

/**
 * @swagger
 * /api/obs/ptz-presets:
 *   get:
 *     summary: List all PTZ action-source presets (e.g. OBSBOT_PRESET_*) with active state
 *     responses:
 *       200: { description: "{ presets: [{ sceneName, sceneItemId, sourceName, enabled }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/ptz-presets', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    res.json({ success: true, presets: await listPtzPresets() });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/ptz-preset:
 *   post:
 *     summary: Recall a PTZ preset — enable this action source, disable its scene siblings
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sourceName]
 *             properties:
 *               sourceName: { type: string }
 *     responses:
 *       200: { description: "{ presets: [...] } — updated state" }
 *       404: { description: preset not found }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/ptz-preset', async (req, res) => {
  const { sourceName } = req.body || {};
  if (!sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const presets = await listPtzPresets();
    const target = presets.find((p) => p.sourceName === sourceName);
    if (!target) return res.status(404).json({ success: false, error: `PTZ preset "${sourceName}" not found` });
    const siblings = presets.filter((p) => p.sceneName === target.sceneName);
    for (const p of siblings) {
      await obs.call('SetSceneItemEnabled', { sceneName: p.sceneName, sceneItemId: p.sceneItemId, sceneItemEnabled: false });
    }
    await new Promise((r) => setTimeout(r, 150));
    await obs.call('SetSceneItemEnabled', { sceneName: target.sceneName, sceneItemId: target.sceneItemId, sceneItemEnabled: true });
    res.json({ success: true, presets: await listPtzPresets() });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/scene-item/transform:
 *   post:
 *     summary: Apply a transform to a scene item by sceneName + sceneItemId
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sceneName, sceneItemId, transform]
 *             properties:
 *               sceneName: { type: string }
 *               sceneItemId: { type: integer }
 *               transform: { type: object }
 *     responses:
 *       200: { description: Applied }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/scene-item/transform', async (req, res) => {
  const { sceneName, sceneItemId, transform } = req.body || {};
  if (!sceneName || sceneItemId == null || !transform) {
    return res.status(400).json({ success: false, error: 'sceneName, sceneItemId, transform required' });
  }
  if (!requireObs(res)) return;
  try {
    await obs.call('SetSceneItemTransform', { sceneName, sceneItemId: Number(sceneItemId), sceneItemTransform: transform });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input-settings:
 *   get:
 *     summary: Read an input's settings
 *     parameters:
 *       - in: query
 *         name: inputName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: Input settings }
 *       503: { description: OBS not connected }
 *   post:
 *     summary: Update an input's settings
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, inputSettings]
 *             properties:
 *               inputName: { type: string }
 *               inputSettings: { type: object }
 *               overlay: { type: boolean }
 *     responses:
 *       200: { description: Updated }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/input-settings', async (req, res) => {
  const inputName = String(req.query.inputName || '');
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  try {
    const result = await obs.call('GetInputSettings', { inputName });
    res.json({ success: true, ...result });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});
app.post('/api/obs/input-settings', async (req, res) => {
  const { inputName, inputSettings, overlay } = req.body || {};
  if (!inputName || !inputSettings) return res.status(400).json({ success: false, error: 'inputName and inputSettings required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetInputSettings', { inputName, inputSettings, ...(overlay != null ? { overlay } : {}) });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/profile:
 *   get:
 *     summary: The current profile and every profile ({currentProfileName, profiles})
 *   post:
 *     summary: Switch to a profile ({profileName}). OBS refuses while streaming or recording.
 */
app.get('/api/obs/profile', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    res.json({ success: true, ...(await obs.call('GetProfileList')) });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});
app.post('/api/obs/profile', async (req, res) => {
  const { profileName } = req.body || {};
  if (!profileName) return res.status(400).json({ success: false, error: 'profileName required' });
  if (!requireObs(res)) return;
  try {
    const { currentProfileName } = await obs.call('GetProfileList');
    if (currentProfileName !== profileName) await obs.call('SetCurrentProfile', { profileName });
    res.json({ success: true, profileName, changed: currentProfileName !== profileName });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input/interact:
 *   post:
 *     summary: Open an input's interact dialog (used to nudge browser-source playback)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName]
 *             properties:
 *               inputName: { type: string }
 *     responses:
 *       200: { description: Opened }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/interact', async (req, res) => {
  const { inputName } = req.body || {};
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('OpenInputInteractDialog', { inputName });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}:
 *   get:
 *     summary: List a source's filters
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: Filter list }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/filters/:sourceName', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    const result = await obs.call('GetSourceFilterList', { sourceName: req.params.sourceName });
    res.json({
      success: true,
      filters: result.filters.map((f) => ({ filterName: f.filterName, filterKind: f.filterKind, filterEnabled: f.filterEnabled })),
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}/{filterName}/enabled:
 *   post:
 *     summary: Enable or disable a source filter
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: filterName
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [enabled]
 *             properties:
 *               enabled: { type: boolean }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/filters/:sourceName/:filterName/enabled', async (req, res) => {
  const { enabled } = req.body || {};
  if (typeof enabled !== 'boolean') return res.status(400).json({ success: false, error: 'boolean enabled required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetSourceFilterEnabled', { sourceName: req.params.sourceName, filterName: req.params.filterName, filterEnabled: enabled });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}/{filterName}/index:
 *   post:
 *     summary: Set a source filter's position in the filter order (0 = top, applied first)
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: filterName
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [index]
 *             properties:
 *               index: { type: integer }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/filters/:sourceName/:filterName/index', async (req, res) => {
  const { index } = req.body || {};
  if (typeof index !== 'number') return res.status(400).json({ success: false, error: 'number index required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetSourceFilterIndex', { sourceName: req.params.sourceName, filterName: req.params.filterName, filterIndex: Math.max(0, Math.round(index)) });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}/{filterName}/settings:
 *   post:
 *     summary: Update a source filter's settings
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: filterName
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [settings]
 *             properties:
 *               settings: { type: object }
 *               overlay: { type: boolean }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/filters/:sourceName/:filterName/settings', async (req, res) => {
  const { settings, overlay } = req.body || {};
  if (!settings) return res.status(400).json({ success: false, error: 'settings required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetSourceFilterSettings', {
      sourceName: req.params.sourceName,
      filterName: req.params.filterName,
      filterSettings: settings,
      ...(overlay != null ? { overlay } : {}),
    });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}/{filterName}:
 *   get:
 *     summary: Get a single source filter's kind, enabled state, and settings
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: filterName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: "{ filterKind, filterEnabled, filterIndex, filterSettings }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/filters/:sourceName/:filterName', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    const result = await obs.call('GetSourceFilter', { sourceName: req.params.sourceName, filterName: req.params.filterName });
    res.json({ success: true, ...result });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}/{filterName}:
 *   delete:
 *     summary: Remove a single filter from a source
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: filterName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: removed }
 *       503: { description: OBS not connected }
 */
app.delete('/api/obs/filters/:sourceName/:filterName', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    await obs.call('RemoveSourceFilter', { sourceName: req.params.sourceName, filterName: req.params.filterName });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/filters/{sourceName}:
 *   post:
 *     summary: Create a source filter (idempotent — updates settings if it already exists)
 *     parameters:
 *       - in: path
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [filterName, filterKind]
 *             properties:
 *               filterName: { type: string }
 *               filterKind: { type: string }
 *               filterSettings: { type: object }
 *     responses:
 *       200: { description: "{ created }" }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/filters/:sourceName', async (req, res) => {
  const { filterName, filterKind, filterSettings } = req.body || {};
  if (!filterName || !filterKind) return res.status(400).json({ success: false, error: 'filterName and filterKind required' });
  if (!requireObs(res)) return;
  const sourceName = req.params.sourceName;
  try {
    const existing = await obs.call('GetSourceFilterList', { sourceName });
    const found = existing.filters.find((f) => f.filterName === filterName);
    if (found) {
      if (filterSettings) await obs.call('SetSourceFilterSettings', { sourceName, filterName, filterSettings, overlay: true });
      return res.json({ success: true, created: false });
    }
    await obs.call('CreateSourceFilter', { sourceName, filterName, filterKind, ...(filterSettings ? { filterSettings } : {}) });
    res.json({ success: true, created: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input/mute:
 *   post:
 *     summary: Mute or unmute an input's audio
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, muted]
 *             properties:
 *               inputName: { type: string }
 *               muted: { type: boolean }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/mute', async (req, res) => {
  const { inputName, muted } = req.body || {};
  if (!inputName || typeof muted !== 'boolean') return res.status(400).json({ success: false, error: 'inputName and boolean muted required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetInputMute', { inputName, inputMuted: muted });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

const MONITOR_TYPES = ['OBS_MONITORING_TYPE_NONE', 'OBS_MONITORING_TYPE_MONITOR_ONLY', 'OBS_MONITORING_TYPE_MONITOR_AND_OUTPUT'];

/**
 * @swagger
 * /api/obs/input/monitor-type:
 *   post:
 *     summary: Set an input's audio monitoring type (Monitor Off / Monitor Only / Monitor and Output)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, monitorType]
 *             properties:
 *               inputName: { type: string }
 *               monitorType: { type: string, enum: [OBS_MONITORING_TYPE_NONE, OBS_MONITORING_TYPE_MONITOR_ONLY, OBS_MONITORING_TYPE_MONITOR_AND_OUTPUT] }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/monitor-type', async (req, res) => {
  const { inputName, monitorType } = req.body || {};
  if (!inputName || !MONITOR_TYPES.includes(monitorType)) return res.status(400).json({ success: false, error: 'inputName and valid monitorType required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetInputAudioMonitorType', { inputName, monitorType });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/monitoring-devices:
 *   get:
 *     summary: The audio OUTPUT devices OBS can monitor into, with the ids it matches on
 *     description: >
 *       obs-websocket has no request for "list the machine's output devices", so this borrows the
 *       one place OBS already enumerates them: the `device_id` property of a
 *       `wasapi_output_capture` input. Any such input will do — Desktop Audio is the one that
 *       always exists — and its property list is the same machine-wide enumeration the monitoring
 *       dropdown in OBS's own settings is drawn from. `itemValue` is the WASAPI endpoint id, which
 *       is what `MonitoringDeviceId` has to be set to; the name alone is not enough.
 *
 *       With no output-capture input anywhere in OBS there is nothing to enumerate and this
 *       returns an empty list rather than a guess.
 *     responses:
 *       200: { description: "{ devices: [{ name, id }] }" }
 *       503: { description: OBS not connected }
 */
/**
 * @swagger
 * /api/obs/input/property-items:
 *   get:
 *     summary: The choices OBS offers for one list property of an input
 *     description: >
 *       GetInputPropertiesListPropertyItems, raw — e.g. `propertyName=video_device_id` on a
 *       dshow_input lists the cameras that source could open. StudioMate's StudioMeet uses it
 *       to let the operator pick the JITSI_HOST camera without opening OBS's properties dialog.
 *     parameters:
 *       - in: query
 *         name: inputName
 *         required: true
 *       - in: query
 *         name: propertyName
 *         required: true
 */
app.get('/api/obs/input/property-items', async (req, res) => {
  if (!requireObs(res)) return;
  const inputName = String(req.query.inputName || '');
  const propertyName = String(req.query.propertyName || '');
  if (!inputName || !propertyName) { res.status(400).json({ success: false, error: 'inputName and propertyName required' }); return; }
  try {
    const { propertyItems } = await obs.call('GetInputPropertiesListPropertyItems', { inputName, propertyName });
    res.json({ success: true, items: (propertyItems || []).map(i => ({ name: i.itemName, value: i.itemValue, enabled: i.itemEnabled !== false })) });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get('/api/obs/monitoring-devices', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const { inputs } = await obs.call('GetInputList', {});
    let host = (inputs || []).find(i => i.inputKind === 'wasapi_output_capture')?.inputName ?? null;

    // A rig with no Desktop Audio source anywhere — this one — has nothing to enumerate from, so
    // one is made and removed again. It goes into the current scene DISABLED: a disabled scene
    // item renders nothing and opens no device, and the removal is in the `finally` below, so
    // the worst case of a mid-flight failure is one muted invisible source, not a changed mix.
    const temp = host ? null : '__sm_device_probe';
    let items = [];
    try {
      if (temp) {
        const { currentProgramSceneName } = await obs.call('GetCurrentProgramScene');
        await obs.call('CreateInput', {
          sceneName: currentProgramSceneName,
          inputName: temp,
          inputKind: 'wasapi_output_capture',
          sceneItemEnabled: false,
        });
        host = temp;
      }
      items = (await obs.call('GetInputPropertiesListPropertyItems', {
        inputName: host, propertyName: 'device_id',
      })).propertyItems || [];
    } finally {
      if (temp) await obs.call('RemoveInput', { inputName: temp }).catch(() => {});
    }

    let devices = items
      .filter(i => i.itemEnabled !== false)
      .map(i => ({ name: i.itemName, id: String(i.itemValue) }));
    // OBS's own list leads with "Default"; it is a real, selectable monitoring device and the
    // one a rig falls back to, so it is never filtered out of this.
    if (!devices.some(d => d.id === 'default')) devices.unshift({ name: 'Default', id: 'default' });
    res.json({ success: true, devices, enumeratedFrom: host?.inputName ?? null });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/monitoring-device:
 *   get:
 *     summary: Which device OBS plays monitored audio into
 *     description: >
 *       The monitoring device is a PROFILE setting, not a source setting, and obs-websocket has no
 *       dedicated request for it — but it is reachable as a profile parameter, which is the only
 *       way to read it out of a RUNNING OBS. Reading it from the profile's basic.ini instead is
 *       unreliable: OBS writes that file on exit, so a running OBS can differ from it, and the
 *       active profile may have no basic.ini at all.
 *     responses:
 *       200: { description: "{ deviceName, deviceId }" }
 *       503: { description: OBS not connected }
 */
// The profile parameter is all obs-websocket can reach. The RUNNING device is what OBS loaded from
// it at profile load, and a SetProfileParameter write does not move it — OBS 32.2 logged "Default"
// at startup and monitored into it all day while the parameter said four other devices (BUG-1592).
// StudioMate's data/obs-scripts/studiomate-monitoring-device.lua closes that gap inside OBS: it
// applies the parameter on change and writes `MonitoringDeviceApplied` back. So `applied` is a
// read of what the running instance is doing — `null` when the script has never run (nothing has
// ever acknowledged), never an echo of the write.
async function readMonitoringDevice() {
  const read = async (parameterName) => {
    const r = await obs.call('GetProfileParameter', { parameterCategory: 'Audio', parameterName });
    return r.parameterValue ?? r.defaultParameterValue ?? null;
  };
  const [deviceName, deviceId, ack] = await Promise.all([
    read('MonitoringDeviceName'), read('MonitoringDeviceId'), read('MonitoringDeviceApplied'),
  ]);
  return { deviceName, deviceId, ack, applied: ack == null ? null : ack === deviceId };
}

app.get('/api/obs/monitoring-device', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    res.json({ success: true, ...(await readMonitoringDevice()) });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/monitoring-device:
 *   post:
 *     summary: Point OBS's audio monitoring at a device
 *     description: >
 *       Writes the profile parameters. **OBS applies the monitoring device when the profile loads**,
 *       so the write alone may not take effect on a running OBS; `applied` reports whether a
 *       read-back inside the running instance agrees, which is the only honest test. Both the name
 *       and the id must be set — OBS matches on the id and falls back to the name.
 *     responses:
 *       200: { description: "{ applied, deviceName, deviceId }" }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/monitoring-device', async (req, res) => {
  const { deviceName, deviceId } = req.body || {};
  if (!deviceName || !deviceId) return res.status(400).json({ success: false, error: 'deviceName and deviceId required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetProfileParameter', { parameterCategory: 'Audio', parameterName: 'MonitoringDeviceName', parameterValue: deviceName });
    await obs.call('SetProfileParameter', { parameterCategory: 'Audio', parameterName: 'MonitoringDeviceId', parameterValue: deviceId });
    // The in-OBS script ticks once a second: give it two ticks before calling this not applied.
    let state = await readMonitoringDevice();
    for (let i = 0; i < 5 && state.ack !== deviceId; i++) {
      await new Promise(r => setTimeout(r, 500));
      state = await readMonitoringDevice();
    }
    res.json({
      success: true,
      applied: state.ack === deviceId,
      ack: state.ack,
      deviceName,
      deviceId,
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/audio:
 *   get:
 *     summary: Every audio-carrying input with its mute, volume, monitoring and track routing
 *     description: >
 *       The read side of the audio surface. GetInputList returns video sources too, and the audio
 *       requests throw on those, so a throw is the test for "carries audio" — there is no flag on
 *       the input that says so. `special` marks OBS's global Desktop Audio / Mic-Aux inputs, which
 *       belong to no scene and are on air in every one of them.
 *     responses:
 *       200: { description: "{ inputs: [{ name, kind, special, muted, volumeDb, monitorType, tracks }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/audio', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const [{ inputs }, special] = await Promise.all([
      obs.call('GetInputList'),
      obs.call('GetSpecialInputs').catch(() => ({})),
    ]);
    const specialNames = new Set(Object.values(special).filter(Boolean));

    const out = [];
    for (const input of inputs) {
      const inputName = input.inputName;
      try {
        const [mute, vol, monitor, tracks] = await Promise.all([
          obs.call('GetInputMute', { inputName }),
          obs.call('GetInputVolume', { inputName }),
          obs.call('GetInputAudioMonitorType', { inputName }),
          obs.call('GetInputAudioTracks', { inputName }).catch(() => ({ inputAudioTracks: null })),
        ]);
        out.push({
          name: inputName,
          kind: input.inputKind,
          special: specialNames.has(inputName),
          muted: mute.inputMuted,
          volumeDb: vol.inputVolumeDb,
          volumeMul: vol.inputVolumeMul,
          monitorType: monitor.monitorType,
          tracks: tracks.inputAudioTracks,
        });
      } catch {
        // No audio on this input. Not an error — most sources in a scene are video only.
      }
    }
    res.json({ success: true, inputs: out });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// InputVolumeMeters fires ~every 50ms for every active input, so it is off by default and only
// arrives while somebody asks for it. The subscription is ref-counted: the one-shot sample below
// and the live levels feed each hold it, and it goes off only when the last holder lets go.
let sampling = false;
let meterHolds = 0;
const METER_SUBS = EventSubscription.All | EventSubscription.InputVolumeMeters;
async function holdMeters() {
  if (meterHolds++ === 0) await obs.reidentify({ eventSubscriptions: METER_SUBS });
}
async function releaseMeters() {
  if (--meterHolds <= 0) { meterHolds = 0; await obs.reidentify({ eventSubscriptions: EventSubscription.All }).catch(() => { /* socket gone */ }); }
}
const mulToDb = mul => (mul > 0 ? Math.round(20 * Math.log10(mul) * 10) / 10 : null);

// ── Live levels: a rolling peak per input, read by polling ─────────────────────
// A reader polls `/api/obs/audio/levels` a few times a second; each read returns the loudest
// reading per input since the last read and renews a short lease. The subscription is held while
// the lease is alive and dropped 3 s after the last read, so a reader that stops (or crashes)
// costs nothing for long. A reconnect resets OBS's subscription, so a hold with no readings for
// 2 s re-issues it.
const LIVE_LEASE_MS = 3000;
let liveUntil = 0, liveHeld = false, liveLastAt = 0, liveTimer = null;
const livePeaks = new Map(); // inputName -> { post, pre }
const onLiveMeters = ({ inputs }) => {
  liveLastAt = Date.now();
  for (const { inputName, inputLevelsMul } of inputs) {
    const hit = livePeaks.get(inputName) ?? { post: 0, pre: 0 };
    for (const ch of inputLevelsMul ?? []) {
      hit.post = Math.max(hit.post, ch[1] ?? ch[0] ?? 0);
      hit.pre = Math.max(hit.pre, ch[2] ?? ch[1] ?? ch[0] ?? 0);
    }
    livePeaks.set(inputName, hit);
  }
};
async function liveRelease() {
  if (!liveHeld) return;
  liveHeld = false;
  obs.off('InputVolumeMeters', onLiveMeters);
  livePeaks.clear();
  clearInterval(liveTimer); liveTimer = null;
  await releaseMeters();
}
obs.on('ConnectionClosed', () => { void liveRelease(); meterHolds = 0; });

/**
 * @swagger
 * /api/obs/audio/levels:
 *   get:
 *     summary: Live audio levels — the loudest reading per input since the last read
 *     description: >
 *       For a reader that polls a few times a second (Video Follows Audio, a live meter). The
 *       first read turns OBS's InputVolumeMeters on; every read renews a 3 s lease and the
 *       subscription is dropped when it lapses. `inputs` narrows the answer to those names.
 *       `inputPeakDb` is pre-fader (the voice as it arrived), `peakDb` post-fader.
 *     parameters:
 *       - in: query
 *         name: inputs
 *         schema: { type: string }
 *         description: Comma-separated input names; omit for every input that moved
 *     responses:
 *       200: { description: "{ inputs: [{ name, peakDb, inputPeakDb }], fresh }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/audio/levels', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    liveUntil = Date.now() + LIVE_LEASE_MS;
    if (!liveHeld) {
      liveHeld = true;
      liveLastAt = Date.now();
      obs.on('InputVolumeMeters', onLiveMeters);
      await holdMeters();
      liveTimer = setInterval(() => {
        if (Date.now() > liveUntil) { void liveRelease(); return; }
        if (Date.now() - liveLastAt > 2000) obs.reidentify({ eventSubscriptions: METER_SUBS }).catch(() => {});
      }, 1000);
    }
    const want = String(req.query.inputs ?? '').split(',').map(s => s.trim()).filter(Boolean);
    const names = want.length ? want : [...livePeaks.keys()];
    const inputs = names.map(name => {
      const hit = livePeaks.get(name);
      livePeaks.delete(name);
      return { name, peakDb: hit ? mulToDb(hit.post) : null, inputPeakDb: hit ? mulToDb(hit.pre) : null };
    });
    res.json({ success: true, inputs, fresh: Date.now() - liveLastAt < 1000 });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/audio/meters:
 *   get:
 *     summary: Sample OBS's live audio meters — what is actually moving, not what is configured
 *     description: >
 *       Subscribes to InputVolumeMeters for `ms`, keeps the loudest reading per input, then
 *       unsubscribes. `peakDb` is post-fader (what the mix and therefore the stream gets);
 *       `inputPeakDb` is pre-fader (what arrived at the source). Signal on inputPeakDb with
 *       silence on peakDb is a fader or mute problem. An input that never appears is not
 *       running at all — either it failed to start or it is not in the program scene.
 *     parameters:
 *       - in: query
 *         name: ms
 *         schema: { type: integer, default: 2000 }
 *     responses:
 *       200: { description: "{ ms, inputs: [{ name, peakDb, inputPeakDb, silent }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/audio/meters', async (req, res) => {
  if (!requireObs(res)) return;
  if (sampling) return res.status(409).json({ success: false, error: 'a meter sample is already running' });

  const ms = Math.max(200, Math.min(15000, parseInt(req.query.ms, 10) || 2000));
  const peaks = new Map(); // inputName -> { post, pre }

  const onMeters = ({ inputs }) => {
    for (const { inputName, inputLevelsMul } of inputs) {
      const hit = peaks.get(inputName) ?? { post: 0, pre: 0 };
      for (const ch of inputLevelsMul ?? []) {
        // [magnitude, peak, inputPeak] — post-fader mag, post-fader peak, pre-fader peak.
        hit.post = Math.max(hit.post, ch[1] ?? ch[0] ?? 0);
        hit.pre = Math.max(hit.pre, ch[2] ?? ch[1] ?? ch[0] ?? 0);
      }
      peaks.set(inputName, hit);
    }
  };

  sampling = true;
  obs.on('InputVolumeMeters', onMeters);
  try {
    await holdMeters();
    await new Promise(done => setTimeout(done, ms));
    res.json({
      success: true,
      ms,
      inputs: [...peaks].map(([name, { post, pre }]) => ({
        name,
        peakDb: mulToDb(post),
        inputPeakDb: mulToDb(pre),
        silent: post === 0 && pre === 0,
      })),
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  } finally {
    obs.off('InputVolumeMeters', onMeters);
    await releaseMeters();
    sampling = false;
  }
});

/**
 * @swagger
 * /api/obs/input/volume:
 *   post:
 *     summary: Set an input's fader, in dB
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, volumeDb]
 *             properties:
 *               inputName: { type: string }
 *               volumeDb: { type: number, description: "-100 (off) to 26" }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/volume', async (req, res) => {
  const { inputName, volumeDb } = req.body || {};
  if (!inputName || typeof volumeDb !== 'number') return res.status(400).json({ success: false, error: 'inputName and numeric volumeDb required' });
  if (!requireObs(res)) return;
  try {
    // OBS rejects anything outside its own fader range rather than clamping.
    await obs.call('SetInputVolume', { inputName, inputVolumeDb: Math.max(-100, Math.min(26, volumeDb)) });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input/tracks:
 *   post:
 *     summary: Set which output tracks an input is mixed into
 *     description: >
 *       Track 1 is the stream mix. The others are recording-only tracks under an Advanced output,
 *       which is what makes this the switch between "on the stream" and "recorded but not aired".
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, tracks]
 *             properties:
 *               inputName: { type: string }
 *               tracks: { type: object, example: { "1": true, "2": false } }
 *     responses:
 *       200: { description: Set }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/tracks', async (req, res) => {
  const { inputName, tracks } = req.body || {};
  if (!inputName || !tracks || typeof tracks !== 'object') return res.status(400).json({ success: false, error: 'inputName and tracks object required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetInputAudioTracks', { inputName, inputAudioTracks: tracks });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ── Media source + dynamic input routes (native OBS clip playback) ──────────────

const MEDIA_ACTIONS = {
  none: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_NONE',
  play: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_PLAY',
  pause: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_PAUSE',
  stop: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_STOP',
  restart: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_RESTART',
  next: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_NEXT',
  previous: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_PREVIOUS',
};

/**
 * @swagger
 * /api/obs/input:
 *   post:
 *     summary: Ensure an input exists (create it, or update its settings if present) and is in a scene
 *     description: Idempotent. Creates the input in `sceneName` (or the current program scene) if absent; if present, updates its settings and ensures a scene item exists. Returns the resolved scene + scene-item id.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, inputKind]
 *             properties:
 *               inputName: { type: string }
 *               inputKind: { type: string, example: "ffmpeg_source" }
 *               inputSettings: { type: object }
 *               sceneName: { type: string }
 *               sceneItemEnabled: { type: boolean }
 *     responses:
 *       200: { description: "{ created, sceneName, sceneItemId }" }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input', async (req, res) => {
  const { inputName, inputKind, inputSettings, sceneName, sceneItemEnabled } = req.body || {};
  if (!inputName || !inputKind) return res.status(400).json({ success: false, error: 'inputName and inputKind required' });
  if (!requireObs(res)) return;
  try {
    let scene = sceneName;
    if (!scene) ({ currentProgramSceneName: scene } = await obs.call('GetCurrentProgramScene'));
    const { inputs } = await obs.call('GetInputList');
    const exists = inputs.some((i) => i.inputName === inputName);
    if (exists) {
      if (inputSettings) await obs.call('SetInputSettings', { inputName, inputSettings });
      let found = await findSourceSceneItem(inputName);
      if (!found) {
        const r = await obs.call('CreateSceneItem', { sceneName: scene, sourceName: inputName, sceneItemEnabled: sceneItemEnabled !== false });
        found = { sceneName: scene, itemId: r.sceneItemId };
      }
      return res.json({ success: true, created: false, sceneName: found.sceneName, sceneItemId: found.itemId });
    }
    const r = await obs.call('CreateInput', { sceneName: scene, inputName, inputKind, inputSettings: inputSettings || {}, sceneItemEnabled: sceneItemEnabled !== false });
    res.json({ success: true, created: true, sceneName: scene, sceneItemId: r.sceneItemId });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/input/remove:
 *   post:
 *     summary: Remove an input (and all its scene items)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName]
 *             properties:
 *               inputName: { type: string }
 *     responses:
 *       200: { description: Removed }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/input/remove', async (req, res) => {
  const { inputName } = req.body || {};
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('RemoveInput', { inputName });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/media/action:
 *   post:
 *     summary: Trigger a media input action (play/pause/stop/restart/next/previous)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, action]
 *             properties:
 *               inputName: { type: string }
 *               action: { type: string, enum: [play, pause, stop, restart, next, previous, none] }
 *     responses:
 *       200: { description: Triggered }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/media/action', async (req, res) => {
  const { inputName, action } = req.body || {};
  const mediaAction = MEDIA_ACTIONS[String(action || '').toLowerCase()];
  if (!inputName || !mediaAction) return res.status(400).json({ success: false, error: 'inputName and valid action required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('TriggerMediaInputAction', { inputName, mediaAction });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/media/cursor:
 *   post:
 *     summary: Seek a media input to a cursor position (milliseconds)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [inputName, cursorMs]
 *             properties:
 *               inputName: { type: string }
 *               cursorMs: { type: integer }
 *     responses:
 *       200: { description: Seeked }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/media/cursor', async (req, res) => {
  const { inputName, cursorMs } = req.body || {};
  if (!inputName || cursorMs == null) return res.status(400).json({ success: false, error: 'inputName and cursorMs required' });
  if (!requireObs(res)) return;
  try {
    await obs.call('SetMediaInputCursor', { inputName, mediaCursor: Math.max(0, Math.round(Number(cursorMs))) });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/media/status:
 *   get:
 *     summary: Get a media input's state, duration, and cursor (for drift detection)
 *     parameters:
 *       - in: query
 *         name: inputName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: "{ mediaState, mediaDuration, mediaCursor }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/media/status', async (req, res) => {
  const inputName = String(req.query.inputName || '');
  if (!inputName) return res.status(400).json({ success: false, error: 'inputName required' });
  if (!requireObs(res)) return;
  try {
    const result = await obs.call('GetMediaInputStatus', { inputName });
    res.json({ success: true, ...result });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/transform:
 *   get:
 *     summary: Read a source's scene item + full transform (works for items nested in groups)
 *     parameters:
 *       - in: query
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: "{ sceneName, sceneItemId, transform }" }
 *       404: { description: Source not found }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/source/transform', async (req, res) => {
  const sourceName = String(req.query.sourceName || '');
  if (!sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const found = await findSourceSceneItem(sourceName);
    if (!found) return res.status(404).json({ success: false, error: `Source "${sourceName}" not found` });
    const { sceneItemTransform } = await obs.call('GetSceneItemTransform', {
      sceneName: found.sceneName, sceneItemId: Number(found.itemId),
    });
    res.json({ success: true, sceneName: found.sceneName, sceneItemId: found.itemId, transform: sceneItemTransform });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/transform:
 *   post:
 *     summary: Apply a position/size transform to a source by name (scene item resolved automatically)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sourceName]
 *             properties:
 *               sourceName: { type: string }
 *               x: { type: number }
 *               y: { type: number }
 *               w: { type: number }
 *               h: { type: number }
 *               boundsType: { type: string, example: "OBS_BOUNDS_SCALE_INNER" }
 *     responses:
 *       200: { description: Applied }
 *       404: { description: Source not found }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/source/transform', async (req, res) => {
  const geo = req.body || {};
  if (!geo.sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const found = await findSourceSceneItem(geo.sourceName);
    if (!found) return res.status(404).json({ success: false, error: `Source "${geo.sourceName}" not found` });
    await obs.call('SetSceneItemTransform', {
      sceneName: found.sceneName,
      sceneItemId: Number(found.itemId),
      sceneItemTransform: {
        positionX: Math.round(Number(geo.x) || 0),
        positionY: Math.round(Number(geo.y) || 0),
        boundsType: geo.boundsType || 'OBS_BOUNDS_SCALE_INNER',
        boundsWidth: Math.max(1, Math.round(Number(geo.w) || 1920)),
        boundsHeight: Math.max(1, Math.round(Number(geo.h) || 1080)),
        cropLeft: 0, cropRight: 0, cropTop: 0, cropBottom: 0,
      },
    });
    res.json({ success: true, sceneName: found.sceneName, sceneItemId: found.itemId });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/base-size:
 *   get:
 *     summary: Read a source's intrinsic (pre-transform) width/height via its scene item
 *     parameters:
 *       - in: query
 *         name: sourceName
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200: { description: "{ width, height }" }
 *       404: { description: Source not found }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/source/base-size', async (req, res) => {
  const sourceName = String(req.query.sourceName || '');
  if (!sourceName) return res.status(400).json({ success: false, error: 'sourceName required' });
  if (!requireObs(res)) return;
  try {
    const found = await findSourceSceneItem(sourceName);
    if (!found) return res.status(404).json({ success: false, error: `Source "${sourceName}" not found` });
    const { sceneItemTransform: t } = await obs.call('GetSceneItemTransform', {
      sceneName: found.sceneName, sceneItemId: Number(found.itemId),
    });
    res.json({ success: true, width: Math.round(t.sourceWidth || 0), height: Math.round(t.sourceHeight || 0) });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/source/reorder:
 *   post:
 *     summary: Move a source directly below another source in the same scene (z-order)
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [sourceName, belowSourceName]
 *             properties:
 *               sourceName: { type: string }
 *               belowSourceName: { type: string }
 *     responses:
 *       200: { description: Reordered }
 *       404: { description: Sources not in the same scene }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/source/reorder', async (req, res) => {
  const { sourceName, belowSourceName } = req.body || {};
  if (!sourceName || !belowSourceName) return res.status(400).json({ success: false, error: 'sourceName and belowSourceName required' });
  if (!requireObs(res)) return;
  try {
    const a = await findSourceSceneItem(sourceName);
    const b = await findSourceSceneItem(belowSourceName);
    if (!a || !b || a.sceneName !== b.sceneName) return res.status(404).json({ success: false, error: 'sources not found in the same scene' });
    const { sceneItems } = await obs.call('GetSceneItemList', { sceneName: a.sceneName });
    const bItem = sceneItems.find((i) => i.sceneItemId === b.itemId);
    const targetIndex = bItem ? bItem.sceneItemIndex : 0;
    await obs.call('SetSceneItemIndex', { sceneName: a.sceneName, sceneItemId: Number(a.itemId), sceneItemIndex: targetIndex });
    res.json({ success: true });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ============================================================================
// Scene configuration snapshot + collection apply (Studio Mate "OBS" tab)
// ============================================================================
// The OBS tab needs the whole scene→source→filter tree in one shot, and a way to
// fire a saved "collection" (a scene + a set of source visibilities + filter
// enables) atomically. Both live here so the heavy lifting — walking the graph,
// resolving scene-item ids, sequencing the OBS calls — never touches the UI.

// The settable subset of a sceneItemTransform — GetSceneItemList also returns read-only
// width/height/sourceWidth/sourceHeight which SetSceneItemTransform rejects. Bounds dims
// must be > 0 only when a bounds type is active, so they're dropped when bounds are NONE.
const TRANSFORM_KEYS = ['positionX', 'positionY', 'rotation', 'scaleX', 'scaleY', 'alignment', 'cropLeft', 'cropRight', 'cropTop', 'cropBottom', 'boundsType', 'boundsAlignment', 'boundsWidth', 'boundsHeight'];
function cleanTransform(t) {
  if (!t || typeof t !== 'object') return null;
  const out = {};
  for (const k of TRANSFORM_KEYS) if (t[k] != null) out[k] = t[k];
  if (!out.boundsType || out.boundsType === 'OBS_BOUNDS_NONE') {
    delete out.boundsWidth; delete out.boundsHeight; delete out.boundsAlignment;
  } else {
    if (!(out.boundsWidth > 0)) out.boundsWidth = 1;
    if (!(out.boundsHeight > 0)) out.boundsHeight = 1;
  }
  return out;
}

// List a scene's items with the per-input kind needed for OBS-matching icons.
// Groups are expanded one level deep (children carry parentGroup) to mirror OBS.
// deep=true also attaches each item's settable sceneItemTransform (for full snapshots).
async function listSceneSources(sceneName, deep = false) {
  const out = [];
  let data;
  try {
    data = await obs.call('GetSceneItemList', { sceneName });
  } catch {
    return out;
  }
  // GetSceneItemList is bottom-up (sceneItemIndex 0 renders first = last in the OBS dock);
  // reverse both levels so callers get the list top-down, exactly as OBS draws it.
  for (const it of [...data.sceneItems].reverse()) {
    out.push({
      sceneItemId: it.sceneItemId,
      sceneItemIndex: it.sceneItemIndex,
      sourceName: it.sourceName,
      sourceType: it.sourceType,
      inputKind: it.inputKind ?? null,
      isGroup: !!it.isGroup,
      sceneItemEnabled: it.sceneItemEnabled,
      parentGroup: null,
      ...(deep ? { sceneItemTransform: cleanTransform(it.sceneItemTransform) } : {}),
    });
    if (it.isGroup) {
      try {
        const grp = await obs.call('GetGroupSceneItemList', { sceneName: it.sourceName });
        for (const child of [...grp.sceneItems].reverse()) {
          out.push({
            sceneItemId: child.sceneItemId,
            sceneItemIndex: child.sceneItemIndex,
            sourceName: child.sourceName,
            sourceType: child.sourceType,
            inputKind: child.inputKind ?? null,
            isGroup: !!child.isGroup,
            sceneItemEnabled: child.sceneItemEnabled,
            parentGroup: it.sourceName,
            ...(deep ? { sceneItemTransform: cleanTransform(child.sceneItemTransform) } : {}),
          });
        }
      } catch { /* group not enumerable — skip children */ }
    }
  }
  return out;
}

// Resolve a source's scene-item id WITHIN a specific scene (incl. its groups), so a
// collection toggles the right item even when the same source lives in many scenes.
async function findItemInScene(sceneName, sourceName) {
  try {
    const { sceneItems } = await obs.call('GetSceneItemList', { sceneName });
    const direct = sceneItems.find((i) => i.sourceName === sourceName);
    if (direct) return { sceneName, sceneItemId: direct.sceneItemId };
    for (const it of sceneItems) {
      if (!it.isGroup) continue;
      try {
        const grp = await obs.call('GetGroupSceneItemList', { sceneName: it.sourceName });
        const child = grp.sceneItems.find((i) => i.sourceName === sourceName);
        if (child) return { sceneName: it.sourceName, sceneItemId: child.sceneItemId };
      } catch { /* skip */ }
    }
  } catch { /* scene gone */ }
  return null;
}

async function getFiltersSafe(sourceName) {
  try {
    const r = await obs.call('GetSourceFilterList', { sourceName });
    return r.filters.map((f) => ({ filterName: f.filterName, filterKind: f.filterKind, filterEnabled: f.filterEnabled }));
  } catch {
    return [];
  }
}

/**
 * @swagger
 * /api/obs/scene-items/{sceneName}:
 *   get:
 *     summary: List a scene's sources (scene items) with inputKind + group children
 *     parameters:
 *       - in: path
 *         name: sceneName
 *         required: true
 *         schema: { type: string }
 *       - in: query
 *         name: deep
 *         schema: { type: string, example: "1" }
 *         description: Include each item's settable sceneItemTransform
 *     responses:
 *       200: { description: "{ sources: [...] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/scene-items/:sceneName', async (req, res) => {
  if (!requireObs(res)) return;
  try {
    const deep = req.query.deep === '1' || req.query.deep === 'true';
    res.json({ success: true, sources: await listSceneSources(req.params.sceneName, deep) });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/scene-item/transform:
 *   get:
 *     summary: Read ONE scene item's transform by scene + item id (a group is addressed as its own scene)
 *     parameters:
 *       - in: query
 *         name: sceneName
 *         required: true
 *         schema: { type: string }
 *       - in: query
 *         name: sceneItemId
 *         required: true
 *         schema: { type: integer }
 *     responses:
 *       200: { description: "{ transform }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/scene-item/transform', async (req, res) => {
  const sceneName = String(req.query.sceneName || '');
  const sceneItemId = Number(req.query.sceneItemId);
  if (!sceneName || !Number.isFinite(sceneItemId)) {
    return res.status(400).json({ success: false, error: 'sceneName and sceneItemId required' });
  }
  if (!requireObs(res)) return;
  try {
    const { sceneItemTransform } = await obs.call('GetSceneItemTransform', { sceneName, sceneItemId });
    res.json({ success: true, sceneName, sceneItemId, transform: sceneItemTransform });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/video-settings:
 *   get:
 *     summary: OBS base (canvas) and output resolution + fps
 *     responses:
 *       200: { description: "{ baseWidth, baseHeight, outputWidth, outputHeight, fps }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/video-settings', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const v = await obs.call('GetVideoSettings');
    res.json({
      success: true,
      baseWidth: v.baseWidth, baseHeight: v.baseHeight,
      outputWidth: v.outputWidth, outputHeight: v.outputHeight,
      fps: v.fpsDenominator ? v.fpsNumerator / v.fpsDenominator : null,
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/snapshot:
 *   get:
 *     summary: Full scene→source→filter tree (the OBS tab "Fetch OBS config" master button)
 *     description: Walks every scene, lists each scene's sources (with inputKind + group children), and attaches each unique source's filter list. One round-trip for the whole UI.
 *     responses:
 *       200: { description: "{ currentProgramScene, scenes: [{ sceneName, sources: [{ ..., filters }] }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/snapshot', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const { scenes } = await obs.call('GetSceneList');
    const { currentProgramSceneName } = await obs.call('GetCurrentProgramScene');
    const filterCache = new Map(); // sourceName -> filters[] (filters are per-source, scene-independent)
    const getFilters = async (name) => {
      if (filterCache.has(name)) return filterCache.get(name);
      const f = await getFiltersSafe(name);
      filterCache.set(name, f);
      return f;
    };
    const out = [];
    // GetSceneList returns newest-first; reverse so the UI order matches OBS (top = first).
    for (const scene of [...scenes].reverse()) {
      const sources = await listSceneSources(scene.sceneName);
      for (const s of sources) s.filters = await getFilters(s.sourceName);
      out.push({ sceneName: scene.sceneName, sceneIndex: scene.sceneIndex, sources });
    }
    res.json({ success: true, currentProgramScene: currentProgramSceneName, scenes: out });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/capture:
 *   get:
 *     summary: Deep snapshot of the FULL OBS state (the "Recapture current OBS" button)
 *     description: Like /snapshot but also captures each scene item's settable transform, each filter's kind+settings (not just enabled), and each unique input's own settings + audio (mute/volume/monitor type). Heavier than /snapshot — used only to save a complete Scene-collection OBS sub-state, not for the live authoring UI.
 *     responses:
 *       200: { description: "{ currentProgramScene, scenes: [{ sources:[{ ..., sceneItemTransform, filters:[{ ..., filterSettings }] }] }], inputs:[{ inputName, inputKind, inputSettings, audio }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/capture', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const { scenes } = await obs.call('GetSceneList');
    const { currentProgramSceneName } = await obs.call('GetCurrentProgramScene');
    const filterCache = new Map(); // sourceName -> deep filters[]
    const inputMap = new Map();    // inputName -> { inputName, inputKind, inputSettings, audio }
    const deepFilters = async (sourceName) => {
      if (filterCache.has(sourceName)) return filterCache.get(sourceName);
      let arr = [];
      try {
        const r = await obs.call('GetSourceFilterList', { sourceName });
        arr = r.filters.map((f) => ({ filterName: f.filterName, filterKind: f.filterKind, filterEnabled: f.filterEnabled, filterSettings: f.filterSettings ?? {} }));
      } catch { /* no filters */ }
      filterCache.set(sourceName, arr);
      return arr;
    };
    const captureInput = async (sourceName, inputKind) => {
      if (!inputKind || inputMap.has(sourceName)) return; // only real inputs, once each
      const entry = { inputName: sourceName, inputKind, inputSettings: {}, audio: null };
      try { const r = await obs.call('GetInputSettings', { inputName: sourceName }); entry.inputSettings = r.inputSettings ?? {}; } catch { /* ignore */ }
      try {
        const m = await obs.call('GetInputMute', { inputName: sourceName });
        const v = await obs.call('GetInputVolume', { inputName: sourceName });
        const mt = await obs.call('GetInputAudioMonitorType', { inputName: sourceName });
        entry.audio = { muted: m.inputMuted, volumeMul: v.inputVolumeMul, monitorType: mt.monitorType };
      } catch { /* input has no audio track */ }
      inputMap.set(sourceName, entry);
    };
    const out = [];
    for (const scene of [...scenes].reverse()) {
      const sources = await listSceneSources(scene.sceneName, true);
      for (const s of sources) {
        s.filters = await deepFilters(s.sourceName);
        await captureInput(s.sourceName, s.inputKind);
      }
      out.push({ sceneName: scene.sceneName, sceneIndex: scene.sceneIndex, sources });
    }
    res.json({ success: true, currentProgramScene: currentProgramSceneName, scenes: out, inputs: [...inputMap.values()] });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/apply-collection:
 *   post:
 *     summary: Restore a full OBS show/hide state — program scene + per-scene source visibilities + filter enables
 *     description: Atomic, best-effort. Switches to programScene (if given), then for every listed scene item sets its visibility WITHIN its own scene (nested scenes + groups handled), then sets every listed filter's enabled state. Per-item failures are collected, not fatal.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             properties:
 *               programScene: { type: string }
 *               sources: { type: array, items: { type: object, properties: { sceneName: { type: string }, sourceName: { type: string }, enabled: { type: boolean } } } }
 *               filters: { type: array, items: { type: object, properties: { sourceName: { type: string }, filterName: { type: string }, enabled: { type: boolean } } } }
 *     responses:
 *       200: { description: "{ applied: { scene, sources, filters }, errors: [] }" }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/apply-collection', async (req, res) => {
  const { programScene, sources, filters, filterPresets, inputs } = req.body || {};
  if (!requireObs(res)) return;
  const errors = [];
  let sceneApplied = false;
  let sourcesApplied = 0;
  let filtersApplied = 0;
  let presetsApplied = 0;
  let inputsApplied = 0;
  let transformsApplied = 0;
  try {
    // Apply order is INPUTS → FILTERS → SOURCES → SCENE. Every captured item's full state
    // (enabled AND disabled) is pushed; the program scene is switched LAST so the viewer
    // never sees the scene composited with stale source/filter states mid-apply.

    // 0. Inputs — restore each input's own settings + audio (mute / volume / monitor type).
    // Only present in full-capture snapshots; legacy collections carry no inputs.
    for (const inp of Array.isArray(inputs) ? inputs : []) {
      if (!inp || !inp.inputName) continue;
      try {
        if (inp.inputSettings && Object.keys(inp.inputSettings).length) {
          await obs.call('SetInputSettings', { inputName: inp.inputName, inputSettings: inp.inputSettings, overlay: true });
        }
        if (inp.audio) {
          if (typeof inp.audio.muted === 'boolean') await obs.call('SetInputMute', { inputName: inp.inputName, inputMuted: inp.audio.muted });
          if (typeof inp.audio.volumeMul === 'number') await obs.call('SetInputVolume', { inputName: inp.inputName, inputVolumeMul: inp.audio.volumeMul });
          if (inp.audio.monitorType) await obs.call('SetInputAudioMonitorType', { inputName: inp.inputName, monitorType: inp.audio.monitorType });
        }
        inputsApplied++;
      } catch (e) { errors.push(`input "${inp.inputName}": ${e.message}`); }
    }

    // 1. Filters — restore each captured filter's settings (if any), then its enabled state.
    for (const f of Array.isArray(filters) ? filters : []) {
      if (!f || !f.sourceName || !f.filterName) continue;
      try {
        if (f.filterSettings && Object.keys(f.filterSettings).length) {
          await obs.call('SetSourceFilterSettings', { sourceName: f.sourceName, filterName: f.filterName, filterSettings: f.filterSettings, overlay: true });
        }
        await obs.call('SetSourceFilterEnabled', { sourceName: f.sourceName, filterName: f.filterName, filterEnabled: !!f.enabled });
        filtersApplied++;
      } catch (e) { errors.push(`filter "${f.sourceName}/${f.filterName}": ${e.message}`); }
    }

    // 2. Sources — restore every captured scene item's visibility (and transform, if captured)
    // within its own scene. Resolving by (sceneName, sourceName) keeps the same source
    // independent across scenes, and findItemInScene descends into groups + nested scenes.
    for (const s of Array.isArray(sources) ? sources : []) {
      if (!s || !s.sceneName || !s.sourceName) continue;
      try {
        const loc = await findItemInScene(s.sceneName, s.sourceName);
        if (!loc) { errors.push(`source "${s.sceneName}/${s.sourceName}": not found`); continue; }
        await obs.call('SetSceneItemEnabled', { sceneName: loc.sceneName, sceneItemId: Number(loc.sceneItemId), sceneItemEnabled: !!s.enabled });
        sourcesApplied++;
        if (s.transform && typeof s.transform === 'object') {
          try {
            await obs.call('SetSceneItemTransform', { sceneName: loc.sceneName, sceneItemId: Number(loc.sceneItemId), sceneItemTransform: cleanTransform(s.transform) });
            transformsApplied++;
          } catch (e) { errors.push(`transform "${s.sceneName}/${s.sourceName}": ${e.message}`); }
        }
      } catch (e) { errors.push(`source "${s.sceneName}/${s.sourceName}": ${e.message}`); }
    }

    // 3. Filter presets — create-and-apply each preset's filter (with its settings) to every
    // target source. Idempotent: update settings if the filter name already exists, else create.
    for (const p of Array.isArray(filterPresets) ? filterPresets : []) {
      if (!p || !p.filterName || !p.filterKind || !Array.isArray(p.targets)) continue;
      for (const sourceName of p.targets) {
        if (!sourceName) continue;
        try {
          const existing = await obs.call('GetSourceFilterList', { sourceName });
          const found = existing.filters.find((f) => f.filterName === p.filterName);
          if (found) {
            if (p.filterSettings) await obs.call('SetSourceFilterSettings', { sourceName, filterName: p.filterName, filterSettings: p.filterSettings, overlay: true });
          } else {
            await obs.call('CreateSourceFilter', { sourceName, filterName: p.filterName, filterKind: p.filterKind, ...(p.filterSettings ? { filterSettings: p.filterSettings } : {}) });
          }
          await obs.call('SetSourceFilterEnabled', { sourceName, filterName: p.filterName, filterEnabled: p.enabled !== false });
          presetsApplied++;
        } catch (e) { errors.push(`preset "${p.filterName}"→"${sourceName}": ${e.message}`); }
      }
    }

    // 4. Scene — switch the program (visible) scene last, once everything is composed.
    if (programScene) {
      try { await obs.call('SetCurrentProgramScene', { sceneName: programScene }); sceneApplied = true; }
      catch (e) { errors.push(`scene "${programScene}": ${e.message}`); }
    }

    res.json({ success: true, applied: { scene: sceneApplied, sources: sourcesApplied, filters: filtersApplied, presets: presetsApplied, inputs: inputsApplied, transforms: transformsApplied }, errors });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message, errors });
  }
});

// ============================================================================
// Projectors (open a source/scene fullscreen on a physical monitor)
// ============================================================================

/**
 * @swagger
 * /api/obs/monitors:
 *   get:
 *     summary: List physical monitors (for projector placement)
 *     responses:
 *       200: { description: "{ monitors: [{ monitorName, monitorIndex, monitorWidth, monitorHeight, monitorPositionX, monitorPositionY }] }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/monitors', async (_req, res) => {
  if (!requireObs(res)) return;
  try {
    const { monitors } = await obs.call('GetMonitorList');
    res.json({ success: true, monitors });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

/**
 * @swagger
 * /api/obs/projectors:
 *   get:
 *     summary: The projector StudioMate currently manages (tracked, since OBS has no GetProjectorList)
 *     responses:
 *       200: { description: "{ managed: { monitorIndex, sourceName } | null }" }
 *       503: { description: OBS not connected }
 */
app.get('/api/obs/projectors', (_req, res) => {
  if (!requireObs(res)) return;
  res.json({ success: true, managed: managedProjector });
});

/**
 * @swagger
 * /api/obs/projector/source:
 *   post:
 *     summary: Open a fullscreen source/scene projector on a monitor (OBS "Open Source Projector")
 *     description: monitorIndex >= 0 opens fullscreen on that monitor; -1 opens a windowed projector. Empty sourceName projects the current program scene. With onlyIfNotOpen, skips when StudioMate already has that exact projector open (avoids stacking windows).
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             properties:
 *               sourceName: { type: string }
 *               monitorIndex: { type: integer, example: 1 }
 *               onlyIfNotOpen: { type: boolean, description: "Skip if the same projector is already tracked as open" }
 *     responses:
 *       200: { description: "{ opened, skipped, sourceName }" }
 *       503: { description: OBS not connected }
 */
app.post('/api/obs/projector/source', async (req, res) => {
  let { sourceName, monitorIndex, onlyIfNotOpen } = req.body || {};
  if (!requireObs(res)) return;
  try {
    // Empty sourceName → project the current program scene.
    if (!sourceName) ({ currentProgramSceneName: sourceName } = await obs.call('GetCurrentProgramScene'));
    const idx = monitorIndex == null ? -1 : Number(monitorIndex);
    // Dedup: a fullscreen monitor holds one projector, so match on monitor (+ source for
    // windowed). Skip re-opening the identical projector we already track as open.
    if (onlyIfNotOpen && managedProjector
      && managedProjector.monitorIndex === idx
      && (idx >= 0 || managedProjector.sourceName === sourceName)) {
      return res.json({ success: true, opened: false, skipped: true, sourceName });
    }
    await obs.call('OpenSourceProjector', { sourceName, monitorIndex: idx });
    managedProjector = { monitorIndex: idx, sourceName };
    res.json({ success: true, opened: true, skipped: false, sourceName });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

// ============================================================================
// Start
// ============================================================================

app.listen(PORT, () => {
  console.log(`\n${'='.repeat(70)}`);
  console.log('StudioMate OBS Control API');
  console.log(`${'='.repeat(70)}`);
  console.log(`Server:  http://localhost:${PORT}`);
  console.log(`Swagger: http://localhost:${PORT}/api/doc`);
  console.log(`OBS:     ${OBS_WS_ADDRESS}`);
  console.log(`Master:  ${masterEnabled ? 'ON — connecting' : 'OFF — idle until enabled'}`);
  console.log(`${'='.repeat(70)}\n`);
  if (masterEnabled) connectOBS();
});
