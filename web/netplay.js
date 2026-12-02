// Netplay transport, shared by the page (c07.js) and the headless Node harness (node_env.js).
//
// Connects to a room on the Worker (worker.js: NetplayRoom), shows the lobby through callbacks, and once the
// host starts the session moves lockstep messages between this peer's game (host/netplay.c) and the room:
// it drains the game's outbox (our pad inputs, state hashes) into the socket and feeds what other peers
// send into the game. Plain script: the page loads it with <script>, Node with require().
(function (root) {
  'use strict';


  // Room client. opts: { url (ws(s)://.../netplay/<CODE>?ticket=...), name, version, iceServers (STUN/TURN
  // for the direct channels, from the ticket), relayOnly (direct channels only through TURN), testLoss (tests:
  // drop this fraction of direct packets on arrival), onLobby(lobby),
  // onStart(session), onLeft(slot), onError(message), onClose(), reconnectUrl() (async: a fresh url with a
  // new ticket), onReconnect(state) }. If the room connection drops during a game it reconnects, rejoins
  // its slot and resends its recent inputs (the others wait in lockstep meanwhile).
  //
  // Inputs go through the room (a relay every peer can reach) and, where WebRTC is available, also over a
  // direct data channel to each peer, set up through the room in the lobby. The game stores each frame's
  // input idempotently, so duplicates are harmless and the faster path wins. The direct channels don't
  // retransmit (a resend would come long after the room's copy); instead every packet also repeats our last
  // few inputs, so a lost one is covered by the next, a frame later. Round trips to the room and
  // over each direct channel are measured (pings 4 times a second; the 90th percentile of the last 40, so
  // jitter counts) and reported, so the lobby can pick an input delay that covers the slowest pair of
  // players (autoDelay).

  // Round-trip samples over one path, summarised as a 90th percentile.
  function trip() {
    const samples = [];
    return {
      add(ms) { samples.push(ms); if (samples.length > 40) samples.shift(); },
      p90() {
        if (!samples.length) return 0;
        const sorted = [...samples].sort((a, b) => a - b);
        return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * 0.9))];
      },
    };
  }

  function connect(opts) {
    let ws = null;
    let started = false, closing = false, retries = 0, heard = Date.now();
    const history = [];       // our recent input batches, resent after a reconnect
    const HISTORY = 600;
    const recent = [];        // our last few inputs, repeated in every direct packet
    const REPEAT = 8;
    let game = null;          // the Emscripten module once attached
    let timer = null;
    let me = -1;
    const early = [];         // input batches that arrive before the game is attached
    const roomTrip = trip();
    let lastRemote = 0, lastVia = '', gapNoted = 0;   // diagnostics: when and over what the last remote input arrived
    let rtt = 0, reported = 0;   // round trip to the room (90th percentile), and the value the room last heard
    const peers = new Map();  // slot -> { pc, dc, trip, rtt }
    const p2pReported = {};
    const send = (m) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(m)); };
    // Diagnostics for freezes ("waiting for players" for seconds): say on the console, at the moment it
    // happens, whether this page itself was frozen or throttled, or the other side stopped sending.
    let loopT = performance.now();
    const watchdog = setInterval(() => {
      const now = performance.now();
      const lag = now - loopT - 250;
      loopT = now;
      if (lag > 1000) console.warn(`[netplay] THIS page was frozen or throttled for ${Math.round(lag)} ms (hidden=${typeof document !== 'undefined' && document.hidden})`);
      if (started && lastRemote && Date.now() - lastRemote > 3000 && Date.now() - gapNoted > 5000) {
        gapNoted = Date.now();
        const dcs = [...peers.entries()].map(([sl, p]) => `p${sl + 1}: dc=${p.dc?.readyState} ice=${p.pc.iceConnectionState}`).join(', ');
        console.warn(`[netplay] no input from the other player for ${Math.round((Date.now() - lastRemote) / 1000)} s (last via ${lastVia}); room socket=${ws ? ws.readyState : 'none'}, silent ${Math.round((Date.now() - heard) / 1000)} s; ${dcs}; hidden=${typeof document !== 'undefined' && document.hidden}`);
      }
    }, 250);
    const ping = setInterval(() => {
      // in a game, a room connection that has gone quiet (pongs come 4 times a second) is dead even if the
      // browser hasn't noticed yet: drop it and reconnect
      if (started && !closing && ws && ws.readyState === 1 && Date.now() - heard > 5000) abandon();
      send({ t: 'ping', ts: Date.now() });
      for (const p of peers.values()) if (p.dc?.readyState === 'open') p.dc.send(JSON.stringify({ t: 'ping', ts: Date.now() }));
      // direct round trips, for the lobby and the auto delay: sent when one moves by more than 5 ms
      const p2p = {};
      let changed = false;
      for (const [slot, p] of peers) {
        if (!p.rtt) continue;
        p2p[slot] = Math.round(p.rtt);
        if (Math.abs(p2p[slot] - (p2pReported[slot] || 0)) > 5) changed = true;
      }
      if (changed) { Object.assign(p2pReported, p2p); send({ t: 'p2p', rtt: p2p }); }
    }, 250);

    function open(url, rejoin) {
      ws = new WebSocket(url);
      heard = Date.now();
      ws.onopen = () => {
        retries = 0;
        heard = Date.now();
        if (rejoin) send({ t: 'rejoin', slot: me, version: opts.version });
        else send({ t: 'hello', name: opts.name, version: opts.version });
        send({ t: 'ping', ts: Date.now() });
      };
      ws.onclose = () => {
        if (started && !closing) { reconnect(); return; }
        if (timer) { if (timer.terminate) timer.terminate(); else clearInterval(timer); }
        clearInterval(ping);
        clearInterval(watchdog);
        for (const p of peers.values()) p.pc?.close();
        opts.onClose?.();
      };
      ws.onerror = () => { if (!started) opts.onError?.('Connection to the game room failed.'); };
      ws.onmessage = (ev) => { heard = Date.now(); onSocketMessage(ev); };
    }
    function abandon() {
      const old = ws;
      old.onclose = old.onmessage = old.onerror = null;
      try { old.close(); } catch { /* already gone */ }
      reconnect();
    }
    async function reconnect() {
      opts.onReconnect?.('connecting');
      await new Promise((r) => setTimeout(r, Math.min(5000, 500 * 2 ** retries++)));
      try { open(opts.reconnectUrl ? await opts.reconnectUrl() : opts.url, true); }
      catch { reconnect(); }
    }

    function onMessage(m, from) {
      if (from && opts.testLoss && Math.random() < opts.testLoss) return;
      if (m.t === 'in') { lastRemote = Date.now(); lastVia = from ? 'direct' : 'room'; if (game) deliver(game, m); else early.push(m); }
      else if (m.t === 'ping' && from) from.dc.send(JSON.stringify({ t: 'pong', ts: m.ts }));
      else if (m.t === 'pong') {
        const ms = Date.now() - m.ts;
        if (from) { from.trip.add(ms); from.rtt = from.trip.p90(); }
        else {
          roomTrip.add(ms);
          rtt = roomTrip.p90();
          if (Math.abs(rtt - reported) > 5 || !reported) { reported = rtt; send({ t: 'rtt', ms: rtt }); }
        }
      }
    }

    // ---- direct channels (browser only)
    const webrtc = typeof RTCPeerConnection !== 'undefined';
    function peer(slot) {
      let p = peers.get(slot);
      if (p) return p;
      // Servers from the room's ticket (if any) plus Metered. The Metered list needs the TCP and TLS
      // entries: on a network that blocks UDP (CGNAT ISPs), "turn:...:443" alone still means UDP and never
      // connects, which is why the Metered dashboard showed 0 MB used.
      const metered = { username: '3e5ddc23357447ee568158bb', credential: 'uqq5y+E49Ea1ADIT' };
      const pc = new RTCPeerConnection({
        iceServers: [
          ...(opts.iceServers || []),
          { urls: 'stun:stun.relay.metered.ca:80' },
          { urls: 'turn:global.relay.metered.ca:80', ...metered },
          { urls: 'turn:global.relay.metered.ca:80?transport=tcp', ...metered },
          { urls: 'turn:global.relay.metered.ca:443', ...metered },
          { urls: 'turns:global.relay.metered.ca:443?transport=tcp', ...metered },
        ],
        iceTransportPolicy: opts.relayOnly ? 'relay' : 'all',
      });
      p = { pc, dc: null, trip: trip(), rtt: 0, sig: Promise.resolve(), pending: [] };
      peers.set(slot, p);
      // diagnostics: which candidates get gathered (host/srflx/relay), TURN errors, and the connection state
      pc.oniceconnectionstatechange = () => {
        console.log(`[netplay] ice to player ${slot + 1}: ${pc.iceConnectionState}`);
        if (pc.iceConnectionState === 'failed' && me < slot) { try { pc.restartIce(); } catch { /* closed */ } }
      };
      pc.onnegotiationneeded = () => {   // fires for restartIce(); the first offer is made below
        if (me < slot && pc.remoteDescription) {
          pc.createOffer({ iceRestart: true }).then((o) => pc.setLocalDescription(o))
            .then(() => send({ t: 'sig', to: slot, data: { sdp: pc.localDescription.toJSON() } })).catch(() => {});
        }
      };
      pc.onicecandidateerror = (e) => console.warn(`[netplay] ice error ${e.errorCode} ${e.url || ''} ${e.errorText || ''}`);
      const use = (dc) => {
        p.dc = dc;
        dc.onopen = () => describePath(slot, pc);
        dc.onmessage = (ev) => { try { onMessage(JSON.parse(ev.data), p); } catch { /* bad frame */ } };
      };
      pc.onicecandidate = (ev) => {
        if (!ev.candidate) return;
        console.log(`[netplay] local candidate: ${ev.candidate.type} ${ev.candidate.protocol}`);
        send({ t: 'sig', to: slot, data: { candidate: ev.candidate.toJSON() } });
      };
      pc.ondatachannel = (ev) => use(ev.channel);
      if (me < slot) {   // the lower slot makes the offer
        use(pc.createDataChannel('inputs', { ordered: false, maxRetransmits: 0 }));
        pc.createOffer().then((o) => pc.setLocalDescription(o)).then(() => send({ t: 'sig', to: slot, data: { sdp: pc.localDescription.toJSON() } }));
      }
      return p;
    }
    // Logs how a direct channel connected: host/srflx = straight between the players, relay = through TURN.
    async function describePath(slot, pc) {
      try {
        const stats = await pc.getStats();
        let pair = null;
        stats.forEach((r) => { if (r.type === 'transport' && r.selectedCandidatePairId) pair = stats.get(r.selectedCandidatePairId); });
        stats.forEach((r) => { if (!pair && r.type === 'candidate-pair' && r.nominated && r.state === 'succeeded') pair = r; });
        const local = pair && stats.get(pair.localCandidateId), remote = pair && stats.get(pair.remoteCandidateId);
        console.log(`[netplay] direct channel to player ${slot + 1}: ${local?.candidateType || '?'} -> ${remote?.candidateType || '?'}`);
      } catch (e) { console.warn('[netplay] getStats:', e); }
    }
    // Signals are handled one at a time per peer: an ICE candidate that arrived while the offer or answer was
    // still being applied used to hit a connection without a remote description and was silently dropped.
    function onSignal(from, data) {
      const p = peer(from);
      const { pc } = p;
      const addCandidate = (c) => pc.addIceCandidate(c).catch((e) => console.warn('[netplay] addIceCandidate:', e.message || e));
      p.sig = p.sig.then(async () => {
        if (data.sdp) {
          await pc.setRemoteDescription(data.sdp);
          // candidates that beat the offer/answer here (the sender's onicecandidate fires while its own
          // setLocalDescription is still resolving, so they can overtake the SDP) were parked: apply them now
          for (const c of p.pending.splice(0)) await addCandidate(c);
          if (data.sdp.type === 'offer') {
            await pc.setLocalDescription(await pc.createAnswer());
            send({ t: 'sig', to: from, data: { sdp: pc.localDescription.toJSON() } });
          }
        } else if (data.candidate) {
          if (pc.remoteDescription) await addCandidate(data.candidate);
          else p.pending.push(data.candidate);
        }
      }).catch((e) => console.warn('webrtc:', e));
      return p.sig;
    }

    function onSocketMessage(ev) {
      let m;
      try { m = JSON.parse(ev.data); } catch { return; }
      if (m.t === 'lobby') {
        me = m.you;
        if (webrtc) {
          const present = new Set(m.players.map((p) => p.slot));
          for (const [slot, p] of peers) if (!present.has(slot)) { p.pc.close(); peers.delete(slot); }
          for (const p of m.players) if (p.slot > me) peer(p.slot);
        }
        opts.onLobby?.(m);
      } else if (m.t === 'start') { started = true; opts.onStart?.(m); }
      else if (m.t === 'rejoined') {   // back in the game: resend what may have been lost
        for (const text of history) ws.send(text);
        opts.onReconnect?.('rejoined');
      }
      else if (m.t === 'error') opts.onError?.(m.msg);
      else if (m.t === 'sig' && webrtc) onSignal(m.from, m.data).catch((e) => console.warn('webrtc:', e));
      else if (m.t === 'left') { if (game) game._netplay_player_left(m.slot); opts.onLeft?.(m.slot); }
      else onMessage(m, null);
    }

    function deliver(M, m) {
      for (const [s, f, b, lx, ly, rx, ry, dt] of m.d || []) M._netplay_remote_input(s, f, b, lx, ly, rx, ry, dt >>> 0);
      for (const [s, f, lo, hi] of m.h || []) M._netplay_remote_hash(s, f, lo, hi);
    }

    // Drains the game's outbox to the room and every open direct channel.
    function pump() {
      if (!game) return;
      const d = [], h = [];
      while (game._netplay_pop()) {
        const v = [];
        for (let i = 0; i < 10; i++) v.push(game._netplay_msg(i));
        if (v[0] === 1) d.push([...v.slice(1, 8), v[8] >>> 0]);   // input: slot, frame, buttons, axes, frame time (us)
        else if (v[0] === 2) h.push([v[1], v[2], v[8] >>> 0, v[9] >>> 0]);   // hash: slot, frame, lo, hi
      }
      if (!d.length && !h.length) return;
      const text = JSON.stringify({ t: 'in', d, h });
      history.push(text);
      if (history.length > HISTORY) history.shift();
      if (ws.readyState === 1) ws.send(text);
      recent.push(...d);
      recent.splice(0, recent.length - REPEAT);
      const direct = JSON.stringify({ t: 'in', d: recent, h });
      for (const p of peers.values()) if (p.dc?.readyState === 'open') p.dc.send(direct);
    }

    open(opts.url, false);

    return {
      start(delay) { send({ t: 'start', delay }); },
      // Hooks a running game up to the room (after it was started with the session's settings).
      // The game thread kicks the pump as soon as it queues a message (host/netplay.c); the timer is a
      // safety net.
      attach(M, pollMs = 8) {
        game = M;
        M.c07NetplayPump = pump;
        for (const m of early.splice(0)) deliver(M, m);
        // from a Worker where there is one: a hidden page's setInterval runs once a second
        try {
          timer = new Worker(URL.createObjectURL(new Blob([`setInterval(() => postMessage(0), ${pollMs});`], { type: 'text/javascript' })));
          timer.onmessage = () => pump();
        } catch { timer = setInterval(pump, pollMs); }
      },
      close() { closing = true; ws.close(); },
      testDrop() { abandon(); },   // tests: lose the room connection as a network drop would
      rtt: () => rtt,
      direct: () => [...peers.entries()].filter(([, p]) => p.dc?.readyState === 'open').map(([slot]) => slot),
      // for the game's status line: the round trip the inputs are riding on (the slowest direct channel,
      // else the room)
      trips: () => {
        const open = [...peers.values()].filter((p) => p.dc?.readyState === 'open');
        return { room: Math.round(rtt), direct: open.length ? Math.round(Math.max(...open.map((p) => p.rtt))) : 0 };
      },
    };
  }

  // Input delay (frames at 60 Hz) covering the slowest pair of players. An input sent at Present f is
  // needed by the others at their Present f + D - 1, so D - 1 frames must cover the one-way trip (half the
  // direct round trip where there is one, else the two trips to the room) plus up to one frame: each
  // player's Presents follow their own display, and the two displays' phases differ by anything up to a
  // frame (headless peers on one machine showed a 14 ms offset stalling every frame at D = 2). The round
  // trips are 90th percentiles of the lobby's pings, so jitter is already in them; 3 ms covers the rest.
  function autoDelay(players) {
    let oneWay = 0;
    for (const a of players)
      for (const b of players) {
        if (a.slot >= b.slot) continue;
        const direct = Math.max(a.p2p?.[b.slot] || 0, b.p2p?.[a.slot] || 0);
        const viaRoom = ((a.rtt || 0) + (b.rtt || 0)) / 2;
        oneWay = Math.max(oneWay, direct ? Math.min(direct / 2, viaRoom) : viaRoom);
      }
    return Math.max(2, Math.min(30, Math.ceil((oneWay + 3) / (1000 / 60)) + 2));
  }

  // Environment for a peer's game: deterministic simulation, this peer's slot, the session's settings.
  function gameEnv(session) {
    return {
      C07_DETERMINISTIC: '1', C07_NETPLAY: '1', C07_NP_PLAYERS: String(session.players),
      C07_NP_SLOT: String(session.you), C07_NP_DELAY: String(session.delay), C07_PADS: String(session.players),
    };
  }

  const api = { connect, gameEnv, autoDelay };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.C07Netplay = api;
})(typeof self !== 'undefined' ? self : this);
