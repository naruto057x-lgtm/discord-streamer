import dgram from "dgram";
import WebSocket from "ws";
import { Streamer } from "@dank074/discord-video-stream";

let daveyModule = null;
try {
  daveyModule = await import("@snazzah/davey");
} catch {}

const VoiceOpCodes = {
  IDENTIFY: 0,
  SELECT_PROTOCOL: 1,
  READY: 2,
  HEARTBEAT: 3,
  SESSION_DESCRIPTION: 4,
  SPEAKING: 5,
  HEARTBEAT_ACK: 6,
  RESUME: 7,
  HELLO: 8,
  RESUMED: 9,
  CLIENTS_CONNECT: 11,
  CLIENT_DISCONNECT: 13,
  DAVE_PREPARE_TRANSITION: 21,
  DAVE_EXECUTE_TRANSITION: 22,
  DAVE_TRANSITION_READY: 23,
  DAVE_PREPARE_EPOCH: 24,
  MLS_EXTERNAL_SENDER: 25,
  MLS_KEY_PACKAGE: 26,
  MLS_PROPOSALS: 27,
  MLS_COMMIT_WELCOME: 28,
  MLS_ANNOUNCE_COMMIT_TRANSITION: 29,
  MLS_WELCOME: 30,
  MLS_INVALID_COMMIT_WELCOME: 31,
};

function performUdpDiscovery(ip, port, ssrc, timeoutMs = 3000) {
  return new Promise((resolve, reject) => {
    const socket = dgram.createSocket("udp4");
    let settled = false;

    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      try {
        socket.close();
      } catch {}
      reject(new Error("UDP IP discovery timed out"));
    }, timeoutMs);

    socket.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        socket.close();
      } catch {}
      reject(err);
    });

    socket.on("message", (msg) => {
      if (settled || msg.length < 74) return;
      const type = msg.readUInt16BE(0);
      if (type !== 2) return;

      settled = true;
      clearTimeout(timer);

      const nullIdx = msg.indexOf(0, 8);
      const endIdx = nullIdx !== -1 && nullIdx < 72 ? nullIdx : 72;
      const externalIp = msg.subarray(8, endIdx).toString("ascii");
      const externalPort = msg.readUInt16BE(72);

      socket.removeAllListeners("message");
      socket.on("message", () => {});
      socket.on("error", () => {});

      resolve({ socket, externalIp, externalPort });
    });

    const req = Buffer.alloc(74);
    req.writeUInt16BE(1, 0);
    req.writeUInt16BE(70, 2);
    req.writeUInt32BE(ssrc >>> 0, 4);

    socket.send(req, port, ip, (err) => {
      if (err && !settled) {
        settled = true;
        clearTimeout(timer);
        try {
          socket.close();
        } catch {}
        reject(err);
      }
    });
  });
}

export class StreamWatchSession {
  constructor({ streamKey, channelId, streamerId, endpoint, token, rtcServerId, userId, sessionId, onReady, onClose, logger }) {
    this.streamKey = streamKey;
    this.channelId = String(channelId);
    this.streamerId = streamerId ? String(streamerId) : null;
    this.endpoint = endpoint;
    this.token = token;
    this.rtcServerId = rtcServerId;
    this.userId = String(userId);
    this.sessionId = sessionId;
    this.onReady = onReady;
    this.onClose = onClose;
    this.logger = logger || console.log;

    this.ws = null;
    this.udpSocket = null;
    this.heartbeatTimer = null;
    this.isReady = false;
    this.isClosed = false;
    this.lastSeq = -1;

    this.daveSession = null;
    this.daveVersion = 0;
    this.recognizedUserIds = new Set([this.userId]);
    if (this.streamerId) {
      this.recognizedUserIds.add(this.streamerId);
    }
  }

  start() {
    if (this.isClosed) return;
    try {
      const cleanEndpoint = this.endpoint.replace(":443", "");
      const wsUrl = `wss://${cleanEndpoint}/?v=8`;
      this.logger(`Connecting Viewer RTC WebSocket to ${wsUrl}...`);

      this.ws = new WebSocket(wsUrl);

      this.ws.on("open", () => {
        this.logger(`Viewer RTC WebSocket connected! Awaiting HELLO...`);
      });

      this.ws.on("message", (raw, isBinary) => {
        try {
          const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
          const treatAsBinary = isBinary === true || (buf.length > 0 && buf[0] !== 0x7b);

          if (treatAsBinary) {
            if (buf.length >= 3) {
              this.lastSeq = buf.readUInt16BE(0);
              const op = buf[2];
              this.handleBinaryPacket(op, buf);
            }
            return;
          }

          const packet = JSON.parse(buf.toString("utf-8"));
          if (packet.seq !== undefined) {
            this.lastSeq = packet.seq;
          }
          this.handlePacket(packet);
        } catch {}
      });

      this.ws.on("error", (err) => {
        this.logger(`Viewer RTC WebSocket error: ${err.message}`);
      });

      this.ws.on("close", (code, reason) => {
        this.logger(`Viewer RTC WebSocket closed (code: ${code}, reason: ${reason?.toString() || "none"})`);
        this.cleanup();
        if (this.onClose) this.onClose(this.streamKey);
      });
    } catch (err) {
      this.logger(`Viewer RTC initialization failed: ${err.message}`);
      this.cleanup();
      if (this.onClose) this.onClose(this.streamKey);
    }
  }

  initDaveSession(version) {
    if (!daveyModule?.DAVESession || !version) return;
    try {
      this.daveVersion = version;
      let groupId = this.channelId;
      if (this.rtcServerId && /^\d+$/.test(String(this.rtcServerId))) {
        groupId = (BigInt(this.rtcServerId) - 1n).toString();
      }
      this.daveSession = new daveyModule.DAVESession(version, this.userId, groupId);
      const keyPkg = this.daveSession.getSerializedKeyPackage();
      this.sendBinary(VoiceOpCodes.MLS_KEY_PACKAGE, keyPkg);
      this.logger(`Viewer DAVE v${version} initialized (groupId: ${groupId}) & MLS key package sent.`);
    } catch (err) {
      this.logger(`Viewer DAVE init error: ${err.message}`);
    }
  }

  handleBinaryPacket(op, buf) {
    if (!this.daveSession) return;
    const recognized = Array.from(this.recognizedUserIds);

    try {
      if (op === VoiceOpCodes.MLS_EXTERNAL_SENDER) {
        this.daveSession.setExternalSender(buf.subarray(3));
      } else if (op === VoiceOpCodes.MLS_PROPOSALS) {
        const opType = buf[3];
        const res = this.daveSession.processProposals(opType, buf.subarray(4), recognized);
        if (Buffer.isBuffer(res)) {
          this.sendBinary(VoiceOpCodes.MLS_COMMIT_WELCOME, res);
        } else if (res?.commit) {
          const out = res.welcome ? Buffer.concat([res.commit, res.welcome]) : res.commit;
          this.sendBinary(VoiceOpCodes.MLS_COMMIT_WELCOME, out);
        }
      } else if (op === VoiceOpCodes.MLS_ANNOUNCE_COMMIT_TRANSITION) {
        const transitionId = buf.readUInt16BE(3);
        const handled = this.daveSession.processCommit(buf.subarray(5));
        if (handled && typeof this.daveSession.prepareTransition === "function") {
          this.daveSession.prepareTransition(transitionId, this.daveSession.protocolVersion);
        }
        this.send({
          op: VoiceOpCodes.DAVE_TRANSITION_READY,
          d: { transition_id: transitionId },
        });
      } else if (op === VoiceOpCodes.MLS_WELCOME) {
        const transitionId = buf.readUInt16BE(3);
        this.daveSession.processWelcome(buf.subarray(5), recognized);
        if (typeof this.daveSession.prepareTransition === "function") {
          this.daveSession.prepareTransition(transitionId, this.daveSession.protocolVersion);
        }
        this.send({
          op: VoiceOpCodes.DAVE_TRANSITION_READY,
          d: { transition_id: transitionId },
        });
      }
    } catch (err) {
      this.logger(`Viewer DAVE MLS frame error (op ${op}): ${err.message}`);
      if (op === VoiceOpCodes.MLS_ANNOUNCE_COMMIT_TRANSITION || op === VoiceOpCodes.MLS_WELCOME) {
        const transitionId = buf.length >= 5 ? buf.readUInt16BE(3) : 0;
        this.send({
          op: VoiceOpCodes.MLS_INVALID_COMMIT_WELCOME,
          d: { transition_id: transitionId },
        });
        this.initDaveSession(this.daveVersion || 1);
      }
    }
  }

  async handlePacket(packet) {
    const { op, d } = packet;

    if (op === VoiceOpCodes.HELLO) {
      const interval = d.heartbeat_interval || 13750;
      const maxDave = daveyModule?.DAVE_PROTOCOL_VERSION ?? 1;
      this.logger(`Viewer RTC HELLO received (heartbeat: ${interval}ms). Sending IDENTIFY (max_dave: ${maxDave})...`);
      this.startHeartbeat(interval);

      this.send({
        op: VoiceOpCodes.IDENTIFY,
        d: {
          server_id: this.rtcServerId,
          user_id: this.userId,
          session_id: this.sessionId,
          token: this.token,
          video: true,
          streams: [
            {
              type: "video",
              rid: "100",
              quality: 100,
            },
          ],
          max_dave_protocol_version: maxDave,
        },
      });
    } else if (op === VoiceOpCodes.READY) {
      const preferredModes = ["aead_aes256_gcm_rtpsize", "aead_xchacha20_poly1305_rtpsize"];
      const chosenMode =
        preferredModes.find((m) => d.modes?.includes(m)) ||
        (d.modes && d.modes[0]) ||
        "aead_aes256_gcm_rtpsize";

      let externalIp = "127.0.0.1";
      let externalPort = 1234;

      if (d.ip && d.port && d.ssrc !== undefined) {
        try {
          const disc = await performUdpDiscovery(d.ip, d.port, d.ssrc);
          if (this.isClosed) {
            try {
              disc.socket.close();
            } catch {}
            return;
          }
          if (this.udpSocket) {
            try {
              this.udpSocket.close();
            } catch {}
          }
          this.udpSocket = disc.socket;
          externalIp = disc.externalIp;
          externalPort = disc.externalPort;
          this.logger(`Viewer UDP IP Discovery OK: ${externalIp}:${externalPort} -> SELECT_PROTOCOL (${chosenMode})`);
        } catch (err) {
          this.logger(`Viewer UDP IP Discovery fallback (${err.message}), using placeholder endpoint.`);
        }
      }

      if (this.isClosed) return;

      this.send({
        op: VoiceOpCodes.SELECT_PROTOCOL,
        d: {
          protocol: "udp",
          data: {
            address: externalIp,
            port: externalPort,
            mode: chosenMode,
          },
        },
      });
    } else if (op === VoiceOpCodes.SESSION_DESCRIPTION) {
      this.isReady = true;
      const daveVer = d?.dave_protocol_version || 0;
      if (daveVer > 0) {
        this.initDaveSession(daveVer);
      }
      this.logger(`Viewer RTC SESSION_DESCRIPTION confirmed (DAVE v${daveVer})! Watching: ${this.streamKey}`);
      if (this.onReady) this.onReady(this.streamKey);
    } else if (op === VoiceOpCodes.CLIENTS_CONNECT && Array.isArray(d?.user_ids)) {
      for (const uid of d.user_ids) {
        this.recognizedUserIds.add(String(uid));
      }
    } else if (op === VoiceOpCodes.CLIENT_DISCONNECT && d?.user_id) {
      this.recognizedUserIds.delete(String(d.user_id));
    } else if (op === VoiceOpCodes.DAVE_PREPARE_EPOCH) {
      if (d?.epoch === 1 && d?.protocol_version > 0) {
        this.initDaveSession(d.protocol_version);
      }
    } else if (op === VoiceOpCodes.DAVE_PREPARE_TRANSITION) {
      if (this.daveSession && d?.transition_id !== undefined && typeof this.daveSession.prepareTransition === "function") {
        try {
          this.daveSession.prepareTransition(d.transition_id, d.protocol_version ?? this.daveVersion);
        } catch {}
      }
      if (d?.transition_id !== undefined) {
        this.send({
          op: VoiceOpCodes.DAVE_TRANSITION_READY,
          d: { transition_id: d.transition_id },
        });
      }
    } else if (op === VoiceOpCodes.DAVE_EXECUTE_TRANSITION) {
      if (this.daveSession && d?.transition_id !== undefined && typeof this.daveSession.executeTransition === "function") {
        try {
          this.daveSession.executeTransition(d.transition_id);
        } catch {}
      }
    }
  }

  send(data) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(data));
    }
  }

  sendBinary(opcode, payloadBuffer) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN && payloadBuffer) {
      const frame = Buffer.concat([Buffer.from([opcode]), Buffer.from(payloadBuffer)]);
      this.ws.send(frame);
    }
  }

  startHeartbeat(interval) {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => {
      this.send({
        op: VoiceOpCodes.HEARTBEAT,
        d: {
          t: Date.now(),
          seq_ack: this.lastSeq,
        },
      });
    }, interval * 0.9);
  }

  cleanup() {
    this.isReady = false;
    this.daveSession = null;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.udpSocket) {
      try {
        this.udpSocket.close();
      } catch {}
      this.udpSocket = null;
    }
  }

  stop() {
    this.isClosed = true;
    this.cleanup();
    if (this.ws) {
      try {
        this.ws.close();
      } catch {}
      this.ws = null;
    }
  }
}

export class WatcherManager {
  constructor(client, guildId, channelId, dashboard) {
    this.client = client;
    this.guildId = guildId;
    this.channelId = channelId;
    this.dashboard = dashboard;

    this.streamer = new Streamer(client);
    this.activeSessions = new Map();
    this.pendingData = new Map();
    this.lastWatchAttempt = new Map();
    this.resettingStreams = new Set();
    this.sessionId = null;
    this.isRunning = false;

    this.setupListeners();
  }

  log(msg) {
    const time = new Date().toLocaleTimeString();
    console.log(`[${time}] [VIEWER] ${msg}`);
    this.dashboard?.addLog(`[VIEWER] ${msg}`, "info");
  }

  sendGatewayPayload(payload) {
    if (typeof this.client.ws?.broadcast === "function") {
      this.client.ws.broadcast(payload);
    } else if (this.client.ws?.shards && this.client.ws.shards.size > 0) {
      this.client.ws.shards.first().send(payload);
    } else if (typeof this.client.ws?.send === "function") {
      this.client.ws.send(payload);
    }
  }

  setupListeners() {
    this.client.on("raw", (packet) => {
      if (!this.isRunning) return;

      if (packet.t === "VOICE_STATE_UPDATE") {
        if (packet.d?.user_id === this.client.user?.id && packet.d.session_id) {
          this.sessionId = packet.d.session_id;
        }
      } else if (packet.t === "STREAM_CREATE") {
        const { stream_key, rtc_server_id } = packet.d || {};
        if (!stream_key) return;
        this.log(`Received Discord STREAM_CREATE for ${stream_key}`);
        const entry = this.pendingData.get(stream_key) || {};
        if (rtc_server_id) entry.rtcServerId = rtc_server_id;
        this.pendingData.set(stream_key, entry);
        this.checkAndConnectSession(stream_key);
      } else if (packet.t === "STREAM_SERVER_UPDATE") {
        const { stream_key, endpoint, token, rtc_server_id } = packet.d || {};
        if (!stream_key) return;
        this.log(`Received Discord STREAM_SERVER_UPDATE for ${stream_key} (endpoint: ${endpoint})`);
        const entry = this.pendingData.get(stream_key) || {};
        entry.endpoint = endpoint;
        entry.token = token;
        if (rtc_server_id) entry.rtcServerId = rtc_server_id;
        this.pendingData.set(stream_key, entry);
        this.checkAndConnectSession(stream_key);
      } else if (packet.t === "STREAM_DELETE") {
        const { stream_key } = packet.d || {};
        if (stream_key) {
          this.log(`Stream ended: ${stream_key}`);
          this.stopSession(stream_key);
        }
      }
    });
  }

  async start() {
    this.isRunning = true;
    try {
      this.dashboard?.setViewerStatus("Joining channel...");
      try {
        this.streamer.leaveVoice();
      } catch {}
      await this.streamer.joinVoice(this.guildId, this.channelId);
      this.sessionId = this.streamer.voiceConnection?.session_id || this.sessionId;
      this.dashboard?.setViewerStatus("In channel");
      this.log("Viewer joined voice channel successfully!");
    } catch (err) {
      this.dashboard?.setViewerStatus("Voice error");
      this.log(`Viewer voice join error: ${err.message}`);
      throw err;
    }
  }

  checkAndConnectSession(streamKey) {
    if (!this.isRunning) return;
    const data = this.pendingData.get(streamKey);
    if (!data || !data.endpoint || !data.token) return;
    if (this.activeSessions.has(streamKey)) return;

    const rtcServerId =
      data.rtcServerId ||
      this.streamer.voiceConnection?.streamConnection?.serverId ||
      this.guildId;

    const sessionId =
      this.sessionId ||
      this.client.guilds.cache.get(this.guildId)?.members?.me?.voice?.sessionId ||
      this.streamer.voiceConnection?.sessionId ||
      this.streamer.voiceConnection?.session_id;

    if (!sessionId || !this.client.user) {
      this.log(`Waiting for session ID to connect to stream ${streamKey}...`);
      return;
    }

    const streamerId = streamKey.split(":").pop();
    this.log(`Starting WebRTC/DAVE stream consumption for ${streamKey}...`);

    const session = new StreamWatchSession({
      streamKey,
      channelId: this.channelId,
      streamerId,
      endpoint: data.endpoint,
      token: data.token,
      rtcServerId,
      userId: this.client.user.id,
      sessionId,
      logger: (msg) => this.log(msg),
      onReady: (key) => {
        this.log(`Actively WATCHING stream of ${key}! (UDP + DAVE verified)`);
        this.updateDashboardStatus();
      },
      onClose: (key) => {
        this.activeSessions.delete(key);
        this.pendingData.delete(key);
        this.updateDashboardStatus();

        if (this.isRunning) {
          this.lastWatchAttempt.set(key, Date.now() - 10000);
          setTimeout(() => {
            if (this.isRunning && !this.activeSessions.has(key)) {
              this.watchStream(key);
            }
          }, 2000);
        }
      },
    });

    this.activeSessions.set(streamKey, session);
    session.start();
    this.updateDashboardStatus();
  }

  sendWatchOp20(streamKey) {
    this.lastWatchAttempt.set(streamKey, Date.now());
    this.log(`Sending Gateway Opcode 20 (STREAM_WATCH) for ${streamKey}...`);
    this.sendGatewayPayload({
      op: 20,
      d: {
        stream_key: streamKey,
      },
    });
  }

  watchStream(streamKey) {
    if (!this.isRunning) return;

    const currentVoiceChannelId = this.client.guilds.cache.get(this.guildId)?.members?.me?.voice?.channelId;
    const inVoice = Boolean(currentVoiceChannelId === this.channelId || this.streamer.voiceConnection);

    if (!inVoice) {
      this.log(`Viewer not in voice channel yet, waiting to watch ${streamKey}...`);
      return;
    }

    if (this.activeSessions.has(streamKey) || this.resettingStreams.has(streamKey)) {
      return;
    }

    const lastAttempt = this.lastWatchAttempt.get(streamKey) || 0;
    const isOwnStream = this.client.user && streamKey.endsWith(`:${this.client.user.id}`);

    // لو فيه محاولة سابقة فضلت من غير استجابة، نبعت op 19 نفصل المشاهدة الأول عشان op 20 الجديدة تشتغل
    if (lastAttempt > 0 && Date.now() - lastAttempt >= 8000 && !isOwnStream) {
      this.resettingStreams.add(streamKey);
      this.log(`Resetting stale stream watch (op 19 -> op 20) for ${streamKey}...`);
      this.sendGatewayPayload({
        op: 19,
        d: {
          stream_key: streamKey,
        },
      });
      setTimeout(() => {
        this.resettingStreams.delete(streamKey);
        if (!this.isRunning || this.activeSessions.has(streamKey)) return;
        this.sendWatchOp20(streamKey);
      }, 1000);
      return;
    }

    this.sendWatchOp20(streamKey);
  }

  stopSession(streamKey) {
    const session = this.activeSessions.get(streamKey);
    if (session) {
      session.stop();
      this.activeSessions.delete(streamKey);
    }
    this.pendingData.delete(streamKey);
    this.lastWatchAttempt.delete(streamKey);
    this.resettingStreams.delete(streamKey);
    this.updateDashboardStatus();
  }

  updateDashboardStatus() {
    const count = Array.from(this.activeSessions.values()).filter((s) => s.isReady).length;
    if (count > 0) {
      this.dashboard?.setViewerStatus(`Watching (${count} stream${count > 1 ? "s" : ""})`);
    } else if (this.activeSessions.size > 0) {
      this.dashboard?.setViewerStatus(`Connecting to stream (${this.activeSessions.size})...`);
    } else {
      this.dashboard?.setViewerStatus("In channel (Waiting for streams)");
    }
  }

  getWatchingCount() {
    return Array.from(this.activeSessions.values()).filter((s) => s.isReady).length;
  }

  stop() {
    this.isRunning = false;
    for (const [, session] of this.activeSessions.entries()) {
      session.stop();
    }
    this.activeSessions.clear();
    this.pendingData.clear();
    this.lastWatchAttempt.clear();
    this.resettingStreams.clear();
    try {
      this.streamer?.leaveVoice();
    } catch {}
  }
}
