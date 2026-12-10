import WebSocket from "ws";
import { Streamer } from "@dank074/discord-video-stream";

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
  DAVE_PREPARE_TRANSITION: 21,
  DAVE_EXECUTE_TRANSITION: 22,
  DAVE_TRANSITION_READY: 23,
  DAVE_PREPARE_EPOCH: 24,
};

export class StreamWatchSession {
  constructor({ streamKey, endpoint, token, rtcServerId, userId, sessionId, onReady, onClose, logger }) {
    this.streamKey = streamKey;
    this.endpoint = endpoint;
    this.token = token;
    this.rtcServerId = rtcServerId;
    this.userId = userId;
    this.sessionId = sessionId;
    this.onReady = onReady;
    this.onClose = onClose;
    this.logger = logger || console.log;

    this.ws = null;
    this.heartbeatTimer = null;
    this.isReady = false;
    this.isClosed = false;
    this.lastSeq = 0;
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

      this.ws.on("message", (raw) => {
        try {
          const str = raw.toString("utf-8");
          if (!str.startsWith("{")) return;
          const packet = JSON.parse(str);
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

  handlePacket(packet) {
    const { op, d } = packet;

    if (op === VoiceOpCodes.HELLO) {
      const interval = d.heartbeat_interval || 13750;
      this.logger(`Viewer RTC HELLO received (heartbeat: ${interval}ms). Sending IDENTIFY with DAVE E2EE...`);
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
          max_dave_protocol_version: 1,
        },
      });
    } else if (op === VoiceOpCodes.READY) {
      // إرسال Select Protocol فوراً لإتمام الـ Handshake ومنع خطأ 4006
      const chosenMode = (d.modes && d.modes[0]) || "aead_aes256_gcm_rtpsize";
      this.logger(`Viewer RTC READY received! Completing handshake with SELECT_PROTOCOL (${chosenMode})...`);

      this.send({
        op: VoiceOpCodes.SELECT_PROTOCOL,
        d: {
          protocol: "udp",
          data: {
            address: "127.0.0.1",
            port: 1234,
            mode: chosenMode,
          },
        },
      });
    } else if (op === VoiceOpCodes.SESSION_DESCRIPTION) {
      // الـ Handshake اكتمل بنجاح تام وتم تثبيت الجلسة على سيرفرات ديسكورد
      this.isReady = true;
      this.logger(`Viewer RTC SESSION_DESCRIPTION confirmed! Active consumption locked 24/7 for: ${this.streamKey}`);
      if (this.onReady) this.onReady(this.streamKey);
    } else if (op === VoiceOpCodes.DAVE_PREPARE_TRANSITION || op === VoiceOpCodes.DAVE_PREPARE_EPOCH) {
      if (d?.transition_id !== undefined) {
        this.send({
          op: VoiceOpCodes.DAVE_TRANSITION_READY,
          d: {
            transition_id: d.transition_id,
          },
        });
      }
    }
  }

  send(data) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(data));
    }
  }

  startHeartbeat(interval) {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => {
      // إرسال تركيبة Gateway v8 الصحيحة مع seq_ack
      this.send({
        op: VoiceOpCodes.HEARTBEAT,
        d: {
          t: Date.now(),
          seq_ack: this.lastSeq || 0,
        },
      });
    }, interval * 0.9);
  }

  cleanup() {
    this.isReady = false;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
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
    this.sessionId = null;
    this.isRunning = false;

    this.setupListeners();
  }

  log(msg) {
    const time = new Date().toLocaleTimeString();
    console.log(`[${time}] [VIEWER] ${msg}`);
    this.dashboard?.addLog(`[VIEWER] ${msg}`, "info");
  }

  setupListeners() {
    this.client.on("raw", (packet) => {
      if (!this.isRunning) return;

      if (packet.t === "VOICE_STATE_UPDATE") {
        if (packet.d?.user_id === this.client.user?.id) {
          if (packet.d.session_id) {
            this.sessionId = packet.d.session_id;
          }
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
    if (!data || !data.endpoint || !data.token) {
      return;
    }
    if (this.activeSessions.has(streamKey)) {
      return;
    }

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

    this.log(`Starting WebRTC stream consumption for ${streamKey}...`);

    const session = new StreamWatchSession({
      streamKey,
      endpoint: data.endpoint,
      token: data.token,
      rtcServerId,
      userId: this.client.user.id,
      sessionId,
      logger: (msg) => this.log(msg),
      onReady: (key) => {
        this.log(`Actively WATCHING stream of ${key}! (Viewer verified by Discord SFU)`);
        this.updateDashboardStatus();
      },
      onClose: (key) => {
        this.activeSessions.delete(key);
        this.pendingData.delete(key); // مسح البيانات القديمة لطلب بيانات جديدة ونظيفة
        this.updateDashboardStatus();

        if (this.isRunning) {
          setTimeout(() => {
            if (this.isRunning && !this.activeSessions.has(key)) {
              this.watchStream(key);
            }
          }, 3000);
        }
      },
    });

    this.activeSessions.set(streamKey, session);
    session.start();
    this.updateDashboardStatus();
  }

  watchStream(streamKey) {
    if (!this.isRunning) return;

    const currentVoiceChannelId = this.client.guilds.cache.get(this.guildId)?.members?.me?.voice?.channelId;
    const inVoice = Boolean(currentVoiceChannelId === this.channelId || this.streamer.voiceConnection);

    if (!inVoice) {
      this.log(`Viewer not in voice channel yet, waiting to watch ${streamKey}...`);
      return;
    }

    if (this.activeSessions.has(streamKey) && this.activeSessions.get(streamKey).isReady) {
      return;
    }

    this.log(`Sending Gateway Opcode 20 (STREAM_WATCH) for ${streamKey}...`);

    const payload = {
      op: 20,
      d: {
        stream_key: streamKey,
      },
    };

    if (typeof this.client.ws.broadcast === "function") {
      this.client.ws.broadcast(payload);
    } else if (this.client.ws.shards && this.client.ws.shards.size > 0) {
      this.client.ws.shards.first().send(payload);
    } else if (typeof this.client.ws.send === "function") {
      this.client.ws.send(payload);
    }
  }

  stopSession(streamKey) {
    const session = this.activeSessions.get(streamKey);
    if (session) {
      session.stop();
      this.activeSessions.delete(streamKey);
    }
    this.pendingData.delete(streamKey);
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
    try {
      this.streamer?.leaveVoice();
    } catch {}
  }
}
