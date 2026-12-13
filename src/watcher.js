import crypto from "crypto";
import dgram from "dgram";
import WebSocket from "ws";
import { Streamer } from "@dank074/discord-video-stream";

let daveyModule = null;
let daveyLoadError = null;
try {
  daveyModule = await import("@snazzah/davey");
} catch (err) {
  daveyLoadError = err;
}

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
  VIDEO: 12,
  CLIENT_DISCONNECT: 13,
  MEDIA_SINK_WANTS: 15,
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

const NON_RESUMABLE_CLOSE_CODES = new Set([4004, 4006, 4011, 4014, 4017, 4021, 4022]);
const RESUMABLE_CLOSE_CODES = new Set([1000, 1001, 1005, 1006, 4009, 4015]);

const VIEWER_CODECS = [
  { name: "opus", type: "audio", priority: 1000, payload_type: 120, encode: false, decode: true },
  { name: "H264", type: "video", priority: 1000, payload_type: 103, rtx_payload_type: 104, encode: false, decode: true },
  { name: "AV1", type: "video", priority: 2000, payload_type: 101, rtx_payload_type: 102, encode: false, decode: true },
  { name: "H265", type: "video", priority: 3000, payload_type: 105, rtx_payload_type: 106, encode: false, decode: true },
  { name: "VP8", type: "video", priority: 4000, payload_type: 107, rtx_payload_type: 108, encode: false, decode: true },
  { name: "VP9", type: "video", priority: 5000, payload_type: 109, rtx_payload_type: 110, encode: false, decode: true },
];

function withTimeout(promise, timeoutMs, message) {
  let timer = null;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), timeoutMs);
    }),
  ]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

function performUdpDiscovery(ip, port, ssrc, timeoutMs = 4000) {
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

    const onError = (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        socket.close();
      } catch {}
      reject(err);
    };

    const onMessage = (msg) => {
      if (settled || msg.length < 74) return;
      const type = msg.readUInt16BE(0);
      if (type !== 2) return;

      settled = true;
      clearTimeout(timer);

      const nullIdx = msg.indexOf(0, 8);
      const endIdx = nullIdx !== -1 && nullIdx < 72 ? nullIdx : 72;
      const externalIp = msg.subarray(8, endIdx).toString("ascii");
      const externalPort = msg.readUInt16BE(72);

      socket.removeListener("message", onMessage);
      socket.removeListener("error", onError);
      socket.on("error", () => {});

      resolve({ socket, externalIp, externalPort });
    };

    socket.on("error", onError);
    socket.on("message", onMessage);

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
  constructor({
    streamKey,
    channelId,
    rtcChannelId,
    streamerId,
    endpoint,
    token,
    rtcServerId,
    userId,
    sessionId,
    userAgent,
    onReady,
    onClose,
    logger,
  }) {
    this.streamKey = streamKey;
    this.channelId = String(channelId);
    this.rtcChannelId = rtcChannelId ? String(rtcChannelId) : null;
    this.streamerId = streamerId ? String(streamerId) : null;
    this.endpoint = endpoint;
    this.token = token;
    this.rtcServerId = String(rtcServerId);
    this.userId = String(userId);
    this.sessionId = sessionId;
    this.userAgent = userAgent || null;
    this.onReady = onReady;
    this.onClose = onClose;
    this.logger = logger || console.log;

    this.rtcConnectionId = crypto.randomUUID();
    this.mediaSessionId = null;
    this.localSsrc = 0;
    this.transportMode = null;
    this.secretKey = null;
    this.outgoingNonce = 1;
    this.nonceBuf = Buffer.alloc(12);

    this.ws = null;
    this.udpSocket = null;
    this.remoteUdpIp = null;
    this.remoteUdpPort = null;
    this.udpKeepaliveTimer = null;
    this.rtcpTimer = null;
    this.statsLogTimer = null;
    this.udpKeepaliveSeq = 1;
    this.lastUdpPingSentAt = new Map();
    this.lastUdpRttMs = null;

    this.streamerAudioSsrc = null;
    this.streamerVideoSsrc = null;
    this.streamerRtxSsrc = null;

    this.rxVideoPackets = 0;
    this.rxAudioPackets = 0;
    this.rxOtherPackets = 0;
    this.rxBytes = 0;
    this.rxDaveMarkers = 0;
    this.rxRtcpSr = 0;
    this.txRtcpRr = 0;
    this.decryptErrors = 0;
    this.intervalVideoPackets = 0;
    this.intervalAudioPackets = 0;
    this.intervalBytes = 0;
    this.ssrcStats = new Map();
    this.lastSrBySsrc = new Map();
    this.lastPliSentAt = 0;

    this.heartbeatTimer = null;
    this.handshakeTimer = null;
    this.lastHeartbeatSentAt = 0;
    this.lastHeartbeatAckAt = 0;
    this.missedAcks = 0;

    this.isReady = false;
    this.isClosed = false;
    this.isResuming = false;
    this.resumeAttempts = 0;
    this.maxResumeAttempts = 2;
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
    this.isResuming = false;
    this.resumeAttempts = 0;
    this.openWebSocket(false);
  }

  openWebSocket(asResume) {
    if (this.isClosed) return;

    try {
      const cleanEndpoint = this.endpoint.replace(":443", "");
      const gwVersion = this.rtcChannelId ? 9 : 8;
      const wsUrl = `wss://${cleanEndpoint}/?v=${gwVersion}`;
      this.logger(`${asResume ? "Resuming" : "Connecting"} Viewer RTC WebSocket (v${gwVersion}) to ${wsUrl}...`);

      const wsOptions = {
        headers: {
          Origin: "https://discord.com",
          ...(this.userAgent ? { "User-Agent": this.userAgent } : {}),
        },
      };

      const ws = new WebSocket(wsUrl, wsOptions);
      this.ws = ws;
      this.isResuming = asResume;

      if (this.handshakeTimer) clearTimeout(this.handshakeTimer);
      this.handshakeTimer = setTimeout(() => {
        if (this.isClosed || this.ws !== ws) return;
        if (!this.isReady) {
          this.logger(`Viewer RTC handshake timed out (15s) for ${this.streamKey}. Terminating socket.`);
          try {
            ws.terminate();
          } catch {}
        }
      }, 15000);

      ws.on("open", () => {
        if (this.ws !== ws) return;
        this.logger(`Viewer RTC WebSocket connected (${asResume ? "resume" : "fresh"})! Awaiting HELLO...`);
      });

      ws.on("message", (raw, isBinary) => {
        if (this.ws !== ws || this.isClosed) return;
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
        } catch (err) {
          this.logger(`Viewer RTC message parse warning: ${err.message}`);
        }
      });

      ws.on("error", (err) => {
        if (this.ws !== ws) return;
        this.logger(`Viewer RTC WebSocket error: ${err.message}`);
      });

      ws.on("close", (code, reason) => {
        if (this.ws !== ws) return;
        const reasonText = reason?.toString() || "none";
        this.logger(`Viewer RTC WebSocket closed (code: ${code}, reason: ${reasonText})`);

        this.clearWsTimers();

        if (this.isClosed) {
          this.cleanupMedia();
          return;
        }

        const canTryResume =
          !NON_RESUMABLE_CLOSE_CODES.has(code) &&
          RESUMABLE_CLOSE_CODES.has(code) &&
          this.udpSocket !== null &&
          this.lastSeq >= 0 &&
          this.resumeAttempts < this.maxResumeAttempts;

        if (canTryResume) {
          this.resumeAttempts += 1;
          this.isReady = false;
          this.logger(
            `Attempting Voice Gateway op 7 Resume (${this.resumeAttempts}/${this.maxResumeAttempts}, seq_ack: ${this.lastSeq})...`
          );
          setTimeout(() => {
            if (!this.isClosed) {
              this.openWebSocket(true);
            }
          }, 1000);
          return;
        }

        this.cleanupMedia();
        this.isClosed = true;
        if (this.onClose) {
          this.onClose(this.streamKey, code);
        }
      });
    } catch (err) {
      this.logger(`Viewer RTC initialization failed: ${err.message}`);
      this.clearWsTimers();
      this.cleanupMedia();
      if (!this.isClosed) {
        this.isClosed = true;
        if (this.onClose) this.onClose(this.streamKey, 0);
      }
    }
  }

  sendMediaSinkWants() {
    const wants = { any: 100 };
    if (this.streamerVideoSsrc) {
      wants[String(this.streamerVideoSsrc)] = 100;
    }
    this.send({
      op: VoiceOpCodes.MEDIA_SINK_WANTS,
      d: wants,
    });
  }

  attachUdpMediaHandler(socket) {
    socket.on("message", (msg) => {
      if (this.isClosed || this.udpSocket !== socket || msg.length < 8) return;

      if (msg.length === 8) {
        const magic = msg.readUInt32BE(0);
        if (magic === 0x1337f00d) {
          const seq = msg.readUInt32BE(4);
          const sentAt = this.lastUdpPingSentAt.get(seq);
          if (sentAt) {
            this.lastUdpRttMs = Date.now() - sentAt;
            this.lastUdpPingSentAt.delete(seq);
          }
        }
        return;
      }

      if (msg.length < 12) return;
      const version = (msg[0] >> 6) & 0x03;
      if (version !== 2) return;

      if (this.transportMode !== "aead_aes256_gcm_rtpsize" || !this.secretKey) {
        return;
      }

      const ptByte = msg[1];
      const isRtcp = ptByte >= 200 && ptByte <= 207;

      if (isRtcp) {
        if (msg.length < 8 + 16 + 4) return;
        const plainRtcp = this.decryptAes256GcmRtpSize(msg, 8);
        if (!plainRtcp) return;

        if (ptByte === 200 && plainRtcp.length >= 20) {
          this.rxRtcpSr += 1;
          const senderSsrc = msg.readUInt32BE(4);
          const ntpMsw = plainRtcp.readUInt32BE(0);
          const ntpLsw = plainRtcp.readUInt32BE(4);
          const lsr = (((ntpMsw & 0xffff) << 16) | ((ntpLsw >>> 16) & 0xffff)) >>> 0;
          this.lastSrBySsrc.set(senderSsrc, {
            lsr,
            receivedAtMs: Date.now(),
          });
        }
        return;
      }

      const first = msg[0];
      const hasExt = Boolean((first >> 4) & 0x01);
      const cc = first & 0x0f;
      const extOffset = 12 + 4 * cc;
      const headerSize = extOffset + (hasExt ? 4 : 0);
      if (msg.length < headerSize + 16 + 4) return;

      let payload = this.decryptAes256GcmRtpSize(msg, headerSize);
      if (!payload) return;

      if (first & 0x20) {
        const padLen = payload[payload.length - 1];
        if (padLen > 0 && padLen <= payload.length) {
          payload = payload.subarray(0, payload.length - padLen);
        }
      }

      if (hasExt && payload.length >= 4) {
        const extWords = msg.readUInt16BE(extOffset + 2);
        const extBytes = extWords * 4;
        if (extBytes <= payload.length) {
          payload = payload.subarray(extBytes);
        }
      }

      const pt = ptByte & 0x7f;
      const seq = msg.readUInt16BE(2);
      const ts = msg.readUInt32BE(4);
      const ssrc = msg.readUInt32BE(8);
      const isVideo = pt !== 120 && ssrc !== this.streamerAudioSsrc;
      const isAudio = pt === 120 || ssrc === this.streamerAudioSsrc;

      this.rxBytes += msg.length;
      this.intervalBytes += msg.length;

      if (isAudio) {
        this.rxAudioPackets += 1;
        this.intervalAudioPackets += 1;
      } else if (isVideo) {
        this.rxVideoPackets += 1;
        this.intervalVideoPackets += 1;
        if (payload.length >= 2 && payload.readUInt16BE(payload.length - 2) === 0xfafa) {
          this.rxDaveMarkers += 1;
        }
      } else {
        this.rxOtherPackets += 1;
      }

      this.recordSsrcStats(ssrc, seq, ts, isVideo ? 90000 : 48000);
    });
  }

  decryptAes256GcmRtpSize(pkt, headerSize) {
    try {
      this.nonceBuf.fill(0);
      pkt.copy(this.nonceBuf, 0, pkt.length - 4);
      const aad = pkt.subarray(0, headerSize);
      const enc = pkt.subarray(headerSize, pkt.length - 20);
      const tag = pkt.subarray(pkt.length - 20, pkt.length - 4);

      const decipher = crypto.createDecipheriv("aes-256-gcm", this.secretKey, this.nonceBuf);
      decipher.setAAD(aad);
      decipher.setAuthTag(tag);
      return Buffer.concat([decipher.update(enc), decipher.final()]);
    } catch {
      this.decryptErrors += 1;
      return null;
    }
  }

  sealAes256GcmRtpSize(aad, body) {
    this.nonceBuf.fill(0);
    this.nonceBuf.writeUInt32BE(this.outgoingNonce >>> 0, 0);
    this.outgoingNonce = (this.outgoingNonce + 1) >>> 0;

    const cipher = crypto.createCipheriv("aes-256-gcm", this.secretKey, this.nonceBuf);
    cipher.setAAD(aad);
    const enc = Buffer.concat([cipher.update(body), cipher.final()]);
    const tag = cipher.getAuthTag();
    return Buffer.concat([aad, enc, tag, this.nonceBuf.subarray(0, 4)]);
  }

  recordSsrcStats(ssrc, seq, rtpTimestamp, clockRate) {
    const nowMs = Date.now();
    let st = this.ssrcStats.get(ssrc);
    if (!st) {
      st = {
        ssrc,
        baseSeq: seq,
        maxSeq: seq,
        cycles: 0,
        received: 1,
        expectedPrior: 0,
        receivedPrior: 0,
        jitter: 0,
        lastTransit: null,
      };
      this.ssrcStats.set(ssrc, st);
      return;
    }

    st.received += 1;
    const udelta = (seq - st.maxSeq) & 0xffff;
    if (udelta < 3000) {
      if (seq < st.maxSeq) {
        st.cycles += 1;
      }
      st.maxSeq = seq;
    } else if (udelta <= 65536 - 100) {
      if (seq < st.maxSeq && st.maxSeq - seq > 32768) {
        st.cycles += 1;
        st.maxSeq = seq;
      }
    }

    const arrivalRtp = Math.floor((nowMs / 1000) * clockRate);
    const transit = arrivalRtp - rtpTimestamp;
    if (st.lastTransit !== null) {
      const d = Math.abs(transit - st.lastTransit);
      st.jitter += (d - st.jitter) / 16;
    }
    st.lastTransit = transit;
  }

  sendRtcpReceiverReport() {
    if (
      this.isClosed ||
      !this.udpSocket ||
      !this.remoteUdpIp ||
      !this.remoteUdpPort ||
      this.transportMode !== "aead_aes256_gcm_rtpsize" ||
      !this.secretKey
    ) {
      return;
    }

    try {
      const entries = Array.from(this.ssrcStats.values()).slice(0, 31);
      const rc = entries.length;
      const aad = Buffer.alloc(8);
      aad.writeUInt8((2 << 6) | (rc & 0x1f), 0);
      aad.writeUInt8(201, 1);
      aad.writeUInt16BE(1 + 6 * rc, 2);
      aad.writeUInt32BE(this.localSsrc >>> 0, 4);

      const body = Buffer.alloc(24 * rc);
      const nowMs = Date.now();

      for (let i = 0; i < rc; i++) {
        const st = entries[i];
        const off = i * 24;
        const extMax = ((st.cycles << 16) | (st.maxSeq & 0xffff)) >>> 0;
        const expected = Math.max(1, ((st.cycles << 16) + st.maxSeq - st.baseSeq + 1));
        const cumLost = Math.max(-8388608, Math.min(8388607, expected - st.received));

        const expInterval = expected - st.expectedPrior;
        const recInterval = st.received - st.receivedPrior;
        st.expectedPrior = expected;
        st.receivedPrior = st.received;
        const lostInterval = expInterval - recInterval;
        const fracLost =
          expInterval <= 0 || lostInterval <= 0
            ? 0
            : Math.min(255, Math.floor((lostInterval * 256) / expInterval));

        const sr = this.lastSrBySsrc.get(st.ssrc);
        const lsr = sr ? sr.lsr : 0;
        const dlsr = sr ? Math.floor(((nowMs - sr.receivedAtMs) / 1000) * 65536) >>> 0 : 0;

        body.writeUInt32BE(st.ssrc >>> 0, off);
        body.writeUInt8(fracLost & 0xff, off + 4);
        const cl24 = cumLost & 0xffffff;
        body.writeUInt8((cl24 >>> 16) & 0xff, off + 5);
        body.writeUInt8((cl24 >>> 8) & 0xff, off + 6);
        body.writeUInt8(cl24 & 0xff, off + 7);
        body.writeUInt32BE(extMax, off + 8);
        body.writeUInt32BE(Math.floor(st.jitter) >>> 0, off + 12);
        body.writeUInt32BE(lsr >>> 0, off + 16);
        body.writeUInt32BE(dlsr >>> 0, off + 20);
      }

      const wire = this.sealAes256GcmRtpSize(aad, body);
      this.udpSocket.send(wire, this.remoteUdpPort, this.remoteUdpIp);
      this.txRtcpRr += 1;
    } catch {}
  }

  sendPli(mediaSsrc) {
    if (
      !mediaSsrc ||
      this.isClosed ||
      !this.udpSocket ||
      !this.remoteUdpIp ||
      !this.remoteUdpPort ||
      this.transportMode !== "aead_aes256_gcm_rtpsize" ||
      !this.secretKey
    ) {
      return;
    }
    const now = Date.now();
    if (now - this.lastPliSentAt < 5000) return;
    this.lastPliSentAt = now;

    try {
      const aad = Buffer.alloc(8);
      aad.writeUInt8((2 << 6) | 1, 0);
      aad.writeUInt8(206, 1);
      aad.writeUInt16BE(2, 2);
      aad.writeUInt32BE(this.localSsrc >>> 0, 4);

      const body = Buffer.alloc(4);
      body.writeUInt32BE(mediaSsrc >>> 0, 0);

      const wire = this.sealAes256GcmRtpSize(aad, body);
      this.udpSocket.send(wire, this.remoteUdpPort, this.remoteUdpIp);
    } catch {}
  }

  startMediaLoops() {
    if (this.udpKeepaliveTimer) clearInterval(this.udpKeepaliveTimer);
    if (this.rtcpTimer) clearInterval(this.rtcpTimer);
    if (this.statsLogTimer) clearInterval(this.statsLogTimer);
    if (!this.udpSocket || !this.remoteUdpIp || !this.remoteUdpPort) return;

    const sendUdpPing = () => {
      if (this.isClosed || !this.udpSocket || !this.remoteUdpIp || !this.remoteUdpPort) return;
      try {
        const seq = this.udpKeepaliveSeq >>> 0;
        this.udpKeepaliveSeq += 1;
        this.lastUdpPingSentAt.set(seq, Date.now());
        if (this.lastUdpPingSentAt.size > 20) {
          const oldestKey = this.lastUdpPingSentAt.keys().next().value;
          this.lastUdpPingSentAt.delete(oldestKey);
        }
        const ping = Buffer.alloc(8);
        ping.writeUInt32BE(0x1337cafe, 0);
        ping.writeUInt32BE(seq, 4);
        this.udpSocket.send(ping, this.remoteUdpPort, this.remoteUdpIp);
      } catch {}
    };

    sendUdpPing();
    this.udpKeepaliveTimer = setInterval(sendUdpPing, 5000);

    this.rtcpTimer = setInterval(() => {
      this.sendRtcpReceiverReport();
      if (this.streamerVideoSsrc && this.rxVideoPackets === 0) {
        this.sendPli(this.streamerVideoSsrc);
      }
    }, 5000);

    this.statsLogTimer = setInterval(() => {
      if (this.isClosed || !this.isReady) return;
      const vid = this.intervalVideoPackets;
      const aud = this.intervalAudioPackets;
      const kb = (this.intervalBytes / 1024).toFixed(1);
      this.intervalVideoPackets = 0;
      this.intervalAudioPackets = 0;
      this.intervalBytes = 0;

      this.logger(
        `[MEDIA STATS] ${this.streamKey} | 60s RX: video=${vid} pkts, audio=${aud} pkts (${kb} KB) | Total: video=${this.rxVideoPackets}, audio=${this.rxAudioPackets}, dave0xFAFA=${this.rxDaveMarkers}, RTCP-SR=${this.rxRtcpSr}, RTCP-RR=${this.txRtcpRr}, decryptErr=${this.decryptErrors}, RTT=${this.lastUdpRttMs ?? "?"}ms`
      );
    }, 60000);
  }

  initDaveSession(version, allowReinit = false) {
    if (!daveyModule?.DAVESession || !version) return;
    try {
      this.daveVersion = version;
      let groupId = this.rtcChannelId || this.channelId;
      if (!this.rtcChannelId && this.rtcServerId && /^\d+$/.test(String(this.rtcServerId))) {
        groupId = (BigInt(this.rtcServerId) - 1n).toString();
      }

      if (allowReinit && this.daveSession && typeof this.daveSession.reinit === "function") {
        this.daveSession.reinit(version, this.userId, groupId);
      } else {
        this.daveSession = new daveyModule.DAVESession(version, this.userId, groupId);
      }

      const keyPkg = this.daveSession.getSerializedKeyPackage();
      this.sendBinary(VoiceOpCodes.MLS_KEY_PACKAGE, keyPkg);
      this.logger(
        `Viewer DAVE v${version} initialized (groupId: ${groupId}, source: ${this.rtcChannelId ? "rtc_channel_id" : "fallback"}) & MLS key package sent.`
      );
    } catch (err) {
      this.logger(`Viewer DAVE init error: ${err.message}`);
    }
  }

  applyDaveTransition(transitionId, protocolVersion) {
    if (!this.daveSession) return;
    if (typeof this.daveSession.prepareTransition === "function") {
      this.daveSession.prepareTransition(transitionId, protocolVersion);
    }
    if (transitionId === 0) {
      if (typeof this.daveSession.executeTransition === "function") {
        try {
          this.daveSession.executeTransition(0);
        } catch {}
      }
      return;
    }
    this.send({
      op: VoiceOpCodes.DAVE_TRANSITION_READY,
      d: { transition_id: transitionId },
    });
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
        if (handled === false) {
          return;
        }
        this.applyDaveTransition(transitionId, this.daveSession.protocolVersion ?? this.daveVersion);
      } else if (op === VoiceOpCodes.MLS_WELCOME) {
        const transitionId = buf.readUInt16BE(3);
        this.daveSession.processWelcome(buf.subarray(5), recognized);
        this.applyDaveTransition(transitionId, this.daveSession.protocolVersion ?? this.daveVersion);
      }
    } catch (err) {
      this.logger(`Viewer DAVE MLS frame error (op ${op}): ${err.message}`);
      if (op === VoiceOpCodes.MLS_ANNOUNCE_COMMIT_TRANSITION || op === VoiceOpCodes.MLS_WELCOME) {
        const transitionId = buf.length >= 5 ? buf.readUInt16BE(3) : 0;
        this.send({
          op: VoiceOpCodes.MLS_INVALID_COMMIT_WELCOME,
          d: { transition_id: transitionId },
        });
        this.initDaveSession(this.daveVersion || 1, true);
      }
    }
  }

  async handlePacket(packet) {
    const { op, d } = packet;

    if (op === VoiceOpCodes.HELLO) {
      const interval = d?.heartbeat_interval || 13750;
      this.startHeartbeat(interval);

      if (this.isResuming) {
        this.logger(`Viewer RTC HELLO received during Resume. Sending op 7 RESUME (seq_ack: ${this.lastSeq})...`);
        this.send({
          op: VoiceOpCodes.RESUME,
          d: {
            server_id: this.rtcServerId,
            ...(this.rtcChannelId ? { channel_id: this.rtcChannelId } : {}),
            session_id: this.sessionId,
            token: this.token,
            seq_ack: this.lastSeq,
          },
        });
        return;
      }

      const maxDave = daveyModule?.DAVE_PROTOCOL_VERSION ?? (daveyModule ? 1 : 0);
      this.logger(`Viewer RTC HELLO received (heartbeat: ${interval}ms). Sending IDENTIFY (max_dave: ${maxDave})...`);

      this.send({
        op: VoiceOpCodes.IDENTIFY,
        d: {
          server_id: this.rtcServerId,
          ...(this.rtcChannelId ? { channel_id: this.rtcChannelId } : {}),
          user_id: this.userId,
          session_id: this.sessionId,
          token: this.token,
          video: true,
          max_dave_protocol_version: maxDave,
        },
      });
    } else if (op === VoiceOpCodes.RESUMED) {
      this.isResuming = false;
      this.resumeAttempts = 0;
      this.isReady = true;
      if (this.handshakeTimer) {
        clearTimeout(this.handshakeTimer);
        this.handshakeTimer = null;
      }
      this.sendMediaSinkWants();
      this.startMediaLoops();
      this.logger(`Viewer RTC RESUMED seamlessly for ${this.streamKey}!`);
      if (this.onReady) this.onReady(this.streamKey);
    } else if (op === VoiceOpCodes.HEARTBEAT_ACK) {
      this.lastHeartbeatAckAt = Date.now();
      this.missedAcks = 0;
    } else if (op === VoiceOpCodes.READY) {
      this.localSsrc = Number(d?.ssrc || 0) >>> 0;
      const preferredModes = ["aead_aes256_gcm_rtpsize", "aead_xchacha20_poly1305_rtpsize"];
      const chosenMode =
        preferredModes.find((m) => d.modes?.includes(m)) ||
        (d.modes && d.modes[0]) ||
        "aead_aes256_gcm_rtpsize";

      let externalIp = "127.0.0.1";
      let externalPort = 1234;

      if (d.ip && d.port && d.ssrc !== undefined) {
        this.remoteUdpIp = d.ip;
        this.remoteUdpPort = d.port;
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
          this.attachUdpMediaHandler(disc.socket);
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
          codecs: VIEWER_CODECS,
          rtc_connection_id: this.rtcConnectionId,
          experiments: Array.isArray(d.experiments) && d.experiments.length > 0 ? d.experiments : ["fixed_keyframe_interval"],
        },
      });
    } else if (op === VoiceOpCodes.SESSION_DESCRIPTION) {
      this.isReady = true;
      this.resumeAttempts = 0;
      if (this.handshakeTimer) {
        clearTimeout(this.handshakeTimer);
        this.handshakeTimer = null;
      }

      this.transportMode = d?.mode || null;
      this.mediaSessionId = d?.media_session_id || null;
      if (Array.isArray(d?.secret_key) && d.secret_key.length === 32) {
        this.secretKey = Buffer.from(d.secret_key);
      }

      this.sendMediaSinkWants();
      this.startMediaLoops();

      const daveVer = d?.dave_protocol_version || 0;
      if (daveVer > 0) {
        this.initDaveSession(daveVer, false);
      }

      this.logger(
        `Viewer RTC SESSION_DESCRIPTION confirmed (mode: ${this.transportMode}, videoCodec: ${d?.video_codec || "none"}, DAVE v${daveVer})! Watching: ${this.streamKey}`
      );
      if (this.onReady) this.onReady(this.streamKey);
    } else if (op === VoiceOpCodes.SPEAKING) {
      if (d?.user_id && String(d.user_id) === this.streamerId && d?.ssrc) {
        this.streamerAudioSsrc = Number(d.ssrc) >>> 0;
      }
    } else if (op === VoiceOpCodes.VIDEO) {
      if (d?.user_id && (!this.streamerId || String(d.user_id) === this.streamerId)) {
        const videoSsrc =
          Number(d.video_ssrc || d.streams?.find((s) => s.active !== false)?.ssrc || d.streams?.[0]?.ssrc || 0) >>> 0;
        const rtxSsrc = Number(d.rtx_ssrc || d.streams?.[0]?.rtx_ssrc || 0) >>> 0;
        if (videoSsrc > 0 && videoSsrc !== this.streamerVideoSsrc) {
          this.streamerVideoSsrc = videoSsrc;
          this.streamerRtxSsrc = rtxSsrc || null;
          this.logger(`Viewer received op 12 VIDEO from streamer (videoSsrc=${videoSsrc}, rtxSsrc=${rtxSsrc || "none"}). Sending Sink Wants + PLI...`);
          this.sendMediaSinkWants();
          this.sendPli(videoSsrc);
        }
      }
    } else if (op === VoiceOpCodes.CLIENTS_CONNECT && Array.isArray(d?.user_ids)) {
      for (const uid of d.user_ids) {
        this.recognizedUserIds.add(String(uid));
      }
    } else if (op === VoiceOpCodes.CLIENT_DISCONNECT && d?.user_id) {
      this.recognizedUserIds.delete(String(d.user_id));
    } else if (op === VoiceOpCodes.DAVE_PREPARE_EPOCH) {
      if (d?.epoch === 1 && d?.protocol_version > 0) {
        this.initDaveSession(d.protocol_version, true);
      }
    } else if (op === VoiceOpCodes.DAVE_PREPARE_TRANSITION) {
      const targetVer = d?.protocol_version ?? this.daveVersion;
      if (this.daveSession && d?.transition_id !== undefined) {
        try {
          if (targetVer === 0 && typeof this.daveSession.setPassthroughMode === "function") {
            this.daveSession.setPassthroughMode(true, 10);
          }
          if (typeof this.daveSession.prepareTransition === "function") {
            this.daveSession.prepareTransition(d.transition_id, targetVer);
          }
        } catch {}
      }
      if (d?.transition_id !== undefined && d.transition_id !== 0) {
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
    const period = Math.max(3000, Math.floor(interval * 0.9));
    this.lastHeartbeatSentAt = 0;
    this.lastHeartbeatAckAt = Date.now();
    this.missedAcks = 0;

    this.heartbeatTimer = setInterval(() => {
      if (this.isClosed || !this.ws || this.ws.readyState !== WebSocket.OPEN) return;

      if (this.lastHeartbeatSentAt > this.lastHeartbeatAckAt) {
        this.missedAcks += 1;
        if (this.missedAcks >= 2) {
          this.logger(`Viewer RTC missed ${this.missedAcks} HEARTBEAT_ACKs. Terminating stale socket...`);
          try {
            this.ws.terminate();
          } catch {}
          return;
        }
      }

      this.lastHeartbeatSentAt = Date.now();
      this.send({
        op: VoiceOpCodes.HEARTBEAT,
        d: {
          t: Date.now(),
          seq_ack: this.lastSeq,
        },
      });
    }, period);
  }

  clearWsTimers() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.handshakeTimer) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = null;
    }
  }

  cleanupMedia() {
    this.isReady = false;
    this.daveSession = null;
    this.secretKey = null;
    if (this.udpKeepaliveTimer) {
      clearInterval(this.udpKeepaliveTimer);
      this.udpKeepaliveTimer = null;
    }
    if (this.rtcpTimer) {
      clearInterval(this.rtcpTimer);
      this.rtcpTimer = null;
    }
    if (this.statsLogTimer) {
      clearInterval(this.statsLogTimer);
      this.statsLogTimer = null;
    }
    if (this.udpSocket) {
      try {
        this.udpSocket.close();
      } catch {}
      this.udpSocket = null;
    }
    this.remoteUdpIp = null;
    this.remoteUdpPort = null;
    this.ssrcStats.clear();
    this.lastSrBySsrc.clear();
    this.lastUdpPingSentAt.clear();
  }

  stop() {
    this.isClosed = true;
    this.clearWsTimers();
    this.cleanupMedia();
    if (this.ws) {
      try {
        this.ws.close(1000, "Stopped");
      } catch {}
      this.ws = null;
    }
  }
}

export class WatcherManager {
  constructor(client, guildId, channelId, dashboard, userAgent = null) {
    this.client = client;
    this.guildId = guildId;
    this.channelId = channelId;
    this.dashboard = dashboard;
    this.userAgent = userAgent;

    this.streamer = new Streamer(client);
    this.activeSessions = new Map();
    this.pendingData = new Map();
    this.lastWatchAttempt = new Map();
    this.failureCounts = new Map();
    this.blockedUntil = new Map();
    this.retryTimers = new Map();
    this.pendingWatchTimers = new Map();
    this.resettingStreams = new Set();
    this.sessionId = null;
    this.isRunning = false;
    this.isJoiningVoice = false;

    if (daveyLoadError) {
      this.log(`WARNING: @snazzah/davey failed to load (${daveyLoadError.message}). DAVE E2EE will fail!`);
    }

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
        const { stream_key, rtc_server_id, rtc_channel_id } = packet.d || {};
        if (!stream_key) return;
        this.log(
          `Received Discord STREAM_CREATE for ${stream_key} (rtc_server_id=${rtc_server_id || "?"}, rtc_channel_id=${rtc_channel_id || "?"})`
        );
        const entry = this.pendingData.get(stream_key) || {};
        if (rtc_server_id) entry.rtcServerId = rtc_server_id;
        if (rtc_channel_id) entry.rtcChannelId = rtc_channel_id;
        this.pendingData.set(stream_key, entry);
        this.checkAndConnectSession(stream_key);
      } else if (packet.t === "STREAM_SERVER_UPDATE") {
        const { stream_key, endpoint, token, rtc_server_id, rtc_channel_id } = packet.d || {};
        if (!stream_key) return;
        this.log(`Received Discord STREAM_SERVER_UPDATE for ${stream_key} (endpoint: ${endpoint})`);

        const existingSession = this.activeSessions.get(stream_key);
        if (existingSession && (existingSession.endpoint !== endpoint || existingSession.token !== token)) {
          this.log(`Stream server rotated for ${stream_key}. Switching to new RTC endpoint...`);
          existingSession.stop();
          this.activeSessions.delete(stream_key);
        }

        const entry = this.pendingData.get(stream_key) || {};
        entry.endpoint = endpoint;
        entry.token = token;
        if (rtc_server_id) entry.rtcServerId = rtc_server_id;
        if (rtc_channel_id) entry.rtcChannelId = rtc_channel_id;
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
    this.isJoiningVoice = true;
    try {
      this.dashboard?.setViewerStatus("Joining channel...");
      try {
        this.streamer.leaveVoice();
      } catch {}
      await withTimeout(
        this.streamer.joinVoice(this.guildId, this.channelId),
        25000,
        "Viewer joinVoice timed out after 25s"
      );
      this.sessionId = this.streamer.voiceConnection?.session_id || this.sessionId;
      this.blockedUntil.clear();
      this.dashboard?.setViewerStatus("In channel");
      this.log("Viewer joined voice channel successfully!");
    } catch (err) {
      this.dashboard?.setViewerStatus("Voice error");
      this.log(`Viewer voice join error: ${err.message}`);
      throw err;
    } finally {
      this.isJoiningVoice = false;
    }
  }

  leaveVoiceQuietly() {
    for (const timer of this.pendingWatchTimers.values()) {
      clearTimeout(timer);
    }
    this.pendingWatchTimers.clear();
    for (const timer of this.retryTimers.values()) {
      clearTimeout(timer);
    }
    this.retryTimers.clear();
    for (const session of this.activeSessions.values()) {
      session.stop();
    }
    this.activeSessions.clear();
    this.pendingData.clear();
    this.lastWatchAttempt.clear();
    this.failureCounts.clear();
    this.resettingStreams.clear();
    try {
      this.streamer?.leaveVoice();
    } catch {}
    this.dashboard?.setViewerStatus("Resting");
  }

  checkAndConnectSession(streamKey) {
    if (!this.isRunning) return;
    const data = this.pendingData.get(streamKey);
    if (!data || !data.endpoint || !data.token || !data.rtcServerId) return;
    if (this.activeSessions.has(streamKey)) return;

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
      rtcChannelId: data.rtcChannelId || null,
      streamerId,
      endpoint: data.endpoint,
      token: data.token,
      rtcServerId: data.rtcServerId,
      userId: this.client.user.id,
      sessionId,
      userAgent: this.userAgent || this.client.options?.http?.headers?.["User-Agent"] || null,
      logger: (msg) => this.log(msg),
      onReady: (key) => {
        this.failureCounts.set(key, 0);
        this.blockedUntil.delete(key);
        this.log(`Actively WATCHING stream of ${key}! (UDP + Codecs + RTCP + DAVE + Sink Wants verified)`);
        this.updateDashboardStatus();
      },
      onClose: (key, closeCode) => {
        this.activeSessions.delete(key);
        this.pendingData.delete(key);
        this.updateDashboardStatus();

        if (!this.isRunning) return;

        if (closeCode === 4014 || closeCode === 4017) {
          const cooldownMs = closeCode === 4017 ? 5 * 60 * 1000 : 60 * 1000;
          this.blockedUntil.set(key, Date.now() + cooldownMs);
          this.log(
            `Non-recoverable close (${closeCode}) on ${key}. Pausing watch retries for ${cooldownMs / 1000}s (check if viewer account was disconnected or disabled).`
          );
          return;
        }

        const failures = (this.failureCounts.get(key) || 0) + 1;
        this.failureCounts.set(key, failures);
        const backoffMs =
          closeCode === 4021
            ? 30000
            : Math.min(30000, 2000 * Math.pow(2, Math.min(failures - 1, 4)));

        this.lastWatchAttempt.set(key, Date.now() - 10000);
        if (this.retryTimers.has(key)) clearTimeout(this.retryTimers.get(key));
        const timer = setTimeout(() => {
          this.retryTimers.delete(key);
          if (this.isRunning && !this.activeSessions.has(key)) {
            this.watchStream(key);
          }
        }, backoffMs);
        this.retryTimers.set(key, timer);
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
    if (!this.isRunning || this.isJoiningVoice) return;

    const blockedUntil = this.blockedUntil.get(streamKey) || 0;
    if (Date.now() < blockedUntil) {
      return;
    }

    const shardStatus = this.client.ws?.status;
    if (shardStatus !== undefined && shardStatus !== 0) {
      return;
    }

    const currentVoiceChannelId = this.client.guilds.cache.get(this.guildId)?.members?.me?.voice?.channelId;
    const inVoice = Boolean(currentVoiceChannelId === this.channelId || this.streamer.voiceConnection);

    if (!inVoice) {
      this.log(`Viewer not in voice channel yet, waiting to watch ${streamKey}...`);
      return;
    }

    if (
      this.activeSessions.has(streamKey) ||
      this.resettingStreams.has(streamKey) ||
      this.pendingWatchTimers.has(streamKey)
    ) {
      return;
    }

    const lastAttempt = this.lastWatchAttempt.get(streamKey) || 0;
    const isOwnStream = this.client.user && streamKey.endsWith(`:${this.client.user.id}`);

    if (lastAttempt === 0) {
      const humanReactionDelayMs = Math.floor(1500 + Math.random() * 3000);
      this.log(`Waiting ${(humanReactionDelayMs / 1000).toFixed(1)}s before watching ${streamKey}...`);
      const timer = setTimeout(() => {
        this.pendingWatchTimers.delete(streamKey);
        if (!this.isRunning || this.activeSessions.has(streamKey)) return;
        this.sendWatchOp20(streamKey);
      }, humanReactionDelayMs);
      this.pendingWatchTimers.set(streamKey, timer);
      return;
    }

    if (Date.now() - lastAttempt >= 8000 && !isOwnStream) {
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
    if (this.pendingWatchTimers.has(streamKey)) {
      clearTimeout(this.pendingWatchTimers.get(streamKey));
      this.pendingWatchTimers.delete(streamKey);
    }
    if (this.retryTimers.has(streamKey)) {
      clearTimeout(this.retryTimers.get(streamKey));
      this.retryTimers.delete(streamKey);
    }
    const session = this.activeSessions.get(streamKey);
    if (session) {
      session.stop();
      this.activeSessions.delete(streamKey);
    }
    this.pendingData.delete(streamKey);
    this.lastWatchAttempt.delete(streamKey);
    this.failureCounts.delete(streamKey);
    this.blockedUntil.delete(streamKey);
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

  getTelemetrySummary() {
    let videoPackets = 0;
    let audioPackets = 0;
    let rtcpRr = 0;
    for (const session of this.activeSessions.values()) {
      videoPackets += session.rxVideoPackets;
      audioPackets += session.rxAudioPackets;
      rtcpRr += session.txRtcpRr;
    }
    return {
      watching: this.getWatchingCount(),
      videoPackets,
      audioPackets,
      rtcpRr,
    };
  }

  stop() {
    this.isRunning = false;
    this.leaveVoiceQuietly();
    this.blockedUntil.clear();
  }
}
