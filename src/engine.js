import { Client } from "@lng2004/discord.js-selfbot-v13";
import { Streamer, prepareStream, playStream, Encoders } from "@dank074/discord-video-stream";
import { ensureDummyMedia, injectFFmpegPath } from "./media.js";
import { loadStats, saveStats, parseStreamingBadgeFromProfile } from "./storage.js";
import { TelemetryService } from "./telemetry.js";
import { WatcherManager } from "./watcher.js";

export class StreamEngine {
  constructor(config, dashboard) {
    this.config = config;
    this.dashboard = dashboard;
    this.enableScienceTelemetry = process.env.ENABLE_SCIENCE_TELEMETRY === "true";
    this.cycleMinutes = Math.max(parseInt(process.env.STREAM_CYCLE_MINUTES || "95", 10) || 95, 10);
    this.breakMinutes = Math.max(parseInt(process.env.STREAM_BREAK_MINUTES || "3", 10) || 3, 1);

    this.viewerClient = new Client({ checkUpdate: false });
    this.viewerManager = new WatcherManager(
      this.viewerClient,
      config.GUILD_ID,
      config.CHANNEL_ID,
      dashboard
    );
    this.statsData = loadStats();

    this.streamers = config.streamers.map((s, idx) => {
      const initialStats =
        s.user?.id && this.statsData.streamers[s.user.id]
          ? this.statsData.streamers[s.user.id]
          : { totalSeconds: 0, lastBadgeTier: 0 };

      if (s.user?.id) {
        this.statsData.streamers[s.user.id] = initialStats;
      }

      const client = new Client({ checkUpdate: false });
      return {
        index: idx + 1,
        id: s.user?.id || null,
        user: s.user,
        token: s.token,
        client: client,
        streamer: new Streamer(client),
        telemetry: null,
        isStreaming: false,
        isStartingBroadcast: false,
        isOnBreak: false,
        streamConfirmedByDiscord: false,
        lastViewerSignature: "",
        streamCancelController: null,
        reconnectTimer: null,
        cycleTimer: null,
        status: "Connecting...",
        sessionFarmedSeconds: 0,
        stats: initialStats,
      };
    });

    this.isRunning = false;
    this.viewerReconnectTimer = null;
    this.statsSaveTimer = null;
    this.streamWatchdogTimer = null;
    this.dummyVideoPath = null;

    this.syncDashboardStreamers();
  }

  log(msg, type = "info") {
    const time = new Date().toLocaleTimeString();
    console.log(`[${time}] [${type.toUpperCase()}] ${msg}`);
    this.dashboard?.addLog(msg, type);
  }

  syncDashboardStreamers() {
    this.dashboard.updateStreamers(
      this.streamers.map((s) => ({
        id: s.id || `pending-${s.index}`,
        username: s.user?.username || `Streamer-${s.index}`,
        tag: s.user?.tag || s.user?.username || `Streamer-${s.index}`,
        status: s.status,
        isStreaming: s.isStreaming,
        totalSeconds: s.stats?.totalSeconds || 0,
        sessionSeconds: s.sessionFarmedSeconds,
      }))
    );
  }

  tick() {
    for (const streamer of this.streamers) {
      if (streamer.isStreaming && streamer.streamConfirmedByDiscord && streamer.stats) {
        streamer.stats.totalSeconds += 1;
        streamer.sessionFarmedSeconds += 1;
      }
    }
  }

  async syncSingleProfileBadge(streamer) {
    try {
      if (typeof streamer.client.user?.getProfile !== "function") {
        return;
      }
      const profileData = await streamer.client.user.getProfile();
      const detected = parseStreamingBadgeFromProfile(profileData);
      if (detected) {
        const minSeconds = detected.hours * 3600;
        if (streamer.stats.totalSeconds < minSeconds) {
          streamer.stats.totalSeconds = minSeconds;
          streamer.stats.lastBadgeTier = detected.tier;
          saveStats(this.statsData);
          this.log(`Profile Badge Detected: ${streamer.user.username} -> ${detected.name} (${detected.hours}h)`, "success");
        }
      }
    } catch {
      // مش متأكد إن getProfile بنفس الشكل في كل إصدارات @lng2004؛ لو مش شغالة نعديها بأمان
    }
  }

  sendGatewayPacket(client, payload) {
    if (typeof client.ws?.broadcast === "function") {
      client.ws.broadcast(payload);
    } else if (client.ws?.shards && client.ws.shards.size > 0) {
      client.ws.shards.first().send(payload);
    } else if (typeof client.ws?.send === "function") {
      client.ws.send(payload);
    }
  }

  async start() {
    this.isRunning = true;
    injectFFmpegPath();

    this.log("Ensuring synthetic test media exists...", "info");
    this.dummyVideoPath = await ensureDummyMedia();

    if (!this.enableScienceTelemetry) {
      this.log("Science /api/v9/science spoofing disabled (single impit fingerprint active).", "info");
    }

    for (const streamer of this.streamers) {
      streamer.client.on("raw", (packet) => {
        if (!this.isRunning || !streamer.id) return;

        if (packet.t === "STREAM_CREATE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.id)) {
            streamer.streamConfirmedByDiscord = true;
            streamer.lastViewerSignature = "";
            streamer.status = "LIVE (Verified by Discord)";
            this.log(`Discord CONFIRMED Go-Live stream created for ${streamer.user.username}!`, "success");
            if (packet.d?.paused) {
              this.sendGatewayPacket(streamer.client, {
                op: 22,
                d: { stream_key: streamKey, paused: false },
              });
            }
            this.syncDashboardStreamers();
            this.triggerViewerWatch();
          }
        } else if (packet.t === "STREAM_UPDATE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.id)) {
            const viewers = Array.isArray(packet.d?.viewer_ids) ? packet.d.viewer_ids : [];
            const paused = Boolean(packet.d?.paused);
            const sig = `${viewers.join(",")}|${paused}`;
            if (sig !== streamer.lastViewerSignature) {
              streamer.lastViewerSignature = sig;
              this.log(
                `[STREAMER] Discord STREAM_UPDATE -> viewers: ${viewers.length} [${viewers.join(", ") || "none"}], paused: ${paused}`,
                viewers.length > 0 && !paused ? "success" : "info"
              );
            }
            if (paused) {
              this.log(`[STREAMER] Stream marked paused by Discord. Sending op 22 (unpause)...`, "warn");
              this.sendGatewayPacket(streamer.client, {
                op: 22,
                d: { stream_key: streamKey, paused: false },
              });
            }
          }
        } else if (packet.t === "STREAM_SERVER_UPDATE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.id)) {
            this.log(`Stream RTC Server allocated for ${streamer.user.username} (${packet.d.endpoint})`, "info");
          }
        } else if (packet.t === "STREAM_DELETE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.id)) {
            streamer.streamConfirmedByDiscord = false;
            streamer.lastViewerSignature = "";
            this.log(`Discord stream ended for ${streamer.user.username}`, "warn");
          }
        }
      });

      streamer.client.on("ready", async () => {
        streamer.id = streamer.client.user.id;
        streamer.user = streamer.client.user;

        if (this.viewerClient.user && streamer.id === this.viewerClient.user.id) {
          this.log(`ERROR: Streamer [${streamer.index}] is the same account as Viewer! Stopping.`, "error");
          this.stop();
          process.exit(1);
        }

        const existingStats = this.statsData.streamers[streamer.id] || {
          totalSeconds: 0,
          lastBadgeTier: 0,
        };
        this.statsData.streamers[streamer.id] = existingStats;
        streamer.stats = existingStats;

        if (this.enableScienceTelemetry) {
          streamer.telemetry = new TelemetryService(streamer.token, streamer.user);
          await streamer.telemetry.init();
        }

        this.log(`Streamer logged in: ${streamer.user.username} (${streamer.id})`, "success");
        await this.syncSingleProfileBadge(streamer);
        this.syncDashboardStreamers();
        await this.startStreamerBroadcast(streamer);
      });

      streamer.client.on("voiceStateUpdate", (oldState, newState) => {
        if (!this.isRunning || !streamer.id || newState.id !== streamer.id) return;

        if (!newState.channelId) {
          if (streamer.isStartingBroadcast || streamer.isOnBreak) return;
          this.log(`Streamer ${streamer.user.username} left voice. Reconnecting in 5s...`, "warn");
          streamer.status = "Rejoining...";
          streamer.isStreaming = false;
          streamer.streamConfirmedByDiscord = false;
          if (streamer.streamCancelController) streamer.streamCancelController.abort();
          this.scheduleStreamerReconnect(streamer, 5000);
          this.syncDashboardStreamers();
        }
      });
    }

    this.viewerClient.on("ready", async () => {
      this.config.viewerUser = this.viewerClient.user;
      const duplicate = this.streamers.some((s) => s.id && s.id === this.viewerClient.user.id);
      if (duplicate) {
        this.log(`ERROR: Viewer account is the same as a Streamer account! Stopping.`, "error");
        this.stop();
        process.exit(1);
      }

      this.log(`Viewer logged in: ${this.viewerClient.user.tag} (${this.viewerClient.user.id})`, "success");
      await this.startViewerWatcher();
    });

    this.viewerClient.on("voiceStateUpdate", (oldState, newState) => {
      if (!this.isRunning || newState.id !== this.viewerClient.user?.id) return;

      if (!newState.channelId) {
        this.log("Viewer disconnected from voice! Rejoining in 5s...", "warn");
        this.dashboard.setViewerStatus("Rejoining...");
        this.scheduleViewerReconnect(5000);
      }
    });

    this.statsSaveTimer = setInterval(() => {
      if (this.isRunning && this.statsData) saveStats(this.statsData);
    }, 15000);

    this.streamWatchdogTimer = setInterval(() => {
      if (!this.isRunning) return;
      const activeStreamers = this.streamers.filter(
        (s) => !s.isOnBreak && s.isStreaming && s.streamConfirmedByDiscord
      );
      const watchingCount = this.viewerManager.getWatchingCount();
      if (activeStreamers.length > 0 && watchingCount < activeStreamers.length) {
        this.triggerViewerWatch();
      }
    }, 10000);

    const loginPromises = [
      ...this.streamers.map((s) =>
        s.client.login(s.token).catch((err) => {
          throw new Error(`Streamer #${s.index} login failed (invalid/disabled token): ${err.message}`);
        })
      ),
      this.viewerClient.login(this.config.VIEWER_TOKEN).catch((err) => {
        throw new Error(`Viewer login failed (invalid/disabled token): ${err.message}`);
      }),
    ];

    await Promise.all(loginPromises);
  }

  scheduleStreamerReconnect(streamer, delayMs = 5000) {
    if (!this.isRunning || streamer.isOnBreak) return;
    streamer.isStreaming = false;
    streamer.streamConfirmedByDiscord = false;

    if (streamer.reconnectTimer) clearTimeout(streamer.reconnectTimer);
    streamer.reconnectTimer = setTimeout(() => {
      streamer.reconnectTimer = null;
      if (this.isRunning && !streamer.isOnBreak) {
        this.startStreamerBroadcast(streamer);
      }
    }, delayMs);
  }

  scheduleViewerReconnect(delayMs = 5000) {
    if (!this.isRunning) return;
    if (this.viewerReconnectTimer) clearTimeout(this.viewerReconnectTimer);
    this.viewerReconnectTimer = setTimeout(() => {
      this.viewerReconnectTimer = null;
      if (this.isRunning) this.startViewerWatcher();
    }, delayMs);
  }

  async startStreamerBroadcast(streamer) {
    if (!this.isRunning || streamer.isStartingBroadcast || streamer.isOnBreak) return;
    streamer.isStartingBroadcast = true;

    const { GUILD_ID, CHANNEL_ID, FPS, BITRATE_KBPS } = this.config;

    try {
      if (streamer.reconnectTimer) {
        clearTimeout(streamer.reconnectTimer);
        streamer.reconnectTimer = null;
      }
      if (streamer.cycleTimer) {
        clearTimeout(streamer.cycleTimer);
        streamer.cycleTimer = null;
      }
      if (streamer.streamCancelController) streamer.streamCancelController.abort();

      try {
        streamer.streamer?.stopStream();
      } catch {}

      streamer.status = "Joining Voice Channel...";
      this.log(`[STREAMER] ${streamer.user.username} joining VC: ${CHANNEL_ID}...`, "info");
      this.syncDashboardStreamers();

      await streamer.streamer.joinVoice(GUILD_ID, CHANNEL_ID);
      this.log(`[STREAMER] ${streamer.user.username} joined VC successfully!`, "success");

      const guild = streamer.client.guilds.cache.get(GUILD_ID);
      const channel = guild?.channels?.cache?.get(CHANNEL_ID);
      if (channel) {
        const permissions = channel.permissionsFor(streamer.client.user);
        if (permissions && !permissions.has("STREAM")) {
          this.log(
            `WARNING: ${streamer.user.username} lacks 'STREAM' permission in #${channel.name}!`,
            "error"
          );
        }
      }

      const effectiveFps = Math.max(FPS || 10, 5);
      const effectiveBitrate = Math.max(BITRATE_KBPS || 150, 100);

      const encoder =
        typeof Encoders?.software === "function"
          ? Encoders.software({
              x264: { preset: "ultrafast" },
              x265: { preset: "ultrafast" },
            })
          : undefined;

      this.log(`[STREAMER] Transcoding media via FFmpeg (${effectiveFps} FPS, ${effectiveBitrate} kbps)...`, "info");

      const media = await prepareStream(this.dummyVideoPath, {
        ...(encoder ? { encoder } : { videoCodec: "H264" }),
        bitrateVideo: effectiveBitrate,
        bitrateVideoMax: effectiveBitrate + 50,
        frameRate: effectiveFps,
        width: 480,
        height: 270,
        includeAudio: true,
        customInputOptions: ["-stream_loop", "-1"],
      });

      if (media?.promise) {
        media.promise.catch((err) => {
          this.log(`[FFMPEG ERROR] ${streamer.user.username}: ${err.message}`, "error");
        });
      }

      const streamOutput = media?.output || media;

      streamer.streamCancelController = new AbortController();
      streamer.isStartingBroadcast = false;
      streamer.status = "Opening Go-Live Stream...";
      this.syncDashboardStreamers();

      setTimeout(() => {
        if (!streamer.streamConfirmedByDiscord && streamer.isStreaming) {
          this.log(`[STREAMER] Still waiting for STREAM_CREATE packet from Discord.`, "warn");
        }
      }, 7000);

      // دورة وقائية قبل فصلة الساعتين بتاعة ديسكورد
      streamer.cycleTimer = setTimeout(() => {
        if (!this.isRunning || streamer.isOnBreak) return;
        this.log(
          `[STREAMER] ${this.cycleMinutes}m cycle finished for ${streamer.user.username}. Taking a ${this.breakMinutes}m break...`,
          "info"
        );
        streamer.isOnBreak = true;
        streamer.isStreaming = false;
        streamer.streamConfirmedByDiscord = false;
        streamer.status = `Break (${this.breakMinutes}m)...`;
        this.syncDashboardStreamers();

        try {
          streamer.streamCancelController?.abort();
          streamer.streamer?.stopStream();
          streamer.streamer?.leaveVoice();
        } catch {}

        streamer.reconnectTimer = setTimeout(() => {
          streamer.reconnectTimer = null;
          streamer.isOnBreak = false;
          if (this.isRunning) {
            this.startStreamerBroadcast(streamer);
          }
        }, this.breakMinutes * 60 * 1000);
      }, this.cycleMinutes * 60 * 1000);

      streamer.isStreaming = true;
      if (streamer.telemetry) {
        await streamer.telemetry.onStreamStarted(GUILD_ID, CHANNEL_ID);
      }

      this.log(`[STREAMER] Starting Go-Live broadcast via WebRTC engine...`, "info");
      await playStream(streamOutput, streamer.streamer, {
        type: "go-live",
        signal: streamer.streamCancelController.signal,
      });

      if (streamer.cycleTimer) {
        clearTimeout(streamer.cycleTimer);
        streamer.cycleTimer = null;
      }

      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      if (streamer.telemetry) {
        try {
          await streamer.telemetry.onStreamEnded(GUILD_ID, CHANNEL_ID);
        } catch {}
      }

      if (!streamer.isOnBreak && this.isRunning) {
        this.log(`Stream ended for ${streamer.user.username}. Restarting cycle in 2s...`, "info");
        this.scheduleStreamerReconnect(streamer, 2000);
      }
    } catch (err) {
      if (streamer.cycleTimer) {
        clearTimeout(streamer.cycleTimer);
        streamer.cycleTimer = null;
      }
      streamer.isStartingBroadcast = false;
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      if (streamer.telemetry) {
        try {
          await streamer.telemetry.onStreamEnded(GUILD_ID, CHANNEL_ID);
        } catch {}
      }
      if (!streamer.isOnBreak && this.isRunning) {
        this.log(`[BROADCAST ERROR] ${streamer.user.username}: ${err.message}`, "error");
        streamer.status = "Error. Reconnecting...";
        this.syncDashboardStreamers();
        this.scheduleStreamerReconnect(streamer, 10000);
      }
    }
  }

  async startViewerWatcher() {
    if (!this.isRunning) return;

    try {
      if (this.viewerReconnectTimer) clearTimeout(this.viewerReconnectTimer);
      this.log(`[VIEWER] Joining channel to watch streams...`, "info");
      await this.viewerManager.start();
      this.triggerViewerWatch();
    } catch (err) {
      this.log(`[VIEWER ERROR] Failed to connect: ${err.message}`, "error");
      this.scheduleViewerReconnect(10000);
    }
  }

  triggerViewerWatch() {
    const activeStreamers = this.streamers.filter(
      (s) => s.id && s.client.user && !s.isOnBreak && s.isStreaming && s.streamConfirmedByDiscord
    );
    const { GUILD_ID, CHANNEL_ID } = this.config;

    for (const streamer of activeStreamers) {
      const streamKey = `guild:${GUILD_ID}:${CHANNEL_ID}:${streamer.id}`;
      this.viewerManager.watchStream(streamKey);
    }
  }

  stop() {
    this.isRunning = false;
    if (this.viewerReconnectTimer) clearTimeout(this.viewerReconnectTimer);
    if (this.statsSaveTimer) clearInterval(this.statsSaveTimer);
    if (this.streamWatchdogTimer) clearInterval(this.streamWatchdogTimer);

    if (this.statsData) saveStats(this.statsData);
    this.viewerManager.stop();

    for (const streamer of this.streamers) {
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      if (streamer.reconnectTimer) clearTimeout(streamer.reconnectTimer);
      if (streamer.cycleTimer) clearTimeout(streamer.cycleTimer);
      if (streamer.telemetry) {
        try {
          streamer.telemetry.onStreamEnded(this.config.GUILD_ID, this.config.CHANNEL_ID);
        } catch {}
      }
      try {
        streamer.streamCancelController?.abort();
        streamer.streamer?.stopStream();
        streamer.streamer?.leaveVoice();
        streamer.client.destroy();
      } catch {}
    }
    try {
      this.viewerClient.destroy();
    } catch {}
  }
}
