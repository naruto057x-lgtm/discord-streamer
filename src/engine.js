import { Client } from "@lng2004/discord.js-selfbot-v13";
import { Streamer, prepareStream, playStream, Encoders } from "@dank074/discord-video-stream";
import { ensureDummyMedia, injectFFmpegPath } from "./media.js";
import { loadStats, saveStats, detectProfileStreamingBadge } from "./storage.js";
import { TelemetryService } from "./telemetry.js";
import { WatcherManager } from "./watcher.js";

export class StreamEngine {
  constructor(config, dashboard) {
    this.config = config;
    this.dashboard = dashboard;

    this.viewerClient = new Client({ checkUpdate: false });
    this.viewerManager = new WatcherManager(
      this.viewerClient,
      config.GUILD_ID,
      config.CHANNEL_ID,
      dashboard
    );
    this.statsData = loadStats();

    this.streamers = config.streamers.map((s) => {
      const streamerStats = this.statsData.streamers[s.user.id] || {
        totalSeconds: 0,
        lastBadgeTier: 0,
      };
      this.statsData.streamers[s.user.id] = streamerStats;

      const client = new Client({ checkUpdate: false });
      return {
        id: s.user.id,
        user: s.user,
        token: s.token,
        client: client,
        streamer: new Streamer(client),
        telemetry: new TelemetryService(s.token, s.user),
        isStreaming: false,
        isStartingBroadcast: false,
        streamConfirmedByDiscord: false,
        streamCancelController: null,
        reconnectTimer: null,
        status: "Connecting...",
        sessionFarmedSeconds: 0,
        stats: streamerStats,
      };
    });

    this.isRunning = false;
    this.viewerReconnectTimer = null;
    this.statsSaveTimer = null;
    this.profileCheckTimer = null;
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
        id: s.id,
        username: s.user.username,
        tag: s.user.tag || s.user.username,
        status: s.status,
        isStreaming: s.isStreaming,
        totalSeconds: s.stats.totalSeconds,
        sessionSeconds: s.sessionFarmedSeconds,
      }))
    );
  }

  tick() {
    for (const streamer of this.streamers) {
      if (streamer.isStreaming && streamer.streamConfirmedByDiscord) {
        streamer.stats.totalSeconds += 1;
        streamer.sessionFarmedSeconds += 1;
      }
    }
  }

  async start() {
    this.isRunning = true;
    injectFFmpegPath();

    this.log("Ensuring synthetic test media exists...", "info");
    this.dummyVideoPath = await ensureDummyMedia();

    await this.checkAllProfileBadges();
    await Promise.all(this.streamers.map((s) => s.telemetry.init()));

    for (const streamer of this.streamers) {
      streamer.client.on("raw", (packet) => {
        if (!this.isRunning) return;

        if (packet.t === "STREAM_CREATE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.user.id)) {
            streamer.streamConfirmedByDiscord = true;
            streamer.status = "LIVE (Verified by Discord)";
            this.log(`Discord CONFIRMED Go-Live stream created for ${streamer.user.username}!`, "success");
            this.syncDashboardStreamers();
            this.triggerViewerWatch();
          }
        } else if (packet.t === "STREAM_SERVER_UPDATE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.user.id)) {
            this.log(`Stream RTC Server allocated for ${streamer.user.username} (${packet.d.endpoint})`, "info");
          }
        } else if (packet.t === "STREAM_DELETE") {
          const streamKey = packet.d?.stream_key || "";
          if (streamKey.includes(streamer.user.id)) {
            streamer.streamConfirmedByDiscord = false;
            this.log(`Discord stream ended for ${streamer.user.username}`, "warn");
          }
        }
      });

      streamer.client.on("ready", async () => {
        this.log(`Streamer client logged in: ${streamer.user.username}`, "success");
        await this.startStreamerBroadcast(streamer);
      });

      streamer.client.on("voiceStateUpdate", (oldState, newState) => {
        if (!this.isRunning || newState.id !== streamer.user.id) return;

        if (!newState.channelId) {
          if (streamer.isStartingBroadcast) return;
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
      this.log(`Viewer client logged in: ${this.viewerClient.user.tag}`, "success");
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

    this.profileCheckTimer = setInterval(async () => {
      if (this.isRunning) await this.checkAllProfileBadges();
    }, 5 * 60 * 1000);

    this.streamWatchdogTimer = setInterval(() => {
      if (!this.isRunning) return;
      const activeStreamers = this.streamers.filter((s) => s.isStreaming && s.streamConfirmedByDiscord);
      const watchingCount = this.viewerManager.getWatchingCount();
      if (activeStreamers.length > 0 && watchingCount < activeStreamers.length) {
        this.triggerViewerWatch();
      }
    }, 10000);

    const logins = [
      ...this.streamers.map((s) => s.client.login(s.token)),
      this.viewerClient.login(this.config.VIEWER_TOKEN),
    ];
    await Promise.all(logins);
  }

  scheduleStreamerReconnect(streamer, delayMs = 5000) {
    if (!this.isRunning) return;
    streamer.isStreaming = false;
    streamer.streamConfirmedByDiscord = false;

    if (streamer.reconnectTimer) clearTimeout(streamer.reconnectTimer);
    streamer.reconnectTimer = setTimeout(() => {
      streamer.reconnectTimer = null;
      if (this.isRunning) this.startStreamerBroadcast(streamer);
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

  async checkAllProfileBadges() {
    try {
      for (const streamer of this.streamers) {
        const detected = await detectProfileStreamingBadge(streamer.id, streamer.token);
        if (detected) {
          const minSeconds = detected.hours * 3600;
          if (streamer.stats.totalSeconds < minSeconds) {
            streamer.stats.totalSeconds = minSeconds;
            streamer.stats.lastBadgeTier = detected.tier;
            saveStats(this.statsData);
            this.log(`Profile Badge Detected: ${streamer.user.username} -> ${detected.name} (${detected.hours}h)`, "success");
          }
        }
      }
      this.syncDashboardStreamers();
    } catch {}
  }

  async startStreamerBroadcast(streamer) {
    if (!this.isRunning || streamer.isStartingBroadcast) return;
    streamer.isStartingBroadcast = true;

    const { GUILD_ID, CHANNEL_ID, FPS, BITRATE_KBPS } = this.config;

    try {
      if (streamer.reconnectTimer) clearTimeout(streamer.reconnectTimer);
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
          this.log(`⚠️ WARNING: Account ${streamer.user.username} does NOT have 'STREAM' permission in channel #${channel.name}! Discord will reject screen share. Please give the role permission.`, "error");
        }
      }

      const effectiveFps = Math.max(FPS || 10, 5);
      const effectiveBitrate = Math.max(BITRATE_KBPS || 150, 100);

      const encoder = typeof Encoders?.software === "function"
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

      this.log(`[STREAMER] Requesting Go-Live stream creation from Discord (Opcode 18)...`, "info");
      streamer.client.ws.broadcast({
        op: 18,
        d: {
          type: "guild",
          guild_id: GUILD_ID,
          channel_id: CHANNEL_ID,
          preferred_region: null,
        },
      });

      setTimeout(() => {
        if (!streamer.streamConfirmedByDiscord && streamer.isStreaming) {
          this.log(`[STREAMER] Still waiting for Discord STREAM_CREATE packet. If stream doesn't appear, verify channel permissions.`, "warn");
        }
      }, 7000);

      streamer.isStreaming = true;
      await streamer.telemetry.onStreamStarted(GUILD_ID, CHANNEL_ID);

      this.log(`[STREAMER] Playing media pipeline to Discord WebRTC engine...`, "info");
      await playStream(streamOutput, streamer.streamer, {
        type: "go-live",
        signal: streamer.streamCancelController.signal,
      });

      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      this.log(`Stream finished for ${streamer.user.username}. Restarting cycle...`, "info");
      this.scheduleStreamerReconnect(streamer, 2000);
    } catch (err) {
      streamer.isStartingBroadcast = false;
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      this.log(`[BROADCAST ERROR] ${streamer.user.username}: ${err.message}`, "error");
      streamer.status = "Error. Reconnecting...";
      this.syncDashboardStreamers();
      this.scheduleStreamerReconnect(streamer, 10000);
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
    const activeStreamers = this.streamers.filter((s) => s.client.user && s.isStreaming && s.streamConfirmedByDiscord);
    const { GUILD_ID, CHANNEL_ID } = this.config;

    for (const streamer of activeStreamers) {
      const streamKey = `guild:${GUILD_ID}:${CHANNEL_ID}:${streamer.user.id}`;
      this.viewerManager.watchStream(streamKey);
    }
  }

  stop() {
    this.isRunning = false;
    if (this.viewerReconnectTimer) clearTimeout(this.viewerReconnectTimer);
    if (this.statsSaveTimer) clearInterval(this.statsSaveTimer);
    if (this.profileCheckTimer) clearInterval(this.profileCheckTimer);
    if (this.streamWatchdogTimer) clearInterval(this.streamWatchdogTimer);

    if (this.statsData) saveStats(this.statsData);
    this.viewerManager.stop();

    for (const streamer of this.streamers) {
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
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
