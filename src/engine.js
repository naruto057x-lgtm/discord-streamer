import { Client, Options } from "@lng2004/discord.js-selfbot-v13";
import { Streamer, prepareStream, playStream, Encoders, Utils } from "@dank074/discord-video-stream";
import { ensureDummyMedia, ensureStreamPreviewImage, injectFFmpegPath } from "./media.js";
import { loadStats, saveStats, parseStreamingBadgeFromProfile } from "./storage.js";
import {
  DESKTOP_USER_AGENT,
  TelemetryService,
  buildDesktopWsProperties,
  fetchLiveDiscordBuildNumber,
  fetchUserBadgesSummary,
  fetchUserConsents,
  uploadStreamPreview,
} from "./telemetry.js";
import { WatcherManager } from "./watcher.js";

function randomInt(min, max) {
  return Math.floor(min + Math.random() * (max - min + 1));
}

function jitterMinutesMs(baseMinutes, varianceRatio = 0.15, minMinutes = 1) {
  const minVal = Math.max(minMinutes, Math.round(baseMinutes * (1 - varianceRatio)));
  const maxVal = Math.max(minVal, Math.round(baseMinutes * (1 + varianceRatio)));
  return randomInt(minVal, maxVal) * 60 * 1000;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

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

function createSelfbotClient(buildNumber) {
  const clientOptions = {
    checkUpdate: false,
  };

  if (typeof Options?.cacheWithLimits === "function") {
    clientOptions.makeCache = Options.cacheWithLimits({
      MessageManager: 0,
      ThreadManager: 0,
      ThreadMemberManager: 0,
      PresenceManager: 0,
      ReactionManager: 0,
      ReactionUserManager: 0,
      GuildBanManager: 0,
      GuildInviteManager: 0,
      StageInstanceManager: 0,
      UserManager: {
        maxSize: 5,
        keepOverLimit: (u) => u.id === u.client.user?.id,
      },
      GuildMemberManager: {
        maxSize: 5,
        keepOverLimit: (m) => m.id === m.client.user?.id,
      },
      VoiceStateManager: {
        maxSize: 5,
        keepOverLimit: (vs) => vs.id === vs.client.user?.id,
      },
    });
  }

  if (process.env.SYNC_CLIENT_IDENTITY !== "false") {
    clientOptions.ws = {
      properties: buildDesktopWsProperties(buildNumber),
    };
  }

  return new Client(clientOptions);
}

function sweepClientCaches(client, targetGuildId) {
  try {
    if (!client) return;
    const selfId = client.user?.id;

    if (client.users?.cache) {
      for (const uid of Array.from(client.users.cache.keys())) {
        if (uid !== selfId) {
          client.users.cache.delete(uid);
        }
      }
    }

    if (client.guilds?.cache) {
      for (const guild of client.guilds.cache.values()) {
        const isTargetGuild = String(guild.id) === String(targetGuildId);

        guild.presences?.cache?.clear?.();
        guild.stageInstances?.cache?.clear?.();
        guild.bans?.cache?.clear?.();
        guild.invites?.cache?.clear?.();
        guild.emojis?.cache?.clear?.();
        guild.stickers?.cache?.clear?.();
        guild.scheduledEvents?.cache?.clear?.();
        guild.commands?.cache?.clear?.();

        if (guild.members?.cache) {
          for (const mid of Array.from(guild.members.cache.keys())) {
            if (!isTargetGuild || mid !== selfId) {
              guild.members.cache.delete(mid);
            }
          }
        }

        if (guild.voiceStates?.cache) {
          for (const vid of Array.from(guild.voiceStates.cache.keys())) {
            if (!isTargetGuild || vid !== selfId) {
              guild.voiceStates.cache.delete(vid);
            }
          }
        }

        if (guild.channels?.cache) {
          for (const channel of guild.channels.cache.values()) {
            channel.messages?.cache?.clear?.();
            channel.threads?.cache?.clear?.();
          }
        }
      }
    }

    if (client.channels?.cache) {
      for (const [cid, channel] of client.channels.cache.entries()) {
        channel.messages?.cache?.clear?.();
        channel.threads?.cache?.clear?.();
        if (channel.type === "DM" || channel.type === "GROUP_DM" || channel.isThread?.()) {
          client.channels.cache.delete(cid);
        }
      }
    }
  } catch {}
}

function getClientCacheStats(client) {
  if (!client) return { users: 0, members: 0, voiceStates: 0, channels: 0 };
  let members = 0;
  let voiceStates = 0;
  if (client.guilds?.cache) {
    for (const g of client.guilds.cache.values()) {
      members += g.members?.cache?.size || 0;
      voiceStates += g.voiceStates?.cache?.size || 0;
    }
  }
  return {
    users: client.users?.cache?.size || 0,
    members,
    voiceStates,
    channels: client.channels?.cache?.size || 0,
  };
}

export class StreamEngine {
  constructor(config, dashboard) {
    this.config = config;
    this.dashboard = dashboard;
    this.enableScienceTelemetry = process.env.ENABLE_SCIENCE_TELEMETRY !== "false";
    this.enableStreamPreview = process.env.ENABLE_STREAM_PREVIEW !== "false";

    const parsedCycle = Number.parseInt(process.env.STREAM_CYCLE_MINUTES ?? "95", 10);
    this.cycleMinutes = Number.isNaN(parsedCycle) ? 95 : parsedCycle <= 0 ? 0 : Math.max(parsedCycle, 10);
    this.breakMinutes = Math.max(Number.parseInt(process.env.STREAM_BREAK_MINUTES || "3", 10) || 3, 1);

    const parsedRest = Number.parseInt(process.env.DAILY_REST_MINUTES ?? "180", 10);
    this.dailyRestMinutes = Number.isNaN(parsedRest) ? 180 : Math.max(0, Math.min(1200, parsedRest));

    const parsedRecycleMb = Number.parseInt(process.env.HEAP_RECYCLE_MB ?? "230", 10);
    this.heapRecycleMb = Number.isNaN(parsedRecycleMb)
      ? 230
      : parsedRecycleMb <= 0
      ? 0
      : Math.max(150, Math.min(290, parsedRecycleMb));

    this.viewerClient = null;
    this.viewerManager = null;
    this.viewerInitialized = false;
    this.statsData = loadStats();
    if (!this.statsData.schedule) {
      this.statsData.schedule = { nextDailyRestAt: null };
    }

    this.streamers = config.streamers.map((s, idx) => {
      const initialStats =
        s.user?.id && this.statsData.streamers[s.user.id]
          ? this.statsData.streamers[s.user.id]
          : { totalSeconds: 0, lastBadgeTier: 0 };

      if (s.user?.id) {
        this.statsData.streamers[s.user.id] = initialStats;
      }

      return {
        index: idx + 1,
        id: s.user?.id || null,
        user: s.user,
        token: s.token,
        client: null,
        streamer: null,
        telemetry: null,
        initialized: false,
        isStreaming: false,
        isStartingBroadcast: false,
        isOnBreak: false,
        streamConfirmedByDiscord: false,
        telemetryStartedForEpoch: 0,
        lastViewerCount: 0,
        lastStreamPaused: false,
        broadcastEpoch: 0,
        failureCount: 0,
        lastViewerSignature: "",
        streamCancelController: null,
        createTimeoutTimer: null,
        previewRefreshTimer: null,
        reconnectTimer: null,
        cycleTimer: null,
        status: "Connecting...",
        sessionFarmedSeconds: 0,
        stats: initialStats,
      };
    });

    this.isRunning = false;
    this.isOnDailyRest = false;
    this.isRecycling = false;
    this.lastTickAt = Date.now();
    this.tickRemainderMs = 0;
    this.viewerReconnectTimer = null;
    this.statsSaveTimer = null;
    this.streamWatchdogTimer = null;
    this.memorySweepTimer = null;
    this.dailyRestTimer = null;
    this.dailyRestResumeTimer = null;
    this.lastMemoryLogAt = 0;
    this.dummyVideoPath = null;
    this.previewDataUrl = null;
    this.liveBuildNumber = 594031;

    this.syncDashboardStreamers();
  }

  log(msg, type = "info") {
    const time = new Date().toLocaleTimeString();
    console.log(`[${time}] [${type.toUpperCase()}] ${msg}`);
    this.dashboard?.addLog(msg, type);
  }

  getExpectedStreamKey(streamerId) {
    return `guild:${this.config.GUILD_ID}:${this.config.CHANNEL_ID}:${streamerId}`;
  }

  matchesStreamerKey(streamKey, streamerId) {
    if (!streamKey || !streamerId) return false;
    return streamKey === this.getExpectedStreamKey(streamerId) || streamKey.endsWith(`:${streamerId}`);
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
    const now = Date.now();
    const rawDeltaMs = Math.max(0, Math.min(10000, now - this.lastTickAt));
    this.lastTickAt = now;
    this.tickRemainderMs += rawDeltaMs;

    const wholeSeconds = Math.floor(this.tickRemainderMs / 1000);
    if (wholeSeconds <= 0) return;
    this.tickRemainderMs -= wholeSeconds * 1000;

    for (const streamer of this.streamers) {
      const hasLiveViewer = streamer.lastViewerCount > 0 && !streamer.lastStreamPaused;
      if (
        !this.isOnDailyRest &&
        streamer.isStreaming &&
        streamer.streamConfirmedByDiscord &&
        !streamer.isOnBreak &&
        hasLiveViewer &&
        streamer.stats
      ) {
        streamer.stats.totalSeconds += wholeSeconds;
        streamer.sessionFarmedSeconds += wholeSeconds;
      }
    }
  }

  async syncSingleProfileBadge(streamer) {
    try {
      if (typeof streamer.client?.user?.getProfile === "function") {
        const profileData = await streamer.client.user.getProfile();
        const detected = parseStreamingBadgeFromProfile(profileData);
        if (detected) {
          const minSeconds = detected.hours * 3600;
          if (streamer.stats.totalSeconds < minSeconds) {
            streamer.stats.totalSeconds = minSeconds;
            streamer.stats.lastBadgeTier = detected.tier;
            saveStats(this.statsData);
            this.log(
              `Profile Badge Detected: ${streamer.user.username} -> ${detected.name} (${detected.hours}h)`,
              "success"
            );
          }
        }
      }
    } catch {}

    try {
      const consents = await fetchUserConsents({
        token: streamer.token,
        client: streamer.client,
      });
      if (consents?.ok) {
        this.log(
          `[ACCOUNT CHECK] ${streamer.user.username} consents -> personalization=${consents.personalization}, usage_statistics=${consents.usageStatistics}`,
          consents.personalization === true && consents.usageStatistics === true ? "success" : "warn"
        );
        if (consents.personalization === false || consents.usageStatistics === false) {
          this.log(
            `[ACCOUNT WARNING] ${streamer.user.username} has privacy consent disabled on Discord backend! Enable BOTH "Use data to personalize my Discord experience" AND "Use data to improve Discord".`,
            "error"
          );
        }
      }
    } catch {}

    try {
      const badgesRes = await fetchUserBadgesSummary({
        token: streamer.token,
        client: streamer.client,
        userId: streamer.id,
      });
      if (badgesRes?.ok) {
        const rawSummary = JSON.stringify(badgesRes.data).slice(0, 350);
        this.log(`[BADGE API] (${badgesRes.url}): ${rawSummary}`, "info");
      }
    } catch {}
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

  async pushStreamPreview(streamer, streamKey) {
    if (!this.enableStreamPreview || !this.previewDataUrl) return;
    const ok = await uploadStreamPreview({
      token: streamer.token,
      client: streamer.client,
      streamKey,
      thumbnailDataUrl: this.previewDataUrl,
    });
    if (ok) {
      this.log(`[STREAMER] Preview thumbnail uploaded for ${streamer.user.username} (${streamKey}).`, "info");
    }
  }

  scheduleNextPreviewRefresh(streamer, streamKey) {
    if (streamer.previewRefreshTimer) clearTimeout(streamer.previewRefreshTimer);
    if (
      !this.isRunning ||
      !streamer.isStreaming ||
      !streamer.streamConfirmedByDiscord ||
      streamer.isOnBreak ||
      this.isOnDailyRest
    ) {
      return;
    }
    const nextRefreshMs = randomInt(8, 13) * 60 * 1000;
    streamer.previewRefreshTimer = setTimeout(async () => {
      streamer.previewRefreshTimer = null;
      if (
        this.isRunning &&
        streamer.isStreaming &&
        streamer.streamConfirmedByDiscord &&
        !streamer.isOnBreak &&
        !this.isOnDailyRest
      ) {
        await this.pushStreamPreview(streamer, streamKey);
        this.scheduleNextPreviewRefresh(streamer, streamKey);
      }
    }, nextRefreshMs);
  }

  clearStreamerTimers(streamer) {
    if (streamer.createTimeoutTimer) {
      clearTimeout(streamer.createTimeoutTimer);
      streamer.createTimeoutTimer = null;
    }
    if (streamer.previewRefreshTimer) {
      clearTimeout(streamer.previewRefreshTimer);
      streamer.previewRefreshTimer = null;
    }
    if (streamer.cycleTimer) {
      clearTimeout(streamer.cycleTimer);
      streamer.cycleTimer = null;
    }
  }

  attachGatewayDiagnostics(client, label) {
    client.on("shardDisconnect", (event, shardId) => {
      const code = event?.code ?? "unknown";
      const reason = event?.reason || "none";
      this.log(`[${label}] Gateway shard ${shardId} disconnected (code: ${code}, reason: ${reason})`, "warn");
      if (code === 4004) {
        this.log(`[${label}] FATAL: Token rejected/disabled by Discord (code 4004)!`, "error");
      }
    });

    client.on("invalidated", () => {
      this.log(
        `[${label}] Gateway session INVALIDATED by Discord (account/token may need verification or replacement)!`,
        "error"
      );
    });

    client.on("error", (err) => {
      this.log(`[${label}] Client error: ${err?.message || err}`, "error");
    });
  }

  scheduleDailyRestCycle() {
    if (this.dailyRestTimer) clearTimeout(this.dailyRestTimer);
    if (!this.isRunning) return;

    if (this.dailyRestMinutes <= 0) {
      this.statsData.schedule.nextDailyRestAt = null;
      saveStats(this.statsData);
      return;
    }

    const now = Date.now();
    let targetRestAt = this.statsData.schedule?.nextDailyRestAt;
    const maxWindowMs = 25 * 3600 * 1000;

    if (!targetRestAt || targetRestAt - now > maxWindowMs) {
      const baseActiveMinutes = Math.max(120, 24 * 60 - this.dailyRestMinutes);
      const activeWindowMs = jitterMinutesMs(baseActiveMinutes, 0.05, 90);
      targetRestAt = now + activeWindowMs;
      this.statsData.schedule.nextDailyRestAt = targetRestAt;
      saveStats(this.statsData);
    } else if (targetRestAt <= now) {
      const overdueMs = now - targetRestAt;
      const restWindowMs = this.dailyRestMinutes * 60 * 1000;
      if (overdueMs < restWindowMs) {
        const remainingMinutes = Math.max(15, Math.round((restWindowMs - overdueMs) / 60000));
        this.log(`[SCHEDULE] Rest window was overdue by ${Math.round(overdueMs / 60000)}m; entering rest for ${remainingMinutes}m.`, "info");
        this.enterDailyRest(remainingMinutes);
        return;
      }
      const baseActiveMinutes = Math.max(120, 24 * 60 - this.dailyRestMinutes);
      targetRestAt = now + jitterMinutesMs(baseActiveMinutes, 0.05, 90);
      this.statsData.schedule.nextDailyRestAt = targetRestAt;
      saveStats(this.statsData);
    }

    const delayMs = Math.max(1000, targetRestAt - now);
    const activeHours = (delayMs / 3600000).toFixed(1);

    this.log(
      `[SCHEDULE] Next daily human rest (${this.dailyRestMinutes}m) in ~${activeHours}h (persisted across restarts).`,
      "info"
    );

    this.dailyRestTimer = setTimeout(() => {
      this.dailyRestTimer = null;
      this.enterDailyRest();
    }, delayMs);
  }

  enterDailyRest(overrideRestMinutes = null) {
    if (!this.isRunning || this.isOnDailyRest || this.dailyRestMinutes <= 0) return;

    const restMs = overrideRestMinutes
      ? overrideRestMinutes * 60 * 1000
      : jitterMinutesMs(this.dailyRestMinutes, 0.1, 15);
    const restActualMin = Math.round(restMs / 60000);
    this.isOnDailyRest = true;
    this.statsData.schedule.nextDailyRestAt = null;

    this.log(`[SCHEDULE] Entering daily human rest for ${restActualMin}m (leaving VC quietly)...`, "info");

    if (this.viewerReconnectTimer) {
      clearTimeout(this.viewerReconnectTimer);
      this.viewerReconnectTimer = null;
    }

    this.viewerManager?.leaveVoiceQuietly();

    for (const streamer of this.streamers) {
      streamer.isOnBreak = true;
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      streamer.lastViewerCount = 0;
      streamer.status = `Daily Rest (${restActualMin}m)...`;
      if (streamer.reconnectTimer) {
        clearTimeout(streamer.reconnectTimer);
        streamer.reconnectTimer = null;
      }
      this.clearStreamerTimers(streamer);
      try {
        streamer.streamCancelController?.abort();
        streamer.streamer?.stopStream();
        streamer.streamer?.leaveVoice();
      } catch {}
    }

    this.syncDashboardStreamers();
    saveStats(this.statsData);

    this.dailyRestResumeTimer = setTimeout(async () => {
      this.dailyRestResumeTimer = null;
      if (!this.isRunning) return;

      this.isOnDailyRest = false;
      this.log("[SCHEDULE] Daily human rest completed. Resuming normal streaming...", "success");

      await this.startViewerWatcher();
      for (const streamer of this.streamers) {
        streamer.isOnBreak = false;
        const staggerMs = randomInt(2000, 6000);
        this.scheduleStreamerReconnect(streamer, staggerMs);
      }

      this.scheduleDailyRestCycle();
    }, restMs);
  }

  async performCleanRecycle(reason) {
    if (this.isRecycling || !this.isRunning) return;
    this.isRecycling = true;
    this.log(`[MEMORY RECYCLE] ${reason} Performing graceful shutdown so supervisor restarts with clean heap...`, "warn");

    const forceTimer = setTimeout(() => {
      process.exit(0);
    }, 6000);
    forceTimer.unref();

    try {
      await this.stop();
    } catch {}

    clearTimeout(forceTimer);
    process.exit(0);
  }

  async start() {
    this.isRunning = true;
    this.lastTickAt = Date.now();
    this.tickRemainderMs = 0;

    injectFFmpegPath();

    this.log("Resolving current Discord desktop client build number...", "info");
    this.liveBuildNumber = await fetchLiveDiscordBuildNumber();
    this.log(`Using Discord Desktop build number: ${this.liveBuildNumber}`, "info");

    this.viewerClient = createSelfbotClient(this.liveBuildNumber);
    this.viewerManager = new WatcherManager(
      this.viewerClient,
      this.config.GUILD_ID,
      this.config.CHANNEL_ID,
      this.dashboard,
      DESKTOP_USER_AGENT
    );

    for (const streamer of this.streamers) {
      streamer.client = createSelfbotClient(this.liveBuildNumber);
      streamer.streamer = new Streamer(streamer.client);
    }

    this.log("Ensuring synthetic test media and preview image exist...", "info");
    this.dummyVideoPath = await ensureDummyMedia();
    if (this.enableStreamPreview) {
      this.previewDataUrl = await ensureStreamPreviewImage(this.dummyVideoPath);
      this.log(
        this.previewDataUrl
          ? "Go-Live JPEG preview thumbnail ready."
          : "Preview image unavailable; continuing without thumbnail upload.",
        this.previewDataUrl ? "info" : "warn"
      );
    }

    if (this.enableScienceTelemetry) {
      this.log("Science /api/v9/science telemetry enabled (matching Impit TLS + client identity).", "info");
    } else {
      this.log("Science /api/v9/science telemetry disabled via ENABLE_SCIENCE_TELEMETRY=false.", "warn");
    }

    for (const streamer of this.streamers) {
      this.attachGatewayDiagnostics(streamer.client, `STREAMER ${streamer.index}`);

      streamer.client.on("raw", (packet) => {
        if (!this.isRunning || !streamer.id) return;

        if (packet.t === "STREAM_CREATE") {
          const streamKey = packet.d?.stream_key || "";
          if (this.matchesStreamerKey(streamKey, streamer.id)) {
            if (streamer.createTimeoutTimer) {
              clearTimeout(streamer.createTimeoutTimer);
              streamer.createTimeoutTimer = null;
            }
            streamer.failureCount = 0;
            streamer.streamConfirmedByDiscord = true;
            streamer.lastStreamPaused = Boolean(packet.d?.paused);
            streamer.lastViewerSignature = "";
            streamer.status = "LIVE (Verified by Discord)";
            this.log(`Discord CONFIRMED Go-Live stream created for ${streamer.user.username}!`, "success");

            if (packet.d?.paused) {
              this.sendGatewayPacket(streamer.client, {
                op: 22,
                d: { stream_key: streamKey, paused: false },
              });
            }

            if (streamer.telemetry && streamer.telemetryStartedForEpoch !== streamer.broadcastEpoch) {
              streamer.telemetryStartedForEpoch = streamer.broadcastEpoch;
              streamer.telemetry
                .onStreamStarted(this.config.GUILD_ID, this.config.CHANNEL_ID, { streamKey })
                .catch(() => {});
            }

            this.pushStreamPreview(streamer, streamKey);
            this.scheduleNextPreviewRefresh(streamer, streamKey);

            this.syncDashboardStreamers();
            this.triggerViewerWatch();
          }
        } else if (packet.t === "STREAM_UPDATE") {
          const streamKey = packet.d?.stream_key || "";
          if (this.matchesStreamerKey(streamKey, streamer.id)) {
            const viewers = Array.isArray(packet.d?.viewer_ids) ? packet.d.viewer_ids : [];
            const paused = Boolean(packet.d?.paused);
            streamer.lastViewerCount = viewers.length;
            streamer.lastStreamPaused = paused;
            const sig = `${viewers.join(",")}|${paused}`;
            if (sig !== streamer.lastViewerSignature) {
              streamer.lastViewerSignature = sig;
              this.log(
                `[STREAMER] Discord STREAM_UPDATE -> viewers: ${viewers.length} [${viewers.join(", ") || "none"}], paused: ${paused}`,
                viewers.length > 0 && !paused ? "success" : "warn"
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
          if (this.matchesStreamerKey(streamKey, streamer.id)) {
            this.log(`Stream RTC Server allocated for ${streamer.user.username} (${packet.d.endpoint})`, "info");
          }
        } else if (packet.t === "STREAM_DELETE") {
          const streamKey = packet.d?.stream_key || "";
          if (this.matchesStreamerKey(streamKey, streamer.id)) {
            const wasConfirmed = streamer.streamConfirmedByDiscord;
            streamer.streamConfirmedByDiscord = false;
            streamer.lastViewerCount = 0;
            streamer.lastStreamPaused = false;
            streamer.lastViewerSignature = "";
            if (streamer.previewRefreshTimer) {
              clearTimeout(streamer.previewRefreshTimer);
              streamer.previewRefreshTimer = null;
            }
            if (streamer.telemetry) {
              streamer.telemetry.onStreamEnded(this.config.GUILD_ID, this.config.CHANNEL_ID).catch(() => {});
            }
            this.log(
              `Discord stream ended for ${streamer.user.username} (reason: ${packet.d?.reason || "unknown"})`,
              "warn"
            );
            this.syncDashboardStreamers();

            if (
              wasConfirmed &&
              this.isRunning &&
              !this.isOnDailyRest &&
              !streamer.isOnBreak &&
              !streamer.isStartingBroadcast
            ) {
              streamer.status = "Stream dropped. Recovering...";
              this.syncDashboardStreamers();
              if (streamer.streamCancelController) {
                streamer.streamCancelController.abort();
              }
              this.scheduleStreamerReconnect(streamer, randomInt(4000, 8000));
            }
          }
        }
      });

      streamer.client.on("ready", async () => {
        streamer.id = streamer.client.user.id;
        streamer.user = streamer.client.user;

        const wsProps = streamer.client.options?.ws?.properties || {};
        this.log(
          `Streamer logged in: ${streamer.user.username} (${streamer.id}) | Gateway identity: browser=${wsProps.browser || "default"}, os=${wsProps.os || "default"}, build=${wsProps.client_build_number || "default"}`,
          "success"
        );

        if (this.viewerClient.user && streamer.id === this.viewerClient.user.id) {
          this.log(`ERROR: Streamer [${streamer.index}] is the same account as Viewer! Stopping.`, "error");
          await this.stop();
          process.exit(1);
        }

        if (streamer.initialized) {
          this.log(`Gateway re-identified for ${streamer.user.username}; keeping active state.`, "info");
          return;
        }
        streamer.initialized = true;

        const existingStats = this.statsData.streamers[streamer.id] || {
          totalSeconds: 0,
          lastBadgeTier: 0,
        };
        this.statsData.streamers[streamer.id] = existingStats;
        streamer.stats = existingStats;

        if (this.enableScienceTelemetry) {
          streamer.telemetry = new TelemetryService(
            streamer.token,
            streamer.user,
            streamer.client,
            (m, t) => this.log(m, t)
          );
          await streamer.telemetry.init();
        }

        await this.syncSingleProfileBadge(streamer);
        this.syncDashboardStreamers();

        await sleep(randomInt(1500, 4000));
        if (this.isRunning && !this.isOnDailyRest) {
          await this.startStreamerBroadcast(streamer);
        }
      });

      streamer.client.on("voiceStateUpdate", (oldState, newState) => {
        if (!this.isRunning || this.isOnDailyRest || !streamer.id || newState.id !== streamer.id) return;

        if (!newState.channelId) {
          if (streamer.isStartingBroadcast || streamer.isOnBreak) return;
          this.log(`Streamer ${streamer.user.username} left voice. Reconnecting...`, "warn");
          streamer.status = "Rejoining...";
          streamer.isStreaming = false;
          streamer.streamConfirmedByDiscord = false;
          streamer.lastViewerCount = 0;
          if (streamer.streamCancelController) streamer.streamCancelController.abort();
          this.scheduleStreamerReconnect(streamer, randomInt(4000, 7000));
          this.syncDashboardStreamers();
        }
      });
    }

    this.attachGatewayDiagnostics(this.viewerClient, "VIEWER");

    this.viewerClient.on("ready", async () => {
      this.config.viewerUser = this.viewerClient.user;
      const wsProps = this.viewerClient.options?.ws?.properties || {};
      const duplicate = this.streamers.some((s) => s.id && s.id === this.viewerClient.user.id);
      if (duplicate) {
        this.log(`ERROR: Viewer account is the same as a Streamer account! Stopping.`, "error");
        await this.stop();
        process.exit(1);
      }

      if (this.viewerInitialized) {
        this.log(`Viewer Gateway re-identified (${this.viewerClient.user.tag}); checking voice...`, "info");
        if (!this.isOnDailyRest) {
          const inVoice = Boolean(
            this.viewerClient.guilds.cache.get(this.config.GUILD_ID)?.members?.me?.voice?.channelId ===
              this.config.CHANNEL_ID
          );
          if (!inVoice) {
            this.scheduleViewerReconnect(randomInt(2000, 5000));
          }
        }
        return;
      }

      this.viewerInitialized = true;
      this.log(
        `Viewer logged in: ${this.viewerClient.user.tag} (${this.viewerClient.user.id}) | Gateway identity: browser=${wsProps.browser || "default"}, build=${wsProps.client_build_number || "default"}`,
        "success"
      );
      await sleep(randomInt(1000, 3000));
      if (this.isRunning && !this.isOnDailyRest) {
        await this.startViewerWatcher();
      }
    });

    this.viewerClient.on("voiceStateUpdate", (oldState, newState) => {
      if (!this.isRunning || this.isOnDailyRest || newState.id !== this.viewerClient.user?.id) return;
      if (this.viewerManager.isJoiningVoice) return;

      if (!newState.channelId) {
        this.log("Viewer disconnected from voice! Rejoining...", "warn");
        this.dashboard.setViewerStatus("Rejoining...");
        this.scheduleViewerReconnect(randomInt(4000, 7000));
      }
    });

    this.statsSaveTimer = setInterval(() => {
      if (this.isRunning && this.statsData) saveStats(this.statsData);
    }, 15000);

    this.streamWatchdogTimer = setInterval(() => {
      if (!this.isRunning || this.isOnDailyRest) return;
      const activeStreamers = this.streamers.filter(
        (s) => !s.isOnBreak && s.isStreaming && s.streamConfirmedByDiscord
      );
      const watchingCount = this.viewerManager.getWatchingCount();
      if (activeStreamers.length > 0 && watchingCount < activeStreamers.length) {
        this.triggerViewerWatch();
      }
    }, 10000);

    this.memorySweepTimer = setInterval(() => {
      if (!this.isRunning || this.isRecycling) return;
      for (const s of this.streamers) {
        sweepClientCaches(s.client, this.config.GUILD_ID);
      }
      sweepClientCaches(this.viewerClient, this.config.GUILD_ID);

      const mem = process.memoryUsage();
      const heapMbNum = mem.heapUsed / 1024 / 1024;
      const now = Date.now();

      if (now - this.lastMemoryLogAt >= 5 * 60 * 1000) {
        this.lastMemoryLogAt = now;
        const heapMb = heapMbNum.toFixed(1);
        const heapTotalMb = (mem.heapTotal / 1024 / 1024).toFixed(1);
        const extMb = (mem.external / 1024 / 1024).toFixed(1);
        const abMb = (mem.arrayBuffers / 1024 / 1024).toFixed(1);
        const rssMb = (mem.rss / 1024 / 1024).toFixed(1);

        const sCache = getClientCacheStats(this.streamers[0]?.client);
        const vCache = getClientCacheStats(this.viewerClient);

        this.log(
          `[MEMORY] Heap: ${heapMb}/${heapTotalMb} MB | Ext: ${extMb} MB | AB: ${abMb} MB | RSS: ${rssMb} MB | Cache(S/V): u=${sCache.users}/${vCache.users} m=${sCache.members}/${vCache.members} vs=${sCache.voiceStates}/${vCache.voiceStates} ch=${sCache.channels}/${vCache.channels}`,
          "info"
        );
      }

      if (this.heapRecycleMb > 0) {
        const allOnBreak = this.streamers.every((s) => s.isOnBreak || !s.isStreaming);
        const softLimit = Math.max(170, this.heapRecycleMb - 25);
        if ((allOnBreak && heapMbNum >= softLimit) || heapMbNum >= this.heapRecycleMb) {
          this.performCleanRecycle(
            `Heap reached ${heapMbNum.toFixed(1)} MB (limit=${this.heapRecycleMb} MB, allOnBreak=${allOnBreak}).`
          );
        }
      }
    }, 60 * 1000);

    this.scheduleDailyRestCycle();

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
    if (!this.isRunning || this.isOnDailyRest || this.isRecycling || streamer.isOnBreak || streamer.isStartingBroadcast) {
      return;
    }
    streamer.isStreaming = false;
    streamer.streamConfirmedByDiscord = false;
    streamer.lastViewerCount = 0;

    if (streamer.reconnectTimer) {
      return;
    }

    streamer.reconnectTimer = setTimeout(() => {
      streamer.reconnectTimer = null;
      if (this.isRunning && !this.isOnDailyRest && !this.isRecycling && !streamer.isOnBreak) {
        this.startStreamerBroadcast(streamer);
      }
    }, delayMs);
  }

  scheduleViewerReconnect(delayMs = 5000) {
    if (!this.isRunning || this.isOnDailyRest || this.isRecycling || this.viewerReconnectTimer) return;
    this.viewerReconnectTimer = setTimeout(() => {
      this.viewerReconnectTimer = null;
      if (this.isRunning && !this.isOnDailyRest && !this.isRecycling) this.startViewerWatcher();
    }, delayMs);
  }

  async startStreamerBroadcast(streamer) {
    if (!this.isRunning || this.isOnDailyRest || this.isRecycling || streamer.isStartingBroadcast || streamer.isOnBreak) {
      return;
    }
    streamer.isStartingBroadcast = true;
    streamer.broadcastEpoch += 1;
    const currentEpoch = streamer.broadcastEpoch;

    const { GUILD_ID, CHANNEL_ID, FPS, BITRATE_KBPS } = this.config;
    let streamOutput = null;

    try {
      if (streamer.reconnectTimer) {
        clearTimeout(streamer.reconnectTimer);
        streamer.reconnectTimer = null;
      }
      this.clearStreamerTimers(streamer);
      if (streamer.streamCancelController) {
        streamer.streamCancelController.abort();
      }
      streamer.streamCancelController = new AbortController();

      try {
        streamer.streamer?.stopStream();
      } catch {}

      streamer.status = "Joining Voice Channel...";
      this.log(`[STREAMER] ${streamer.user.username} joining VC: ${CHANNEL_ID}...`, "info");
      this.syncDashboardStreamers();

      await withTimeout(
        streamer.streamer.joinVoice(GUILD_ID, CHANNEL_ID),
        25000,
        "Streamer joinVoice timed out after 25s"
      );
      if (!this.isRunning || this.isOnDailyRest || this.isRecycling || streamer.broadcastEpoch !== currentEpoch) return;
      this.log(`[STREAMER] ${streamer.user.username} joined VC successfully!`, "success");

      const preStreamPauseMs = randomInt(4000, 11000);
      this.log(`[STREAMER] Pausing ${(preStreamPauseMs / 1000).toFixed(1)}s before starting Go-Live...`, "info");
      await sleep(preStreamPauseMs);
      if (!this.isRunning || this.isOnDailyRest || this.isRecycling || streamer.broadcastEpoch !== currentEpoch) return;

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

      const effectiveFps = Math.max(FPS || 15, 5);
      const effectiveBitrate = Math.max(BITRATE_KBPS || 150, 100);

      const encoder =
        typeof Encoders?.software === "function"
          ? Encoders.software({
              x264: { preset: "ultrafast" },
              x265: { preset: "ultrafast" },
            })
          : undefined;

      const videoCodec =
        typeof Utils?.normalizeVideoCodec === "function" ? Utils.normalizeVideoCodec("H264") : "H264";

      this.log(`[STREAMER] Transcoding media (${effectiveFps} FPS, ${effectiveBitrate} kbps)...`, "info");

      const media = await prepareStream(this.dummyVideoPath, {
        ...(encoder ? { encoder } : {}),
        videoCodec,
        bitrateVideo: effectiveBitrate,
        bitrateVideoMax: effectiveBitrate + 50,
        fps: effectiveFps,
        width: 480,
        height: 270,
        includeAudio: true,
        customInputOptions: ["-stream_loop", "-1"],
        signal: streamer.streamCancelController.signal,
      });

      const mediaStartedAt = Date.now();
      if (media?.promise) {
        media.promise
          .then(() => {
            if (
              streamer.broadcastEpoch === currentEpoch &&
              !streamer.isOnBreak &&
              !this.isOnDailyRest &&
              !this.isRecycling &&
              this.isRunning
            ) {
              const ranSec = ((Date.now() - mediaStartedAt) / 1000).toFixed(1);
              this.log(
                `[FFMPEG NOTICE] ${streamer.user.username} transcode pipeline finished unexpectedly after ${ranSec}s!`,
                "warn"
              );
            }
          })
          .catch((err) => {
            if (
              streamer.broadcastEpoch === currentEpoch &&
              !streamer.isOnBreak &&
              !this.isOnDailyRest &&
              !this.isRecycling &&
              this.isRunning
            ) {
              this.log(`[FFMPEG ERROR] ${streamer.user.username}: ${err.message}`, "error");
            }
          });
      }

      streamOutput = media?.output || media;
      if (!this.isRunning || this.isOnDailyRest || this.isRecycling || streamer.broadcastEpoch !== currentEpoch) {
        streamer.streamCancelController.abort();
        if (streamOutput && typeof streamOutput.destroy === "function" && !streamOutput.destroyed) {
          streamOutput.destroy();
        }
        return;
      }

      streamer.isStreaming = true;
      streamer.isStartingBroadcast = false;
      streamer.status = "Opening Go-Live Stream...";
      this.syncDashboardStreamers();

      streamer.createTimeoutTimer = setTimeout(() => {
        if (
          this.isRunning &&
          !this.isOnDailyRest &&
          !this.isRecycling &&
          streamer.broadcastEpoch === currentEpoch &&
          streamer.isStreaming &&
          !streamer.streamConfirmedByDiscord &&
          !streamer.isOnBreak
        ) {
          this.log(
            `[STREAMER] Timed out waiting for STREAM_CREATE (20s) on ${streamer.user.username}. Retrying...`,
            "warn"
          );
          streamer.streamCancelController?.abort();
        }
      }, 20000);

      if (this.cycleMinutes > 0) {
        const cycleDurationMs = jitterMinutesMs(this.cycleMinutes, 0.15, 10);
        const cycleMinActual = Math.round(cycleDurationMs / 60000);
        this.log(`[STREAMER] Scheduled Go-Live cycle for ${streamer.user.username}: ${cycleMinActual}m`, "info");

        streamer.cycleTimer = setTimeout(() => {
          if (
            !this.isRunning ||
            this.isOnDailyRest ||
            this.isRecycling ||
            streamer.isOnBreak ||
            streamer.broadcastEpoch !== currentEpoch
          ) {
            return;
          }
          const breakDurationMs = jitterMinutesMs(this.breakMinutes, 0.5, 2);
          const breakMinActual = Math.round(breakDurationMs / 60000);

          this.log(
            `[STREAMER] ${cycleMinActual}m cycle finished for ${streamer.user.username}. Taking a ${breakMinActual}m break...`,
            "info"
          );
          streamer.isOnBreak = true;
          streamer.isStreaming = false;
          streamer.streamConfirmedByDiscord = false;
          streamer.lastViewerCount = 0;
          streamer.status = `Break (${breakMinActual}m)...`;
          this.clearStreamerTimers(streamer);
          this.syncDashboardStreamers();

          if (streamer.id) {
            this.viewerManager.stopSession(this.getExpectedStreamKey(streamer.id));
          }

          try {
            streamer.streamCancelController?.abort();
            streamer.streamer?.stopStream();
            streamer.streamer?.leaveVoice();
          } catch {}

          const heapMbNum = process.memoryUsage().heapUsed / 1024 / 1024;
          const softLimit = this.heapRecycleMb > 0 ? Math.max(170, this.heapRecycleMb - 25) : 0;
          if (softLimit > 0 && heapMbNum >= softLimit) {
            this.performCleanRecycle(
              `Cycle break recycle at ${heapMbNum.toFixed(1)} MB (soft limit=${softLimit} MB).`
            );
            return;
          }

          if (streamer.reconnectTimer) {
            clearTimeout(streamer.reconnectTimer);
          }
          streamer.reconnectTimer = setTimeout(() => {
            streamer.reconnectTimer = null;
            streamer.isOnBreak = false;
            if (this.isRunning && !this.isOnDailyRest && !this.isRecycling) {
              this.startStreamerBroadcast(streamer);
            }
          }, breakDurationMs);
        }, cycleDurationMs);
      }

      this.log(`[STREAMER] Starting Go-Live broadcast via WebRTC engine...`, "info");
      await playStream(streamOutput, streamer.streamer, {
        type: "go-live",
        signal: streamer.streamCancelController.signal,
      });

      this.clearStreamerTimers(streamer);
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      streamer.lastViewerCount = 0;

      if (streamer.telemetry) {
        streamer.telemetry.onStreamEnded(GUILD_ID, CHANNEL_ID).catch(() => {});
      }

      if (
        !streamer.isOnBreak &&
        !this.isOnDailyRest &&
        !this.isRecycling &&
        this.isRunning &&
        streamer.broadcastEpoch === currentEpoch
      ) {
        this.log(`Stream ended for ${streamer.user.username}. Restarting cycle...`, "info");
        this.scheduleStreamerReconnect(streamer, randomInt(2000, 5000));
      }
    } catch (err) {
      this.clearStreamerTimers(streamer);
      streamer.isStartingBroadcast = false;
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      streamer.lastViewerCount = 0;

      if (streamer.telemetry) {
        streamer.telemetry.onStreamEnded(GUILD_ID, CHANNEL_ID).catch(() => {});
      }

      if (
        !streamer.isOnBreak &&
        !this.isOnDailyRest &&
        !this.isRecycling &&
        this.isRunning &&
        streamer.broadcastEpoch === currentEpoch
      ) {
        streamer.failureCount += 1;
        const backoffMs = Math.min(60000, 5000 * Math.pow(2, Math.min(streamer.failureCount - 1, 3)));
        this.log(`[BROADCAST ERROR] ${streamer.user.username}: ${err.message} (retrying in ${backoffMs / 1000}s)`, "error");
        streamer.status = "Error. Reconnecting...";
        this.syncDashboardStreamers();
        this.scheduleStreamerReconnect(streamer, backoffMs);
      }
    } finally {
      if (streamer.broadcastEpoch === currentEpoch) {
        streamer.isStartingBroadcast = false;
      }
      if (streamOutput && typeof streamOutput.destroy === "function" && !streamOutput.destroyed) {
        try {
          streamOutput.destroy();
        } catch {}
      }
    }
  }

  async startViewerWatcher() {
    if (!this.isRunning || this.isOnDailyRest || this.isRecycling || !this.viewerManager) return;

    try {
      if (this.viewerReconnectTimer) {
        clearTimeout(this.viewerReconnectTimer);
        this.viewerReconnectTimer = null;
      }
      this.log(`[VIEWER] Joining channel to watch streams...`, "info");
      await this.viewerManager.start();
      this.triggerViewerWatch();
    } catch (err) {
      this.log(`[VIEWER ERROR] Failed to connect: ${err.message}`, "error");
      this.scheduleViewerReconnect(10000);
    }
  }

  triggerViewerWatch() {
    if (this.isOnDailyRest || this.isRecycling || !this.viewerManager) return;
    const activeStreamers = this.streamers.filter(
      (s) => s.id && s.client?.user && !s.isOnBreak && s.isStreaming && s.streamConfirmedByDiscord
    );

    for (const streamer of activeStreamers) {
      const streamKey = this.getExpectedStreamKey(streamer.id);
      this.viewerManager.watchStream(streamKey);
    }
  }

  async stop() {
    this.isRunning = false;
    if (this.viewerReconnectTimer) clearTimeout(this.viewerReconnectTimer);
    if (this.statsSaveTimer) clearInterval(this.statsSaveTimer);
    if (this.streamWatchdogTimer) clearInterval(this.streamWatchdogTimer);
    if (this.memorySweepTimer) clearInterval(this.memorySweepTimer);
    if (this.dailyRestTimer) clearTimeout(this.dailyRestTimer);
    if (this.dailyRestResumeTimer) clearTimeout(this.dailyRestResumeTimer);

    if (this.statsData) saveStats(this.statsData);
    this.viewerManager?.stop();

    const cleanupTasks = this.streamers.map(async (streamer) => {
      streamer.isStreaming = false;
      streamer.streamConfirmedByDiscord = false;
      streamer.lastViewerCount = 0;
      if (streamer.reconnectTimer) clearTimeout(streamer.reconnectTimer);
      this.clearStreamerTimers(streamer);

      if (streamer.telemetry) {
        try {
          await streamer.telemetry.destroy(this.config.GUILD_ID, this.config.CHANNEL_ID);
        } catch {}
      }

      try {
        streamer.streamCancelController?.abort();
        streamer.streamer?.stopStream();
        streamer.streamer?.leaveVoice();
        streamer.client?.destroy();
      } catch {}
    });

    await Promise.allSettled(cleanupTasks);

    try {
      this.viewerClient?.destroy();
    } catch {}
  }
}
