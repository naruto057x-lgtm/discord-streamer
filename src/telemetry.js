import crypto from "crypto";

export const DESKTOP_USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
  "(KHTML, like Gecko) discord/1.0.9253 Chrome/148.0.7778.280 " +
  "Electron/42.7.1 Safari/537.36";

const FALLBACK_BUILD_NUMBER = 594031;

let cachedImpitClient = null;
let impitChecked = false;
let cachedBuildNumber = null;

async function getHttpFetch() {
  if (!impitChecked) {
    impitChecked = true;
    try {
      const { Impit } = await import("impit");
      cachedImpitClient = new Impit({ browser: "chrome" });
    } catch {
      cachedImpitClient = null;
    }
  }
  return cachedImpitClient ? (url, init) => cachedImpitClient.fetch(url, init) : globalThis.fetch;
}

async function fetchWithTimeout(url, init, timeoutMs = 10000) {
  const httpFetch = await getHttpFetch();
  let timer = null;
  try {
    return await Promise.race([
      httpFetch(url, init),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`HTTP timeout after ${timeoutMs}ms`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export async function fetchLiveDiscordBuildNumber() {
  if (cachedBuildNumber) return cachedBuildNumber;

  const envBuild = Number.parseInt(process.env.CLIENT_BUILD_NUMBER || "", 10);
  if (!Number.isNaN(envBuild) && envBuild > 100000) {
    cachedBuildNumber = envBuild;
    return cachedBuildNumber;
  }

  try {
    const res = await fetchWithTimeout(
      "https://discord.com/login",
      {
        headers: {
          "user-agent": DESKTOP_USER_AGENT,
          accept: "text/html,application/xhtml+xml",
        },
      },
      6000
    );

    if (res.ok) {
      const html = await res.text();
      const assets = [...html.matchAll(/\/assets\/([a-zA-Z0-9._-]+\.js)/g)].map((m) => m[1]);
      const candidates = assets.slice(-4).reverse();

      for (const asset of candidates) {
        try {
          const jsRes = await fetchWithTimeout(
            `https://discord.com/assets/${asset}`,
            { headers: { "user-agent": DESKTOP_USER_AGENT } },
            6000
          );
          if (!jsRes.ok) continue;
          const body = await jsRes.text();
          const match =
            body.match(/["']buildNumber["']\s*,\s*["'](\d{6,7})["']/) ||
            body.match(/build_number\s*:\s*["']?(\d{6,7})["']?/);
          if (match) {
            cachedBuildNumber = Number.parseInt(match[1], 10);
            return cachedBuildNumber;
          }
        } catch {}
      }
    }
  } catch {}

  cachedBuildNumber = FALLBACK_BUILD_NUMBER;
  return cachedBuildNumber;
}

export function buildDesktopWsProperties(buildNumber = FALLBACK_BUILD_NUMBER) {
  return {
    os: "Windows",
    browser: "Discord Client",
    release_channel: "stable",
    client_version: "1.0.9253",
    os_version: "10.0.26200",
    os_arch: "x64",
    app_arch: "x64",
    system_locale: "en-US",
    has_client_mods: false,
    browser_user_agent: DESKTOP_USER_AGENT,
    browser_version: "42.7.1",
    os_sdk_version: "26200",
    client_build_number: buildNumber,
    native_build_number: 88414,
    client_event_source: null,
  };
}

export function buildDiscordClientIdentity(client, overrideBuildNumber = null) {
  const wsProps = client?.options?.ws?.properties || {};
  const httpHeaders = client?.options?.http?.headers || {};

  const userAgent =
    wsProps.browser_user_agent ||
    httpHeaders["User-Agent"] ||
    httpHeaders["user-agent"] ||
    DESKTOP_USER_AGENT;

  const buildNumber =
    overrideBuildNumber || wsProps.client_build_number || cachedBuildNumber || FALLBACK_BUILD_NUMBER;

  const props = {
    os: wsProps.os || "Windows",
    browser: wsProps.browser || "Discord Client",
    release_channel: wsProps.release_channel || "stable",
    client_version: wsProps.client_version || "1.0.9253",
    os_version: wsProps.os_version || "10.0.26200",
    os_arch: wsProps.os_arch || "x64",
    app_arch: wsProps.app_arch || "x64",
    system_locale: wsProps.system_locale || "en-US",
    has_client_mods: wsProps.has_client_mods ?? false,
    browser_user_agent: userAgent,
    browser_version: wsProps.browser_version || "42.7.1",
    os_sdk_version: wsProps.os_sdk_version || "26200",
    client_build_number: buildNumber,
    native_build_number: wsProps.native_build_number || 88414,
    client_event_source: wsProps.client_event_source ?? null,
    client_app_state: "focused",
  };

  return {
    userAgent,
    superProperties: Buffer.from(JSON.stringify(props)).toString("base64"),
    rawProps: props,
  };
}

export async function uploadStreamPreview({ token, client, streamKey, thumbnailDataUrl }) {
  if (!token || !streamKey || !thumbnailDataUrl) return false;
  if (!/^[a-zA-Z0-9:_-]+$/.test(streamKey)) return false;

  try {
    const { userAgent, superProperties } = buildDiscordClientIdentity(client);
    const res = await fetchWithTimeout(
      `https://discord.com/api/v9/streams/${streamKey}/preview`,
      {
        method: "POST",
        headers: {
          authorization: token.trim(),
          "content-type": "application/json",
          origin: "https://discord.com",
          referer: "https://discord.com/channels/@me",
          "user-agent": userAgent,
          "x-super-properties": superProperties,
        },
        body: JSON.stringify({ thumbnail: thumbnailDataUrl }),
      },
      10000
    );

    return res.ok;
  } catch {
    return false;
  }
}

export class TelemetryService {
  constructor(token, user, client = null, logger = null) {
    this.token = token.trim();
    this.user = user;
    this.client = client;
    this.logger = logger;

    const identity = buildDiscordClientIdentity(client);
    this.userAgent = identity.userAgent;
    this.superProperties = identity.superProperties;

    this.analyticsToken = null;
    this.lastInitAttemptAt = 0;
    this.initCooldownMs = 15 * 60 * 1000;
    this.loggedFirstScienceSuccess = false;

    this.streamStartTime = null;
    this.lastHeartbeatTime = null;
    this.heartbeatTimer = null;
    this.heartbeatInFlight = false;
    this.isActive = false;
    this.isDestroyed = false;

    this.heartbeatSessionId = crypto.randomUUID();
    this.launchSignature = crypto.randomUUID();
    this.sequence = 0;
  }

  refreshIdentity() {
    const identity = buildDiscordClientIdentity(this.client);
    this.userAgent = identity.userAgent;
    this.superProperties = identity.superProperties;
  }

  async init(force = false) {
    if (this.isDestroyed) return false;
    const now = Date.now();
    if (!force && this.analyticsToken) return true;
    if (!force && now - this.lastInitAttemptAt < this.initCooldownMs) {
      return false;
    }

    this.lastInitAttemptAt = now;
    this.refreshIdentity();

    try {
      const res = await fetchWithTimeout(
        "https://discord.com/api/v9/users/@me?with_analytics_token=true",
        {
          headers: {
            authorization: this.token,
            origin: "https://discord.com",
            referer: "https://discord.com/channels/@me",
            "user-agent": this.userAgent,
            "x-super-properties": this.superProperties,
          },
        },
        10000
      );

      if (res.ok) {
        const data = await res.json();
        if (data?.analytics_token) {
          this.analyticsToken = data.analytics_token;
          this.logger?.(`[TELEMETRY] Analytics token acquired for ${this.user?.username || "streamer"}.`, "success");
          return true;
        }
        this.logger?.(`[TELEMETRY] /users/@me returned 200 without analytics_token.`, "warn");
        return false;
      }

      this.logger?.(`[TELEMETRY] Failed to get analytics_token (HTTP ${res.status}).`, "warn");
      return false;
    } catch (err) {
      this.logger?.(`[TELEMETRY] Analytics init request error: ${err.message}`, "warn");
      return false;
    }
  }

  nextSequence() {
    this.sequence += 1;
    return this.sequence;
  }

  async postScienceEvents(events) {
    if (this.isDestroyed) return false;

    try {
      if (!this.analyticsToken) {
        await this.init(false);
      }
      if (!this.analyticsToken) {
        return false;
      }

      const now = Date.now();
      const payload = {
        token: this.analyticsToken,
        events: events.map((ev) => ({
          type: ev.type,
          properties: {
            client_track_timestamp: now,
            client_send_timestamp: now,
            client_heartbeat_session_id: this.heartbeatSessionId,
            launch_signature: this.launchSignature,
            event_sequence_number: this.nextSequence(),
            client_app_state: "focused",
            ...ev.properties,
          },
        })),
      };

      const res = await fetchWithTimeout(
        "https://discord.com/api/v9/science",
        {
          method: "POST",
          headers: {
            authorization: this.token,
            "content-type": "application/json",
            origin: "https://discord.com",
            referer: "https://discord.com/channels/@me",
            "user-agent": this.userAgent,
            "x-super-properties": this.superProperties,
          },
          body: JSON.stringify(payload),
        },
        10000
      );

      if (res.status === 204 || res.ok) {
        if (!this.loggedFirstScienceSuccess) {
          this.loggedFirstScienceSuccess = true;
          this.logger?.(
            `[TELEMETRY] Discord accepted /api/v9/science (HTTP ${res.status}) for ${this.user?.username || "streamer"}.`,
            "success"
          );
        }
        return true;
      }

      this.logger?.(
        `[TELEMETRY] /api/v9/science rejected (HTTP ${res.status}) for ${this.user?.username || "streamer"}.`,
        "warn"
      );

      if (res.status === 401 || res.status === 403) {
        this.analyticsToken = null;
      }

      return false;
    } catch (err) {
      this.logger?.(`[TELEMETRY] /api/v9/science error: ${err.message}`, "warn");
      return false;
    }
  }

  async onStreamStarted(guildId, channelId) {
    if (this.isDestroyed) return;

    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    const now = Date.now();
    this.streamStartTime = now;
    this.lastHeartbeatTime = now;
    this.heartbeatSessionId = crypto.randomUUID();
    this.isActive = true;

    await this.postScienceEvents([
      {
        type: "media_session_joined",
        properties: {
          guild_id: guildId,
          channel_id: channelId,
          channel_type: 2,
        },
      },
      {
        type: "video_stream_started",
        properties: {
          guild_id: guildId,
          channel_id: channelId,
          channel_type: 2,
        },
      },
    ]);

    if (!this.isActive || this.isDestroyed) return;

    this.heartbeatTimer = setInterval(async () => {
      if (!this.isActive || this.isDestroyed || !this.streamStartTime || this.heartbeatInFlight) {
        return;
      }

      this.heartbeatInFlight = true;
      try {
        const tickNow = Date.now();
        const trackedMs = Math.max(1000, tickNow - (this.lastHeartbeatTime || tickNow));
        const totalDurationMs = tickNow - this.streamStartTime;
        this.lastHeartbeatTime = tickNow;

        await this.postScienceEvents([
          {
            type: "video_stream_heartbeat",
            properties: {
              guild_id: guildId,
              channel_id: channelId,
              channel_type: 2,
              duration_tracked_ms: trackedMs,
              total_duration_ms: totalDurationMs,
            },
          },
        ]);
      } finally {
        this.heartbeatInFlight = false;
      }
    }, 60000);
  }

  async onStreamEnded(guildId, channelId) {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    if (!this.isActive && !this.streamStartTime) {
      return;
    }

    const durationMs = this.streamStartTime ? Math.max(0, Date.now() - this.streamStartTime) : 0;
    this.isActive = false;
    this.streamStartTime = null;
    this.lastHeartbeatTime = null;

    await this.postScienceEvents([
      {
        type: "video_stream_ended",
        properties: {
          guild_id: guildId,
          channel_id: channelId,
          channel_type: 2,
          duration_ms: durationMs,
        },
      },
    ]);
  }

  async destroy(guildId, channelId) {
    if (this.isDestroyed) return;
    if (this.isActive && guildId && channelId) {
      try {
        await this.onStreamEnded(guildId, channelId);
      } catch {}
    }
    this.isDestroyed = true;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }
}
