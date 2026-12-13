import fs from "fs";
import path from "path";
import { BADGE_TIERS } from "./constants.js";

const DATA_DIR = path.resolve(process.cwd(), "data");
const STATS_FILE = path.join(DATA_DIR, "stats.json");
const STATS_BACKUP_FILE = path.join(DATA_DIR, "stats.json.bak");
const STATS_TMP_FILE = path.join(DATA_DIR, "stats.json.tmp");

function normalizeStatsShape(parsed) {
  if (!parsed || typeof parsed !== "object" || !parsed.streamers || typeof parsed.streamers !== "object") {
    return null;
  }
  const schedule =
    parsed.schedule && typeof parsed.schedule === "object"
      ? {
          nextDailyRestAt:
            typeof parsed.schedule.nextDailyRestAt === "number" && Number.isFinite(parsed.schedule.nextDailyRestAt)
              ? parsed.schedule.nextDailyRestAt
              : null,
        }
      : { nextDailyRestAt: null };

  return {
    streamers: parsed.streamers,
    schedule,
    lastUpdated: parsed.lastUpdated || null,
  };
}

function readValidStatsFile(filePath) {
  if (!fs.existsSync(filePath)) return null;
  const raw = fs.readFileSync(filePath, "utf-8");
  return normalizeStatsShape(JSON.parse(raw));
}

export function loadStats() {
  try {
    if (!fs.existsSync(DATA_DIR)) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
    }

    try {
      const primary = readValidStatsFile(STATS_FILE);
      if (primary) return primary;
    } catch (err) {
      console.warn(`[STORAGE] Primary stats.json failed to parse (${err.message}). Trying backup...`);
    }

    try {
      const backup = readValidStatsFile(STATS_BACKUP_FILE);
      if (backup) {
        console.warn("[STORAGE] Restored stats from stats.json.bak.");
        return backup;
      }
    } catch (err) {
      console.warn(`[STORAGE] Backup stats.json.bak also unreadable (${err.message}).`);
    }
  } catch (err) {
    console.warn(`[STORAGE] Unable to initialize data directory: ${err.message}`);
  }

  return { streamers: {}, schedule: { nextDailyRestAt: null } };
}

export function saveStats(statsData) {
  try {
    if (!fs.existsSync(DATA_DIR)) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
    }

    const payload = JSON.stringify(
      {
        streamers: statsData?.streamers || {},
        schedule: {
          nextDailyRestAt: statsData?.schedule?.nextDailyRestAt ?? null,
        },
        lastUpdated: new Date().toISOString(),
      },
      null,
      2
    );

    fs.writeFileSync(STATS_TMP_FILE, payload, "utf-8");
    if (fs.existsSync(STATS_FILE)) {
      try {
        fs.copyFileSync(STATS_FILE, STATS_BACKUP_FILE);
      } catch {}
    }
    fs.renameSync(STATS_TMP_FILE, STATS_FILE);
  } catch (err) {
    console.warn(`[STORAGE] Failed to save stats atomically: ${err.message}`);
  }
}

export function parseStreamingBadgeFromProfile(data) {
  try {
    const badges = Array.isArray(data?.badges)
      ? data.badges
      : Array.isArray(data?.user_profile?.badges)
      ? data.user_profile.badges
      : [];

    for (const badge of badges) {
      const id = String(badge?.id || "").toLowerCase();
      const desc = String(badge?.description || "").toLowerCase();

      const isStreamBadge =
        id.includes("stream") ||
        id.includes("golive") ||
        id.includes("go_live") ||
        desc.includes("stream");

      if (isStreamBadge) {
        for (let i = BADGE_TIERS.length - 1; i >= 0; i--) {
          const tier = BADGE_TIERS[i];
          if (
            id.includes(`lvl${tier.tier}`) ||
            id.includes(`tier_${tier.tier}`) ||
            id.includes(`tier${tier.tier}`) ||
            id.includes(`${tier.hours}_hour`) ||
            desc.includes(`${tier.hours} hour`)
          ) {
            return tier;
          }
        }
        return BADGE_TIERS[0];
      }
    }

    return null;
  } catch {
    return null;
  }
}
