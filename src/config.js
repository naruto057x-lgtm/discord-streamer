javascript
import dotenv from "dotenv";
import chalk from "chalk";
import ora from "ora";
import { runSetupWizard } from "./wizard.js";

dotenv.config();

function clampInt(rawValue, fallback, min, max) {
  const parsed = Number.parseInt(String(rawValue ?? ""), 10);
  if (Number.isNaN(parsed)) return fallback;
  return Math.min(max, Math.max(min, parsed));
}

function isHeadlessEnvironment() {
  return (
    !process.stdout.isTTY ||
    Boolean(process.env.RAILWAY_ENVIRONMENT) ||
    Boolean(process.env.RAILWAY_PROJECT_ID) ||
    process.env.PLAIN_LOGS === "true"
  );
}

export async function loadConfig() {
  const { STREAMER_TOKENS, VIEWER_TOKEN, GUILD_ID, CHANNEL_ID, FPS, BITRATE_KBPS } = process.env;

  const streamerTokens = (STREAMER_TOKENS || "")
    .split(/[,;\n]/)
    .map((t) => t.trim())
    .filter((t) => t.length > 0);

  const uniqueStreamerTokens = [...new Set(streamerTokens)];

  const trimmedViewerToken = (VIEWER_TOKEN || "").trim();
  const trimmedGuildId = (GUILD_ID || "").trim();
  const trimmedChannelId = (CHANNEL_ID || "").trim();

  const missingVars = [];
  if (uniqueStreamerTokens.length === 0) missingVars.push("STREAMER_TOKENS");
  if (!trimmedViewerToken) missingVars.push("VIEWER_TOKEN");
  if (!trimmedGuildId) missingVars.push("GUILD_ID");
  if (!trimmedChannelId) missingVars.push("CHANNEL_ID");

  if (missingVars.length > 0) {
    if (isHeadlessEnvironment()) {
      console.error(
        chalk.red(
          `[CONFIG ERROR] Missing required environment variable(s) in headless mode: ${missingVars.join(", ")}.`
        )
      );
      process.exit(1);
    }
    return await runSetupWizard();
  }

  if (!/^\d{17,20}$/.test(trimmedGuildId) || !/^\d{17,20}$/.test(trimmedChannelId)) {
    console.error(chalk.red("[CONFIG ERROR] GUILD_ID and CHANNEL_ID must be valid 17-20 digit Discord IDs."));
    process.exit(1);
  }

  if (uniqueStreamerTokens.includes(trimmedViewerToken)) {
    console.error(chalk.red("Viewer token cannot be the same as a Streamer token. Use a separate alt account."));
    process.exit(1);
  }

  const parsedFps = clampInt(FPS, 15, 5, 60);
  const parsedBitrate = clampInt(BITRATE_KBPS, 150, 100, 4000);

  const spinner = ora("Loading environment configuration...").start();
  spinner.succeed(
    chalk.green(
      `Loaded ${uniqueStreamerTokens.length} streamer token(s) + 1 viewer token (${parsedFps} FPS / ${parsedBitrate} kbps).`
    )
  );

  return {
    STREAMER_TOKENS: uniqueStreamerTokens.join(","),
    streamers: uniqueStreamerTokens.map((token, i) => ({
      token,
      user: {
        id: null,
        username: `Streamer-${i + 1}`,
        tag: `Streamer-${i + 1}`,
      },
    })),
    VIEWER_TOKEN: trimmedViewerToken,
    viewerUser: {
      id: null,
      username: "Viewer",
    },
    GUILD_ID: trimmedGuildId,
    CHANNEL_ID: trimmedChannelId,
    FPS: parsedFps,
    BITRATE_KBPS: parsedBitrate,
  };
}
