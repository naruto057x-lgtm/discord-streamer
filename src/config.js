import dotenv from "dotenv";
import chalk from "chalk";
import ora from "ora";
import { runSetupWizard } from "./wizard.js";

dotenv.config();

export async function loadConfig() {
  const { STREAMER_TOKENS, VIEWER_TOKEN, GUILD_ID, CHANNEL_ID, FPS, BITRATE_KBPS } = process.env;

  const streamerTokens = (STREAMER_TOKENS || "")
    .split(/[,;\n]/)
    .map((t) => t.trim())
    .filter((t) => t.length > 0);

  const uniqueStreamerTokens = [...new Set(streamerTokens)];

  const isConfigIncomplete =
    uniqueStreamerTokens.length === 0 ||
    !VIEWER_TOKEN ||
    !GUILD_ID ||
    !CHANNEL_ID ||
    VIEWER_TOKEN.trim() === "" ||
    GUILD_ID.trim() === "" ||
    CHANNEL_ID.trim() === "";

  if (isConfigIncomplete) {
    return await runSetupWizard();
  }

  const trimmedViewerToken = VIEWER_TOKEN.trim();
  if (uniqueStreamerTokens.includes(trimmedViewerToken)) {
    console.error(chalk.red("Viewer token cannot be the same as a Streamer token. Use a separate alt account."));
    process.exit(1);
  }

  const spinner = ora("Loading environment configuration...").start();
  spinner.succeed(
    chalk.green(`Loaded ${uniqueStreamerTokens.length} streamer token(s) + 1 viewer token (authenticating via impit client).`)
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
    GUILD_ID: GUILD_ID.trim(),
    CHANNEL_ID: CHANNEL_ID.trim(),
    FPS: parseInt(FPS || "10", 10),
    BITRATE_KBPS: parseInt(BITRATE_KBPS || "150", 10),
  };
}
