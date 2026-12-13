import chalk from "chalk";
import { loadConfig } from "./config.js";
import { Dashboard } from "./dashboard.js";

async function main() {
  let engine = null;
  let tickInterval = null;
  let isExiting = false;

  const handleExit = async (signal, exitCode = 0) => {
    if (isExiting) return;
    isExiting = true;
    if (tickInterval) clearInterval(tickInterval);

    console.log(chalk.yellow(`\n[${signal}] Shutting down stream engine gracefully...`));

    const forceTimer = setTimeout(() => {
      console.error(chalk.red("[SHUTDOWN] Timeout reached, forcing exit."));
      process.exit(exitCode);
    }, 5000);
    forceTimer.unref();

    try {
      if (engine) {
        await engine.stop();
      }
    } catch (err) {
      console.error(chalk.red("[SHUTDOWN ERROR]:"), err);
    } finally {
      clearTimeout(forceTimer);
      process.exit(exitCode);
    }
  };

  process.on("SIGINT", () => handleExit("SIGINT", 0));
  process.on("SIGTERM", () => handleExit("SIGTERM", 0));

  process.on("unhandledRejection", (reason) => {
    console.error("[UNHANDLED REJECTION DETECTED]:", reason);
  });

  process.on("uncaughtException", async (err) => {
    console.error("[UNCAUGHT EXCEPTION DETECTED]:", err);
    await handleExit("UNCAUGHT_EXCEPTION", 1);
  });

  try {
    const config = await loadConfig();

    if (process.env.PLAIN_LOGS === undefined) {
      process.env.PLAIN_LOGS = "true";
    }

    const { StreamEngine } = await import("./engine.js");

    console.log(chalk.cyan("=================================================="));
    console.log(chalk.cyan("🚀 Discord Streamer Service Starting on Railway"));
    console.log(chalk.cyan(`Target Guild: ${config.GUILD_ID} | Channel: ${config.CHANNEL_ID}`));
    console.log(chalk.cyan("=================================================="));

    const dashboard = new Dashboard(config);

    let lastSummary = Date.now();
    tickInterval = setInterval(() => {
      if (engine) {
        engine.tick();
      }

      if (Date.now() - lastSummary > 30000) {
        lastSummary = Date.now();
        if (engine && engine.streamers.length > 0) {
          const summaryLine = engine.streamers
            .map((s) => {
              const farmedHours = ((s.stats?.totalSeconds || 0) / 3600).toFixed(3);
              return `${s.user.username} (${s.status}, Verified: ${s.streamConfirmedByDiscord}, Farmed: ${farmedHours}h)`;
            })
            .join(" | ");

          const mediaStats = engine.viewerManager?.getTelemetrySummary?.() || {
            videoPackets: 0,
            audioPackets: 0,
            rtcpRr: 0,
          };

          const heapMb = (process.memoryUsage().heapUsed / 1024 / 1024).toFixed(1);

          console.log(
            chalk.magenta(
              `[STATUS UPDATE] ${summaryLine} | Viewer: ${dashboard.viewerStatus} (RX vid=${mediaStats.videoPackets}, aud=${mediaStats.audioPackets}, RR=${mediaStats.rtcpRr}) | Heap: ${heapMb}MB`
            )
          );
        }
      }
    }, 1000);

    engine = new StreamEngine(config, dashboard);
    await engine.start();
  } catch (error) {
    console.error(chalk.red("\n[FATAL STARTUP ERROR]:"), error);
    await handleExit("FATAL_STARTUP", 1);
  }
}

main();
