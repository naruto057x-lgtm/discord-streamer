import chalk from "chalk";
import { loadConfig } from "./config.js";
import { Dashboard } from "./dashboard.js";

async function main() {
  try {
    const config = await loadConfig();

    // تشغيل وضع اللوجز الخطية النظيفة للاستضافة السحابية
    process.env.PLAIN_LOGS = "true";

    const { StreamEngine } = await import("./engine.js");

    console.log(chalk.cyan("=================================================="));
    console.log(chalk.cyan("🚀 Discord Streamer Service Starting on Railway"));
    console.log(chalk.cyan(`Target Guild: ${config.GUILD_ID} | Channel: ${config.CHANNEL_ID}`));
    console.log(chalk.cyan("=================================================="));

    const dashboard = new Dashboard(config);
    let engine = null;

    // طباعة ملخص كل 30 ثانية بدون مسح الشاشة
    let lastSummary = Date.now();
    const tickInterval = setInterval(() => {
      if (engine) {
        engine.tick();
      }

      // طباعة سطر ملخص دوري كل 30 ثانية
      if (Date.now() - lastSummary > 30000) {
        lastSummary = Date.now();
        if (engine && engine.streamers.length > 0) {
          const s = engine.streamers[0];
          const farmedHours = (s.stats.totalSeconds / 3600).toFixed(3);
          console.log(
            chalk.magenta(
              `[STATUS UPDATE] Streamer: ${s.user.username} (${s.status}) | Discord Verified: ${s.streamConfirmedByDiscord} | Total Farmed: ${farmedHours}h | Viewer: ${dashboard.viewerStatus}`
            )
          );
        }
      }
    }, 1000);

    engine = new StreamEngine(config, dashboard);
    await engine.start();

    let isExiting = false;
    const handleExit = () => {
      if (isExiting) return;
      isExiting = true;
      clearInterval(tickInterval);
      console.log(chalk.yellow("\nShutting down stream engine..."));
      if (engine) engine.stop();
      process.exit(0);
    };

    process.on("SIGINT", handleExit);
    process.on("SIGTERM", handleExit);
  } catch (error) {
    console.error(chalk.red("\n[FATAL STARTUP ERROR]:"), error);
    process.exit(1);
  }
}

process.on("unhandledRejection", (reason) => {
  console.error("[UNHANDLED REJECTION DETECTED]:", reason);
});

process.on("uncaughtException", (err) => {
  console.error("[UNCAUGHT EXCEPTION DETECTED]:", err);
});

main();
