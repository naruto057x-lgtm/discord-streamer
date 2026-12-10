import chalk from "chalk";
import { loadConfig } from "./config.js";
import { Dashboard } from "./dashboard.js";

async function main() {
  try {
    const config = await loadConfig();

    if (!process.env.DEBUG) {
      process.env.DEBUG = "*";
    }
    if (!process.env.DEBUG_LEVEL) {
      process.env.DEBUG_LEVEL = process.env.VERBOSE_DEBUG === "true" ? "DEBUG" : "INFO";
    }
    process.env.DEBUG_COLORS = process.stdout.isTTY ? "true" : "false";

    const { StreamEngine } = await import("./engine.js");

    if (process.stdout.isTTY && process.env.PLAIN_LOGS !== "true") {
      console.clear();
    }

    const dashboard = new Dashboard(config);
    dashboard.render();
    dashboard.addLog(
      `Debug logging enabled (DEBUG=${process.env.DEBUG}, DEBUG_LEVEL=${process.env.DEBUG_LEVEL})`,
      "info"
    );

    let engine = null;
    const tickInterval = setInterval(() => {
      if (engine) {
        engine.tick();
      } else {
        dashboard.render();
      }
    }, 1000);

    engine = new StreamEngine(config, dashboard);
    await engine.start();

    let isExiting = false;
    const handleExit = () => {
      if (isExiting) return;
      isExiting = true;
      clearInterval(tickInterval);
      dashboard.addLog("Exiting cleanly...", "warn");
      if (engine) engine.stop();
      console.log(chalk.yellow("\nDisconnected from Discord. Exiting.\n"));
      process.exit(0);
    };

    process.on("SIGINT", handleExit);
    process.on("SIGTERM", handleExit);
  } catch (error) {
    console.error(chalk.red("\nFatal error:"), error);
    process.exit(1);
  }
}

process.on("unhandledRejection", (reason) => {
  console.error("[UNHANDLED REJECTION]", reason);
});

process.on("uncaughtException", (err) => {
  console.error("[UNCAUGHT EXCEPTION]", err);
});

main();
