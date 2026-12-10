import fs from "fs";
import path from "path";
import { execSync, spawnSync } from "child_process";

export function injectFFmpegPath() {
  // استخدام ffmpeg النظام المثبت في دبيان
  if (fs.existsSync("/usr/bin/ffmpeg")) {
    process.env.PATH = `/usr/bin:${process.env.PATH || ""}`;
  }
}

export async function ensureDummyMedia() {
  injectFFmpegPath();

  const assetsDir = path.resolve(process.cwd(), "assets");
  if (!fs.existsSync(assetsDir)) {
    fs.mkdirSync(assetsDir, { recursive: true });
  }

  const outputPath = path.join(assetsDir, "dummy_stream.mp4");

  // لو الملف موجود وفيه صوت وصورة سليمين لا نعيد إنشاؤه
  if (fs.existsSync(outputPath)) {
    const stat = fs.statSync(outputPath);
    if (stat.size > 10000) {
      return outputPath;
    }
  }

  console.log("[MEDIA] Generating synthetic stream dummy video with silent audio...");

  // توليد فيديو 480x270 خفيف جداً 10fps مع تراك صوت صامت لتفادي كراش ffmpeg
  const ffmpegArgs = [
    "-y",
    "-f", "lavfi",
    "-i", "testsrc=size=480x270:rate=10",
    "-f", "lavfi",
    "-i", "anullsrc=channel_layout=stereo:sample_rate=48000",
    "-c:v", "libx264",
    "-pix_fmt", "yuv420p",
    "-preset", "ultrafast",
    "-tune", "zerolatency",
    "-b:v", "150k",
    "-c:a", "aac",
    "-b:a", "32k",
    "-t", "10",
    outputPath,
  ];

  const res = spawnSync("ffmpeg", ffmpegArgs, { stdio: "inherit" });
  if (res.error || res.status !== 0) {
    throw new Error(`FFmpeg failed to generate dummy media: ${res.error?.message || "exit code " + res.status}`);
  }

  console.log(`[MEDIA] Dummy stream ready at: ${outputPath}`);
  return outputPath;
}
