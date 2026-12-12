import fs from "fs";
import path from "path";
import { spawnSync } from "child_process";

export function injectFFmpegPath() {
  if (fs.existsSync("/usr/bin/ffmpeg")) {
    const parts = (process.env.PATH || "").split(path.delimiter).filter(Boolean);
    if (!parts.includes("/usr/bin")) {
      process.env.PATH = ["/usr/bin", ...parts].join(path.delimiter);
    }
  }
}

export async function ensureDummyMedia() {
  injectFFmpegPath();

  const assetsDir = path.resolve(process.cwd(), "assets");
  if (!fs.existsSync(assetsDir)) {
    fs.mkdirSync(assetsDir, { recursive: true });
  }

  const durationSeconds = Math.max(60, Number.parseInt(process.env.DUMMY_MEDIA_SECONDS || "600", 10) || 600);
  const outputPath = path.join(assetsDir, "dummy_stream_10m.mp4");

  if (fs.existsSync(outputPath)) {
    const stat = fs.statSync(outputPath);
    if (stat.size > 500000) {
      return outputPath;
    }
  }

  console.log(`[MEDIA] Generating ${durationSeconds}s synthetic test video with silent audio...`);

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
    "-g", "20",
    "-keyint_min", "20",
    "-b:v", "120k",
    "-c:a", "aac",
    "-b:a", "32k",
    "-t", String(durationSeconds),
    outputPath,
  ];

  const res = spawnSync("ffmpeg", ffmpegArgs, { stdio: "inherit" });
  if (res.error || res.status !== 0) {
    throw new Error(`FFmpeg failed to generate dummy media: ${res.error?.message || "exit code " + res.status}`);
  }

  console.log(`[MEDIA] Dummy stream ready at: ${outputPath}`);
  return outputPath;
}

export async function ensureStreamPreviewImage(videoPath) {
  injectFFmpegPath();

  try {
    const assetsDir = path.resolve(process.cwd(), "assets");
    if (!fs.existsSync(assetsDir)) {
      fs.mkdirSync(assetsDir, { recursive: true });
    }

    const previewPath = path.join(assetsDir, "preview.jpg");
    const sourceVideo = videoPath || path.join(assetsDir, "dummy_stream_10m.mp4");

    if (!fs.existsSync(previewPath) || fs.statSync(previewPath).size < 500) {
      if (!fs.existsSync(sourceVideo)) {
        return null;
      }

      const res = spawnSync(
        "ffmpeg",
        ["-y", "-ss", "1", "-i", sourceVideo, "-frames:v", "1", "-q:v", "6", previewPath],
        { stdio: "ignore" }
      );

      if (res.error || res.status !== 0 || !fs.existsSync(previewPath)) {
        return null;
      }
    }

    const base64 = fs.readFileSync(previewPath).toString("base64");
    return `data:image/jpeg;base64,${base64}`;
  } catch {
    return null;
  }
}
