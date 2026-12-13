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

  const rawFps = Number.parseInt(process.env.FPS || "15", 10);
  const targetFps = Number.isNaN(rawFps) ? 15 : Math.min(60, Math.max(5, rawFps));
  const durationSeconds = Math.max(60, Number.parseInt(process.env.DUMMY_MEDIA_SECONDS || "600", 10) || 600);
  const outputPath = path.join(assetsDir, `dummy_stream_${targetFps}fps_${durationSeconds}s.mp4`);

  if (fs.existsSync(outputPath)) {
    const stat = fs.statSync(outputPath);
    if (stat.size > 500000) {
      return outputPath;
    }
  }

  console.log(
    `[MEDIA] Generating ${durationSeconds}s synthetic test video (${targetFps} FPS, 1.0s IDR GOP, low-level stereo audio)...`
  );

  const ffmpegArgs = [
    "-y",
    "-f", "lavfi",
    "-i", `testsrc=size=480x270:rate=${targetFps}`,
    "-f", "lavfi",
    "-i", "sine=frequency=220:sample_rate=48000",
    "-af", "volume=0.002,aformat=channel_layouts=stereo",
    "-c:v", "libx264",
    "-pix_fmt", "yuv420p",
    "-preset", "ultrafast",
    "-tune", "zerolatency",
    "-g", String(targetFps),
    "-keyint_min", String(targetFps),
    "-sc_threshold", "0",
    "-b:v", "120k",
    "-c:a", "aac",
    "-ac", "2",
    "-b:a", "32k",
    "-t", String(durationSeconds),
    outputPath,
  ];

  const res = spawnSync("ffmpeg", ffmpegArgs, { stdio: "inherit" });
  if (res.error || res.status !== 0) {
    throw new Error(`FFmpeg failed to generate dummy media: ${res.error?.message || "exit code " + res.status}`);
  }

  const previewPath = path.join(assetsDir, "preview.jpg");
  if (fs.existsSync(previewPath)) {
    try {
      fs.unlinkSync(previewPath);
    } catch {}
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
    const sourceVideo = videoPath;

    if (!fs.existsSync(previewPath) || fs.statSync(previewPath).size < 500) {
      if (!sourceVideo || !fs.existsSync(sourceVideo)) {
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
