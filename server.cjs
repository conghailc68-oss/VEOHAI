var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// server.ts
var import_dotenv = __toESM(require("dotenv"), 1);
var import_express = __toESM(require("express"), 1);
var import_path = __toESM(require("path"), 1);
var import_vite = require("vite");
var import_genai = require("@google/genai");
var import_crypto = __toESM(require("crypto"), 1);
var import_stream = require("stream");
import_dotenv.default.config();
var jobsStore = {};
var jobQueue = [];
var activeJobs = [];
var startsInLastMinute = [];
var MAX_CONCURRENT = 4;
var RPM_LIMIT = 4;
function checkQueue() {
  const now = Date.now();
  startsInLastMinute = startsInLastMinute.filter((time) => now - time < 6e4);
  while (activeJobs.length < MAX_CONCURRENT && jobQueue.length > 0) {
    if (startsInLastMinute.length >= RPM_LIMIT) {
      for (const qId of jobQueue) {
        if (jobsStore[qId] && jobsStore[qId].status === "Pending") {
          jobsStore[qId].status = "Waiting";
        }
      }
      break;
    }
    const jobId = jobQueue.shift();
    if (!jobId) break;
    const job = jobsStore[jobId];
    if (!job) continue;
    job.status = "Running";
    activeJobs.push(jobId);
    startsInLastMinute.push(Date.now());
    startJobToGemini(job).catch((err) => {
      console.error(`Error starting job ${jobId}:`, err);
      job.status = "Failed";
      job.error = err.message || String(err);
      activeJobs = activeJobs.filter((id) => id !== jobId);
      checkQueue();
    });
  }
  if (startsInLastMinute.length < RPM_LIMIT) {
    for (const qId of jobQueue) {
      if (jobsStore[qId] && jobsStore[qId].status === "Waiting") {
        jobsStore[qId].status = "Pending";
      }
    }
  }
}
setInterval(checkQueue, 2e3);
setInterval(pollActiveJobs, 1e4);
var ai = null;
function getAiClient() {
  if (!ai) {
    const key = process.env.GEMINI_API_KEY;
    if (!key) {
      throw new Error("GEMINI_API_KEY is missing or undefined");
    }
    ai = new import_genai.GoogleGenAI({ apiKey: key });
  }
  return ai;
}
async function startJobToGemini(job) {
  const aiClient = getAiClient();
  let apiModel = "veo-3.1-lite-generate-preview";
  if (job.model === "Veo 3-High") {
    apiModel = "veo-3.1-generate-preview";
  } else if (job.model === "Veo 2") {
    apiModel = "veo-2.0-generate-preview";
  } else {
    apiModel = "veo-3.1-lite-generate-preview";
  }
  let imageBytes;
  if (job.image && job.image.data) {
    imageBytes = job.image.data.replace(/^data:image\/\w+;base64,/, "");
  }
  const payload = {
    model: apiModel,
    config: {
      numberOfVideos: 1,
      aspectRatio: job.aspectRatio,
      resolution: apiModel === "veo-3.1-generate-preview" ? "1080p" : "720p"
    }
  };
  if (job.prompt) {
    payload.prompt = job.prompt;
  }
  if (!job.prompt && !imageBytes) {
    payload.prompt = "A beautiful scenic view";
  }
  if (imageBytes && job.image?.mimeType) {
    payload.image = {
      imageBytes,
      mimeType: job.image.mimeType
    };
  }
  const operation = await aiClient.models.generateVideos(payload);
  if (!operation || !operation.name) {
    throw new Error("Did not receive a valid operation name from the API");
  }
  job.operationName = operation.name;
}
async function pollActiveJobs() {
  if (activeJobs.length === 0) return;
  const aiClient = getAiClient();
  for (let i = 0; i < activeJobs.length; i++) {
    const jobId = activeJobs[i];
    const job = jobsStore[jobId];
    if (!job || !job.operationName) continue;
    try {
      const op = new import_genai.GenerateVideosOperation();
      op.name = job.operationName;
      const updated = await aiClient.operations.getVideosOperation({ operation: op });
      if (updated.done) {
        const uri = updated.response?.generatedVideos?.[0]?.video?.uri;
        if (updated.error) {
          job.status = "Failed";
          job.error = updated.error.message || JSON.stringify(updated.error);
        } else if (uri) {
          job.status = "Completed";
          job.videoUri = uri;
        } else {
          job.status = "Failed";
          job.error = "No video generated by the model.";
        }
        activeJobs = activeJobs.filter((id) => id !== jobId);
        i--;
      }
    } catch (e) {
      console.error(`Error polling job ${jobId}:`, e);
    }
  }
  checkQueue();
}
async function startServer() {
  const app = (0, import_express.default)();
  const PORT = 3e3;
  app.use(import_express.default.json({ limit: "50mb" }));
  app.get("/api/health", (req, res) => {
    const hasKey = !!process.env.GEMINI_API_KEY;
    res.json({ ok: hasKey, message: hasKey ? "API key configured" : "GEMINI_API_KEY is not set" });
  });
  app.get("/api/jobs", (req, res) => {
    try {
      const allJobs = Object.values(jobsStore).sort((a, b) => b.createdAt - a.createdAt);
      const summaryJobs = allJobs.map((j) => ({ ...j, image: void 0 }));
      res.json(summaryJobs);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });
  app.post("/api/jobs", (req, res) => {
    try {
      const payloads = req.body.payloads;
      if (!Array.isArray(payloads)) {
        return res.status(400).json({ error: "Expected 'payloads' array" });
      }
      const createdJobs = [];
      for (const p of payloads) {
        const qty = Math.max(1, parseInt(p.quantity) || 1);
        for (let i = 0; i < qty; i++) {
          const newJob = {
            id: import_crypto.default.randomUUID(),
            prompt: p.prompt || "",
            inputType: p.inputType || "Text to Video",
            image: p.image,
            model: p.model || "Veo 3-Fast",
            aspectRatio: p.aspectRatio || "16:9",
            quantity: 1,
            status: "Pending",
            createdAt: Date.now() + i
            // minor increment to preserve sorting
          };
          jobsStore[newJob.id] = newJob;
          jobQueue.push(newJob.id);
          createdJobs.push({ ...newJob, image: void 0 });
        }
      }
      checkQueue();
      res.json(createdJobs);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });
  app.post("/api/jobs/:id/retry", (req, res) => {
    try {
      const jobId = req.params.id;
      const job = jobsStore[jobId];
      if (!job) {
        return res.status(404).json({ error: "Job not found" });
      }
      if (job.status === "Failed") {
        job.status = "Pending";
        job.error = void 0;
        job.operationName = void 0;
        job.videoUri = void 0;
        if (!jobQueue.includes(jobId) && !activeJobs.includes(jobId)) {
          jobQueue.push(jobId);
        }
        checkQueue();
        res.json({ success: true, job: { ...job, image: void 0 } });
      } else {
        res.status(400).json({ error: "Can only retry Failed jobs" });
      }
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });
  app.get("/api/jobs/:id/video", async (req, res) => {
    try {
      const jobId = req.params.id;
      const job = jobsStore[jobId];
      if (!job) return res.status(404).send("Job not found");
      if (job.status !== "Completed" || !job.videoUri) {
        return res.status(400).send("Video not ready");
      }
      const key = process.env.GEMINI_API_KEY;
      if (!key) throw new Error("API key missing on server");
      const response = await fetch(job.videoUri, {
        headers: {
          "x-goog-api-key": key
        },
        redirect: "follow"
        // FIX: explicitly follow redirects (Gemini may redirect to signed URL)
      });
      if (!response.ok) {
        throw new Error(`Failed to fetch video from Gemini: ${response.status} ${response.statusText}`);
      }
      const contentType = response.headers.get("content-type") || "video/mp4";
      const contentLength = response.headers.get("content-length");
      res.setHeader("Content-Type", contentType);
      res.setHeader("Accept-Ranges", "bytes");
      if (contentLength) {
        res.setHeader("Content-Length", contentLength);
      }
      res.setHeader("Content-Disposition", `inline; filename="video-${jobId.substring(0, 8)}.mp4"`);
      if (response.body) {
        const nodeStream = import_stream.Readable.fromWeb(response.body);
        nodeStream.pipe(res);
        nodeStream.on("error", (err) => {
          console.error("Stream error:", err);
          if (!res.headersSent) res.status(500).send("Stream error");
          else res.end();
        });
      } else {
        res.status(500).send("No response body from Gemini");
      }
    } catch (err) {
      console.error("Error streaming video:", err);
      if (!res.headersSent) res.status(500).send(err.message);
      else res.end();
    }
  });
  if (process.env.NODE_ENV !== "production") {
    const vite = await (0, import_vite.createServer)({
      server: { middlewareMode: true },
      appType: "spa"
    });
    app.use(vite.middlewares);
  } else {
    const distPath = import_path.default.join(process.cwd(), "dist");
    app.use(import_express.default.static(distPath));
    app.get("*", (req, res) => {
      res.sendFile(import_path.default.join(distPath, "index.html"));
    });
  }
  app.listen(PORT, "0.0.0.0", () => {
    console.log(`Server running on http://localhost:${PORT}`);
  });
}
startServer();
//# sourceMappingURL=server.cjs.map
