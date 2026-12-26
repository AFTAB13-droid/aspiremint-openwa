import express from "express";
import mongoose from "mongoose";
import pino from "pino";
import crypto from "crypto";
import makeWASocket, {
  Browsers,
  DisconnectReason,
  initAuthCreds,
  BufferJSON,
  proto,
  fetchLatestBaileysVersion,
} from "@whiskeysockets/baileys";

const PORT = Number(process.env.PORT || 7860);
const API_KEY = (process.env.API_KEY || "").trim();
const MONGODB_URI = (process.env.MONGODB_URI || "").trim();

const app = express();
app.use(express.json({ limit: "1mb" }));

// --- MongoDB Auth Session Store (Persists WhatsApp pairing across restarts) ---
const SessionSchema = new mongoose.Schema(
  {
    _id: { type: String, required: true },
    data: { type: String, required: true },
  },
  { timestamps: true }
);
const OpenWASession =
  mongoose.models.OpenWASession ||
  mongoose.model("OpenWASession", SessionSchema, "openwa_auth_sessions");

async function useMongoAuthState() {
  const writeData = async (key, data) => {
    const serialized = JSON.stringify(data, BufferJSON.replacer);
    await OpenWASession.findByIdAndUpdate(
      key,
      { _id: key, data: serialized },
      { upsert: true, new: true }
    );
  };

  const readData = async (key) => {
    const doc = await OpenWASession.findById(key).lean();
    if (!doc) return null;
    return JSON.parse(doc.data, BufferJSON.reviver);
  };

  const removeData = async (key) => {
    await OpenWASession.findByIdAndDelete(key);
  };

  const creds = (await readData("creds")) || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const out = {};
          await Promise.all(
            ids.map(async (id) => {
              let value = await readData(`${type}-${id}`);
              if (type === "app-state-sync-key" && value) {
                value = proto.Message.AppStateSyncKeyData.fromObject(value);
              }
              out[id] = value;
            })
          );
          return out;
        },
        set: async (data) => {
          const tasks = [];
          for (const category of Object.keys(data)) {
            for (const id of Object.keys(data[category])) {
              const value = data[category][id];
              const key = `${category}-${id}`;
              tasks.push(value ? writeData(key, value) : removeData(key));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => writeData("creds", creds),
    clearAll: () => OpenWASession.deleteMany({}),
  };
}

// --- Baileys Socket & Background Queue ---
let sock = null;
let isConnected = false;
let connectedPhone = null;
let latestQr = null;
let authClearFn = null;
const sendQueue = [];
let isWorkerRunning = false;
let lastSentAt = null;
let lastSentTo = null;
let lastSendError = null;

function normalizePhoneDigits(raw) {
  let d = String(raw || "").replace(/\D/g, "");
  if (d.length === 11 && d.startsWith("0")) {
    d = "91" + d.slice(1);
  } else if (d.length === 10) {
    d = "91" + d;
  }
  return d;
}

async function startWhatsApp() {
  const { state, saveCreds, clearAll } = await useMongoAuthState();
  authClearFn = clearAll;
  const { version } = await fetchLatestBaileysVersion();

  sock = makeWASocket({
    version,
    logger: pino({ level: "silent" }),
    auth: state,
    printQRInTerminal: false,
    browser: Browsers.ubuntu("Chrome"),
    markOnlineOnConnect: false,
    syncFullHistory: false,
    connectTimeoutMs: 60000,
  });

  sock.ev.on("creds.update", saveCreds);

  sock.ev.on("connection.update", async (update) => {
    const { connection, lastDisconnect, qr } = update;
    if (qr) {
      latestQr = qr;
    }
    if (connection === "open") {
      isConnected = true;
      latestQr = null;
      connectedPhone = sock?.user?.id?.split(":")[0] || null;
      console.log("[OpenWA] Connected:", connectedPhone);
      processQueue();
    } else if (connection === "close") {
      isConnected = false;
      connectedPhone = null;
      const statusCode = lastDisconnect?.error?.output?.statusCode;
      const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
      console.log("[OpenWA] Closed:", statusCode, "Reconnect:", shouldReconnect);
      if (!shouldReconnect && authClearFn) {
        await authClearFn();
      }
      setTimeout(startWhatsApp, 3000);
    }
  });
}

async function sendViaBaileys(rawPhone, text) {
  const digits = normalizePhoneDigits(rawPhone);
  let targetJid = `${digits}@s.whatsapp.net`;
  try {
    const [result] = await sock.onWhatsApp(digits);
    if (result?.exists && result?.jid) {
      targetJid = result.jid;
    } else if (result && result.exists === false) {
      throw new Error(`Number ${digits} is not registered on WhatsApp`);
    }
  } catch (lookupErr) {
    if (lookupErr?.message?.includes("not registered")) throw lookupErr;
    // If onWhatsApp lookup fails transiently, fall back to standard JID
  }
  const sent = await sock.sendMessage(targetJid, { text });
  lastSentAt = new Date().toISOString();
  lastSentTo = digits;
  lastSendError = null;
  return sent;
}

async function processQueue() {
  if (isWorkerRunning || !isConnected || !sock) return;
  isWorkerRunning = true;

  while (sendQueue.length > 0 && isConnected && sock) {
    const job = sendQueue.shift();
    try {
      await sendViaBaileys(job.phone, job.message);
    } catch (err) {
      lastSendError = err?.message || String(err);
      console.error("[OpenWA Queue Error]:", lastSendError);
    }
    // Safe 1.5s anti-ban spacing between messages
    await new Promise((r) => setTimeout(r, 1500));
  }

  isWorkerRunning = false;
}

// --- API Key Auth Middleware ---
function requireApiKey(req, res, next) {
  if (!API_KEY) {
    return res.status(500).json({ success: false, message: "API_KEY env var not configured" });
  }
  const provided = req.headers["x-api-key"] || req.query.apiKey || "";
  if (provided !== API_KEY) {
    return res.status(401).json({ success: false, message: "Invalid API key" });
  }
  next();
}

// --- Endpoints ---
app.get("/health", (req, res) => {
  res.json({
    ok: true,
    connected: isConnected,
    queued: sendQueue.length,
    lastSentAt,
    lastSendError,
  });
});

app.get("/api/status", requireApiKey, (req, res) => {
  res.json({
    success: true,
    connected: isConnected,
    phone: connectedPhone,
    queued: sendQueue.length,
    lastSentAt,
    lastSentTo,
    lastSendError,
    qr: isConnected ? null : latestQr,
    message: isConnected ? "Connected" : "Awaiting 8-digit pairing or QR scan",
  });
});

// Request 8-digit pairing code for a phone number (e.g. 919876543210)
app.post("/api/pair", requireApiKey, async (req, res) => {
  try {
    if (isConnected) {
      return res.json({ success: true, alreadyConnected: true, phone: connectedPhone });
    }
    if (!sock) {
      return res.status(503).json({ success: false, message: "Socket initializing, try again in 3s" });
    }
    const digits = normalizePhoneDigits(req.body?.phone);
    if (digits.length < 11) {
      return res.status(400).json({ success: false, message: "Enter valid phone with country code (e.g. 919876543210)" });
    }
    const code = await sock.requestPairingCode(digits);
    return res.json({ success: true, code, normalizedPhone: digits });
  } catch (err) {
    return res.status(500).json({ success: false, message: err?.message || "Pairing failed" });
  }
});

// Disconnect current WhatsApp number and clear MongoDB session so a new number can be paired
app.post("/api/logout", requireApiKey, async (req, res) => {
  try {
    if (sock) {
      try {
        await sock.logout();
      } catch (e) {
        try { sock.end(undefined); } catch (_) {}
      }
    }
    isConnected = false;
    connectedPhone = null;
    if (authClearFn) {
      await authClearFn();
    }
    setTimeout(startWhatsApp, 1000);
    return res.json({ success: true, message: "Disconnected! Ready to pair a new number." });
  } catch (err) {
    return res.status(500).json({ success: false, message: err?.message || "Logout failed" });
  }
});

// Instant Non-Blocking Queue Endpoint (Returns 202 in <10ms)
app.post("/api/enqueue", requireApiKey, (req, res) => {
  const { phone, message, userName } = req.body || {};
  if (!phone || !message) {
    return res.status(400).json({ success: false, message: "phone and message are required" });
  }
  if (!isConnected) {
    return res.status(503).json({ success: false, message: "WhatsApp not paired/connected yet" });
  }
  const jobId = `wa_${crypto.randomBytes(6).toString("hex")}`;
  sendQueue.push({ jobId, phone, message, userName });
  processQueue();
  return res.status(202).json({ success: true, jobId, queued: sendQueue.length });
});

// Direct Synchronous Send (Used by Admin Test Button to verify real delivery)
app.post("/api/send-direct", requireApiKey, async (req, res) => {
  try {
    const { phone, message } = req.body || {};
    if (!phone || !message) {
      return res.status(400).json({ success: false, message: "phone and message are required" });
    }
    if (!isConnected || !sock) {
      return res.status(503).json({ success: false, message: "WhatsApp not connected" });
    }
    const sent = await sendViaBaileys(phone, message);
    return res.json({
      success: true,
      messageId: sent?.key?.id || "DELIVERED",
    });
  } catch (err) {
    lastSendError = err?.message || "Direct send failed";
    return res.status(500).json({ success: false, message: lastSendError });
  }
});

// Simple Pairing Dashboard UI
app.get("/", (req, res) => {
  res.send(`<!DOCTYPE html>
<html>
<head>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <title>AspireMint OpenWA Gateway</title>
  <style>
    body{font-family:system-ui,sans-serif;background:#f8fafc;color:#0f172a;display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0;padding:16px}
    .card{background:#fff;border:1px solid #e2e8f0;border-radius:20px;padding:28px;max-width:420px;width:100%;box-shadow:0 10px 30px rgba(0,0,0,.06)}
    h2{margin:0 0 8px;font-size:20px}
    p{color:#64748b;font-size:13px;margin:0 0 18px}
    input{width:100%;box-sizing:border-box;padding:12px;border:1px solid #cbd5e1;border-radius:12px;margin-bottom:12px;font-size:14px}
    button{width:100%;padding:12px;background:#2563eb;color:#fff;border:none;border-radius:12px;font-weight:700;cursor:pointer;font-size:14px}
    .status{padding:10px 14px;border-radius:12px;font-size:13px;font-weight:700;margin-bottom:16px;background:#f1f5f9}
    .code{margin-top:16px;padding:16px;background:#eff6ff;border:1px dashed #3b82f6;border-radius:12px;text-align:center;font-size:26px;font-weight:900;letter-spacing:4px;color:#1d4ed8;display:none}
  </style>
</head>
<body>
  <div class="card">
    <h2>AspireMint OpenWA Gateway</h2>
    <p>Pair your spare WhatsApp number using an 8-digit pairing code.</p>
    <div id="st" class="status">Status: ${isConnected ? "Connected (+" + connectedPhone + ")" : "Not Paired Yet"}</div>
    <input id="key" type="password" placeholder="Enter your API_KEY" />
    <input id="phone" type="text" placeholder="WhatsApp Number (e.g. 919876543210)" />
    <button onclick="getCode()">Get 8-Digit Pairing Code</button>
    <button onclick="getQR()" style="margin-top:8px;background:#0f172a">Or Show QR Code (Instant Backup)</button>
    <div id="codeBox" class="code"></div>
    <div id="qrBox" style="display:none;margin-top:14px;text-align:center">
      <img id="qrImg" style="border-radius:12px;border:1px solid #cbd5e1;padding:8px;background:#fff" width="210" height="210" />
    </div>
  </div>
  <script>
    async function getCode() {
      const key = document.getElementById('key').value.trim();
      const phone = document.getElementById('phone').value.trim();
      const box = document.getElementById('codeBox');
      document.getElementById('qrBox').style.display = 'none';
      box.style.display = 'block';
      box.textContent = 'Requesting...';
      const r = await fetch('/api/pair', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-api-key': key },
        body: JSON.stringify({ phone })
      });
      const d = await r.json();
      if (d.code) box.textContent = d.code;
      else if (d.alreadyConnected) box.textContent = 'Connected: +' + d.phone;
      else box.textContent = d.message || 'Error';
    }
    async function getQR() {
      const key = document.getElementById('key').value.trim();
      const r = await fetch('/api/status', { headers: { 'x-api-key': key } });
      const d = await r.json();
      const qrBox = document.getElementById('qrBox');
      const box = document.getElementById('codeBox');
      if (d.connected) {
        box.style.display = 'block';
        box.textContent = 'Connected: +' + d.phone;
        qrBox.style.display = 'none';
        return;
      }
      if (d.qr) {
        box.style.display = 'none';
        qrBox.style.display = 'block';
        document.getElementById('qrImg').src = 'https://api.qrserver.com/v1/create-qr-code/?size=220x220&data=' + encodeURIComponent(d.qr);
      } else {
        box.style.display = 'block';
        box.textContent = d.message || 'QR not ready yet — refresh in 3s';
      }
    }
  </script>
</body>
</html>`);
});

async function boot() {
  if (!MONGODB_URI) {
    console.error("MONGODB_URI is required!");
    process.exit(1);
  }
  await mongoose.connect(MONGODB_URI);
  console.log("[OpenWA] MongoDB connected for session persistence");
  await startWhatsApp();
  app.listen(PORT, "0.0.0.0", () => {
    console.log("[OpenWA] Gateway running on port", PORT);
  });
}

boot().catch((err) => {
  console.error("[OpenWA] Fatal boot error:", err);
  process.exit(1);
});
