/**
 * CLEAN + SAFE server.js
 * ----------------------------------------
 * Supports:
 *  - Agent creates session
 *  - Client joins session
 *  - Agent & Client stream microphone audio → Deepgram → real-time transcript
 *  - JSON messages + Binary (audio) separated safely
 */

const WebSocket = require("ws");
const { v4: uuidv4 } = require("uuid");

// -----------------------------
// CONFIG
// -----------------------------
const PORT = 8080;
const DEEPGRAM_KEY = "339f96c8700acbbadc3b318187a51a2107709997";

if (!DEEPGRAM_KEY) {
  console.error("❌ Missing DEEPGRAM_API_KEY");
  process.exit(1);
}

// -----------------------------
// STORAGE
// sessions = {
//   sessionId: {
//     agent: WebSocket,
//     client: WebSocket,
//     dgAgent: WebSocket,     // Deepgram socket for agent audio
//     dgClient: WebSocket     // Deepgram socket for client audio
//   }
// }
// -----------------------------
const sessions = {};

const wss = new WebSocket.Server({ port: PORT });
console.log(`🚀 Server running on ws://localhost:${PORT}`);

// -----------------------------
// Helper: Log
// -----------------------------
function log(...args) {
  console.log("\x1b[36m%s\x1b[0m", "[SERVER]", ...args);
}

// -----------------------------
// Create Deepgram Streaming Socket
// -----------------------------
function createDeepgramSocket(sessionId, role) {
  const url =
    "wss://api.deepgram.com/v1/listen?punctuate=true&interim_results=true&language=en&model=nova-3";

  const dg = new WebSocket(url, {
    headers: { Authorization: `Token ${DEEPGRAM_KEY}` },
  });

  dg.on("open", () => log(`🔊 Deepgram connected (${sessionId} / ${role})`));

  dg.on("error", (err) =>
    console.error(`❌ Deepgram ${sessionId}/${role} error:`, err.message)
  );

  dg.on("close", () => log(`🔇 Deepgram closed (${sessionId} / ${role}) ${new Date().toLocaleTimeString()}`));

  // Deepgram → Transcript → Agent+Client
  dg.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw);
    } catch {
      return; // ignore ping/pong or invalid frames
    }

    const session = sessions[sessionId];
    if (!session) return;

    const alternatives = data.channel?.alternatives?.[0];
    if (!alternatives) return;

    const transcript = alternatives.transcript || "";
    const isFinal = data.is_final || data.results?.is_final || false;

    if (!transcript) return;

    const payload = JSON.stringify({
      type: "transcript",
      from: role,
      text: transcript,
      isFinal,
    });

    // Send to both sides
    if (session.agent?.readyState === WebSocket.OPEN)
      session.agent.send(payload);

    if (session.client?.readyState === WebSocket.OPEN)
      session.client.send(payload);
  });

  return dg;
}

// -----------------------------
// Handle JSON Control Messages
// -----------------------------
function handleJson(ws, msg) {
  const type = msg.type;

  // -----------------------------
  // Agent: Create Session
  // -----------------------------
  if (type === "create-session") {
    const sessionId = uuidv4().split("-")[0];

    sessions[sessionId] = {
      agent: ws,
      client: null,
      dgAgent: null,
      dgClient: null,
    };

    ws.role = "agent";
    ws.sessionId = sessionId;

    ws.send(
      JSON.stringify({
        type: "session-created",
        sessionId,
      })
    );

    log(`🆕 Session Created: ${sessionId}`);
    return;
  }

  // -----------------------------
  // Client: Join Session
  // -----------------------------
  if (type === "join-session") {
    const session = sessions[msg.sessionId];
    if (!session) {
      ws.send(JSON.stringify({ type: "error", message: "Invalid sessionId" }));
      return;
    }

    session.client = ws;
    ws.role = "client";
    ws.sessionId = msg.sessionId;

    ws.send(
      JSON.stringify({
        type: "joined-success",
        sessionId: msg.sessionId,
      })
    );

    if (session.agent?.readyState === WebSocket.OPEN) {
      session.agent.send(
        JSON.stringify({
          type: "client-joined",
          sessionId: msg.sessionId,
        })
      );
    }

    log(`👤 Client joined ${msg.sessionId}`);
    return;
  }

  // -----------------------------
  // Start Streaming (Agent/Client)
  // -----------------------------
  if (type === "start-stream") {
    const session = sessions[msg.sessionId];
    if (!session) return;

    if (ws.role === "agent" && !session.dgAgent) {
      session.dgAgent = createDeepgramSocket(msg.sessionId, "agent");
      ws.send(JSON.stringify({ type: "stream-started", role: "agent" }));
    }

    if (ws.role === "client" && !session.dgClient) {
      session.dgClient = createDeepgramSocket(msg.sessionId, "client");
      ws.send(JSON.stringify({ type: "stream-started", role: "client" }));
    }

    log(`🎙 Stream started (${ws.role})`);
    return;
  }

  // -----------------------------
  // Stop Streaming
  // -----------------------------
  if (type === "stop-stream") {
    const session = sessions[msg.sessionId];
    if (!session) return;

    if (ws.role === "agent" && session.dgAgent) {
      session.dgAgent.close();
      session.dgAgent = null;
    }

    if (ws.role === "client" && session.dgClient) {
      session.dgClient.close();
      session.dgClient = null;
    }

    ws.send(JSON.stringify({ type: "stream-stopped" }));
    log(`⛔ Stream stopped (${ws.role})`);
    return;
  }

  // -----------------------------
  // Text-only Transcript (optional)
  // -----------------------------
  if (type === "transcript") {
    const session = sessions[msg.sessionId];
    if (!session) return;

    const payload = JSON.stringify({
      type: "transcript",
      from: ws.role,
      text: msg.text,
      isFinal: true,
    });

    if (ws.role === "agent" && session.client) session.client.send(payload);

    if (ws.role === "client" && session.agent) session.agent.send(payload);

    return;
  }
}

// -----------------------------
// Handle Binary Audio Chunks
// -----------------------------
function handleAudio(ws, raw) {
  const sessionId = ws.sessionId;
  if (!sessionId) return;

  const session = sessions[sessionId];
  if (!session) return;

  const dg = ws.role === "agent" ? session.dgAgent : session.dgClient;

  // if (!dg || dg.readyState !== WebSocket.OPEN) return;

  dg.send(raw, { binary: true });
}

// -----------------------------
// On WebSocket Connection
// -----------------------------
wss.on("connection", (ws) => {
  log("🔗 Client connected");

  ws.on("message", (raw) => {
    if (raw instanceof Buffer) {
      // it could STILL be JSON text encoded as UTF-8
      const text = raw.toString("utf8");

      let msg;
      try {
        msg = JSON.parse(text);
        return handleJson(ws, msg); // JSON parsed successfully
      } catch {
        // it's real audio
        return handleAudio(ws, raw);
      }
    }
  });

  ws.on("close", () => {
    const sessionId = ws.sessionId;
    if (!sessionId) return;

    const session = sessions[sessionId];
    if (!session) return;

    if (ws.role === "agent") {
      session.dgAgent?.close();
      session.dgClient?.close();
      delete sessions[sessionId];
      log(`❌ Agent disconnected, session closed ${sessionId}`);
    }

    if (ws.role === "client") {
      session.dgClient?.close();
      session.client = null;

      if (session.agent?.readyState === WebSocket.OPEN) {
        session.agent.send(JSON.stringify({ type: "client-disconnected" }));
      }

      log(`🚶 Client disconnected from session ${sessionId}`);
    }
  });

  ws.on("error", (err) => {
    console.error("❌ WS Error:", err.message);
  });
});
