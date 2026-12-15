/**
 * GitHub Actions ARK Server Poller (zero external npm dependencies)
 * - Polls https://servers.arkbravo.workers.dev/
 * - Reads & updates state in Firestore: poller_state/last_states
 * - Writes OFFLINE, ONLINE, RESTART, ROLLBACK events to Firestore: server_events
 * - Sends instant FCM topic push notifications: /topics/server_<Name>
 *
 * Env:
 *   FIREBASE_SERVICE_ACCOUNT -> full JSON string of Firebase Service Account key
 *   POLL_ITERATIONS          -> optional (default 4, spaced 60s apart inside 5-min cron)
 */

import crypto from "node:crypto";

const FEED_URL = "https://servers.arkbravo.workers.dev/";
const STATE_DOC_PATH = "poller_state/last_states";

function isQaOrTest(s) {
  const cluster = (s.ClusterId || "").toUpperCase();
  const name = (s.Name || "").toUpperCase();
  return cluster.startsWith("QA") || name.startsWith("QA-") || name.startsWith("FL-");
}

function extractVersion(sessionName) {
  const m = (sessionName || "").match(/\(v([^)]+)\)/);
  return m ? `v${m[1]}` : "";
}

function topicForServer(name) {
  return "server_" + name.replace(/[^a-zA-Z0-9-_.~%]/g, "_");
}

function base64Url(input) {
  const buf = typeof input === "string" ? Buffer.from(input, "utf8") : input;
  return buf.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function getAccessToken(sa) {
  const now = Math.floor(Date.now() / 1000);
  const header = base64Url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const claim = base64Url(
    JSON.stringify({
      iss: sa.client_email,
      scope:
        "https://www.googleapis.com/auth/datastore https://www.googleapis.com/auth/firebase.messaging",
      aud: "https://oauth2.googleapis.com/token",
      exp: now + 3600,
      iat: now
    })
  );

  const unsigned = `${header}.${claim}`;
  const signer = crypto.createSign("RSA-SHA256");
  signer.update(unsigned);
  const signature = base64Url(signer.sign(sa.private_key));
  const jwt = `${unsigned}.${signature}`;

  const res = await fetch("https://oauth2.googleapis.com/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion=${jwt}`
  });
  if (!res.ok) {
    throw new Error(`OAuth token error ${res.status}: ${await res.text()}`);
  }
  const data = await res.json();
  return data.access_token;
}

async function readPrevStates(projectId, token) {
  const url = `https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/${STATE_DOC_PATH}`;
  const res = await fetch(url, {
    headers: { Authorization: `Bearer ${token}` }
  });
  if (res.status === 404) return {};
  if (!res.ok) throw new Error(`Firestore read error ${res.status}: ${await res.text()}`);
  const doc = await res.json();
  const raw = doc?.fields?.json?.stringValue;
  return raw ? JSON.parse(raw) : {};
}

async function writeNextStates(projectId, token, states) {
  const url = `https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/${STATE_DOC_PATH}`;
  const res = await fetch(url, {
    method: "PATCH",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      fields: {
        json: { stringValue: JSON.stringify(states) },
        updatedAt: { integerValue: String(Date.now()) }
      }
    })
  });
  if (!res.ok) throw new Error(`Firestore state write error ${res.status}: ${await res.text()}`);
}

async function writeFirestoreEvent(projectId, token, ev) {
  const url = `https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/server_events`;
  const res = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      fields: {
        timestamp: { integerValue: String(ev.timestamp) },
        serverName: { stringValue: ev.serverName },
        type: { stringValue: ev.type },
        message: { stringValue: ev.message }
      }
    })
  });
  if (!res.ok) {
    console.error(`Firestore event write failed (${res.status}):`, await res.text());
  }
}

async function sendFcmTopicAlert(projectId, token, ev) {
  const url = `https://fcm.googleapis.com/v1/projects/${projectId}/messages:send`;
  const titleMap = {
    OFFLINE: `Server Offline: ${ev.serverName}`,
    ONLINE: `Server Back Online: ${ev.serverName}`,
    ROLLBACK: `Rollback Detected: ${ev.serverName}`,
    RESTART: `Server Restart: ${ev.serverName}`
  };
  const title = titleMap[ev.type] || `Server Alert: ${ev.serverName}`;

  const res = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      message: {
        topic: topicForServer(ev.serverName),
        android: { priority: "high" },
        data: {
          serverName: ev.serverName,
          type: ev.type,
          title,
          body: ev.message
        }
      }
    })
  });
  if (!res.ok) {
    console.error(`FCM send failed (${res.status}):`, await res.text());
  }
}

async function pollOnce(projectId, token, prevStates) {
  const res = await fetch(FEED_URL, {
    headers: { "User-Agent": "ArkServerTracker-GitHubPoller/1.0" }
  });
  if (!res.ok) throw new Error(`Feed HTTP ${res.status}`);
  const data = await res.json();
  const servers = (data.servers || []).filter((s) => !isQaOrTest(s));
  const now = Date.now();

  const nextStates = {};
  const byName = new Map();
  const events = [];

  for (const s of servers) {
    byName.set(s.Name, s);
    const day = parseInt(s.DayTime || "0", 10) || 0;
    const players = s.NumPlayers || 0;
    const version = extractVersion(s.SessionName || "");
    const prev = prevStates[s.Name];

    if (prev) {
      if (!prev.online) {
        events.push({
          timestamp: now,
          serverName: s.Name,
          type: "ONLINE",
          message: `${s.Name} is back online (${players}/${s.MaxPlayers}, Day ${day}).`
        });
      }
      if (day > 0 && prev.day > 0 && day < prev.day) {
        const diff = prev.day - day;
        events.push({
          timestamp: now,
          serverName: s.Name,
          type: "ROLLBACK",
          message: `Possible rollback on ${s.Name}: Day went back from ${prev.day} to ${day} (-${diff} day${diff === 1 ? "" : "s"}).`
        });
      } else if (prev.version && version && prev.version !== version) {
        events.push({
          timestamp: now,
          serverName: s.Name,
          type: "RESTART",
          message: `${s.Name} restarted/updated (${prev.version} → ${version}).`
        });
      } else if (prev.online && prev.players >= 3 && players === 0) {
        events.push({
          timestamp: now,
          serverName: s.Name,
          type: "RESTART",
          message: `Possible restart on ${s.Name}: players dropped from ${prev.players} to 0.`
        });
      }
    }

    nextStates[s.Name] = { online: true, day, players, version, lastSeenAt: now };
  }

  for (const [name, prev] of Object.entries(prevStates)) {
    if (!byName.has(name)) {
      if (prev.online) {
        events.push({
          timestamp: now,
          serverName: name,
          type: "OFFLINE",
          message: `${name} disappeared from the live server list (offline or restarting).`
        });
      }
      nextStates[name] = { ...prev, online: false, lastSeenAt: now };
    }
  }

  await writeNextStates(projectId, token, nextStates);

  for (const ev of events) {
    await writeFirestoreEvent(projectId, token, ev);
    await sendFcmTopicAlert(projectId, token, ev);
  }

  console.log(
    `[${new Date(now).toISOString()}] Polled ${servers.length} servers, detected ${events.length} events.`
  );
  return nextStates;
}

async function main() {
  const rawSa = process.env.FIREBASE_SERVICE_ACCOUNT;
  if (!rawSa) {
    throw new Error("Missing FIREBASE_SERVICE_ACCOUNT environment variable.");
  }
  const sa = JSON.parse(rawSa);
  const projectId = sa.project_id || "ark-server-update";
  const token = await getAccessToken(sa);

  const iterations = Math.max(1, parseInt(process.env.POLL_ITERATIONS || "4", 10));
  let states = await readPrevStates(projectId, token);

  for (let i = 0; i < iterations; i++) {
    states = await pollOnce(projectId, token, states);
    if (i < iterations - 1) {
      await new Promise((r) => setTimeout(r, 60_000));
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
          
