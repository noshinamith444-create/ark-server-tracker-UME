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

  await checkDestructionWatches(projectId, token, now, byName);

  console.log(
    `[${new Date(now).toISOString()}] Polled ${servers.length} servers, detected ${events.length} events.`
  );
  return nextStates;
}

const MALLUARK_FULL_URL = "https://malluarkv2.arkume-bravo.workers.dev/servers/full";
const MALLUARK_API_KEY = "podapatti";
const DESTRUCT_STATE_DOC = "poller_state/destruction_history";

const STAT_META = {
  destruction: { field: "destruction_24h", label: "structure destruction", title: "💥 Destruction Alert", type: "DESTRUCTION", cumulative: true },
  survivor_kills: { field: "survivor_kills_24h", label: "survivor kills", title: "⚔️ Survivor Kills Alert", type: "STAT_ALERT", cumulative: true },
  creature_kills: { field: "creature_kills_24h", label: "creature kills", title: "🦖 Creature Kills Alert", type: "STAT_ALERT", cumulative: true },
  logins: { field: "logins_24h", label: "logins", title: "🔑 Logins Alert", type: "STAT_ALERT", cumulative: true },
  players: { field: "NumPlayers", label: "players", title: "👥 Player Spike Alert", type: "STAT_ALERT", cumulative: false },
  tames: { field: "tames_current", label: "tames", title: "🦕 Tames Alert", type: "STAT_ALERT", cumulative: false }
};

async function checkDestructionWatches(projectId, token, now, byName) {
  const watchesUrl = `https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/destruction_watches?pageSize=200`;
  const wRes = await fetch(watchesUrl, { headers: { Authorization: `Bearer ${token}` } });
  if (!wRes.ok) return;
  const wData = await wRes.json();
  const docs = wData.documents || [];
  if (docs.length === 0) return;

  const rules = docs
    .map((d) => {
      const f = d.fields || {};
      return {
        id: d.name.split("/").pop(),
        serverName: f.serverName?.stringValue || "",
        statType: f.statType?.stringValue || "destruction",
        threshold: parseInt(f.threshold?.integerValue || "0", 10),
        windowMinutes: parseInt(f.windowMinutes?.integerValue || "60", 10),
        topic: f.topic?.stringValue || ""
      };
    })
    .filter((r) => r.serverName && r.threshold > 0 && r.topic && STAT_META[r.statType]);

  if (rules.length === 0) return;

  // Read previous stat history
  const histUrl = `https://firestore.googleapis.com/v1/projects/${projectId}/databases/(default)/documents/${DESTRUCT_STATE_DOC}`;
  const hRes = await fetch(histUrl, { headers: { Authorization: `Bearer ${token}` } });
  let hist = {};
  if (hRes.ok) {
    const hDoc = await hRes.json();
    const raw = hDoc?.fields?.json?.stringValue;
    if (raw) hist = JSON.parse(raw);
  }
  const samplesMap = hist.samples || {};
  const cooldownMap = hist.cooldowns || {};

  // Group rules by serverName so each watched server is only queried once
  const byServer = new Map();
  for (const r of rules) {
    if (!byServer.has(r.serverName)) byServer.set(r.serverName, []);
    byServer.get(r.serverName).push(r);
  }

  const cutoff24h = now - 24 * 60 * 60 * 1000;

  for (const [serverName, serverRules] of byServer.entries()) {
    try {
      const needsExtended = serverRules.some((r) => r.statType !== "players");
      let parsed = {};
      if (needsExtended) {
        const url = `${MALLUARK_FULL_URL}?names=${encodeURIComponent(serverName)}&api_key=${MALLUARK_API_KEY}`;
        const res = await fetch(url, { headers: { "User-Agent": "ArkServerTracker-GitHubPoller/1.0" } });
        if (res.ok) {
          const body = await res.json();
          parsed = body?.servers?.[0]?.extendedStats?.parsed || {};
        }
      }
      const liveServer = byName.get(serverName);

      // Record one snapshot containing all active stat values for this server
      const snap = { t: now };
      if (typeof parsed.destruction_24h === "number") snap.destruction = parsed.destruction_24h;
      if (typeof parsed.survivor_kills_24h === "number") snap.survivor_kills = parsed.survivor_kills_24h;
      if (typeof parsed.creature_kills_24h === "number") snap.creature_kills = parsed.creature_kills_24h;
      if (typeof parsed.logins_24h === "number") snap.logins = parsed.logins_24h;
      if (typeof parsed.tames_current === "number") snap.tames = parsed.tames_current;
      if (liveServer && typeof liveServer.NumPlayers === "number") snap.players = liveServer.NumPlayers;

      const list = (samplesMap[serverName] || []).filter((p) => p.t >= cutoff24h);
      list.push(snap);
      samplesMap[serverName] = list;

      for (const r of serverRules) {
        const meta = STAT_META[r.statType];
        const curVal = snap[r.statType];
        if (typeof curVal !== "number") continue;

        const lastAlertAt = cooldownMap[r.id] || 0;
        const cooldownMs = Math.max(15, Math.min(r.windowMinutes, 120)) * 60 * 1000;
        if (now - lastAlertAt < cooldownMs) continue;

        let hit = false;
        let amount = 0;

        if (r.windowMinutes >= 1440) {
          amount = curVal;
          hit = curVal >= r.threshold;
        } else {
          const windowStart = now - r.windowMinutes * 60 * 1000;
          const inWin = list.filter((p) => p.t >= windowStart && typeof p[r.statType] === "number");
          if (meta.cumulative) {
            for (let i = 1; i < inWin.length; i++) {
              const diff = inWin[i][r.statType] - inWin[i - 1][r.statType];
              if (diff > 0) amount += diff;
            }
          } else if (inWin.length >= 2) {
            const firstVal = inWin[0][r.statType];
            const diff = curVal - firstVal;
            if (diff > 0) amount = diff;
          }
          hit = amount >= r.threshold;
        }

        if (hit) {
          cooldownMap[r.id] = now;
          const winLabel = r.windowMinutes >= 1440 ? "24h" : r.windowMinutes >= 60 ? `${r.windowMinutes / 60}h` : `${r.windowMinutes}m`;
          const msg = `${meta.title.split(" ")[0]} ${serverName}: +${amount.toLocaleString("en-US")} ${meta.label} in ${winLabel} (current: ${curVal.toLocaleString("en-US")}).`;
          await writeFirestoreEvent(projectId, token, {
            timestamp: now,
            serverName,
            type: meta.type,
            message: msg
          });
          await fetch(`https://fcm.googleapis.com/v1/projects/${projectId}/messages:send`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${token}`,
              "Content-Type": "application/json"
            },
            body: JSON.stringify({
              message: {
                topic: r.topic,
                android: { priority: "high" },
                data: {
                  serverName,
                  type: meta.type,
                  title: `${meta.title}: ${serverName}`,
                  body: msg
                }
              }
            })
          });
        }
      }
    } catch (e) {
      console.error(`Stat watch check failed for ${serverName}:`, e.message);
    }
  }

  await fetch(histUrl, {
    method: "PATCH",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      fields: {
        json: { stringValue: JSON.stringify({ samples: samplesMap, cooldowns: cooldownMap }) },
        updatedAt: { integerValue: String(now) }
      }
    })
  });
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
