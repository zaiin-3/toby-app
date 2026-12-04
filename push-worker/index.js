// Push worker: listens to Firestore and sends FCM push notifications
// to the partner whenever a chat message, photo, note or "thinking of you" ping is created.
//
// Runs as a Render *free web service*: it serves GET / and GET /health on $PORT so an
// uptime pinger (UptimeRobot / cron-job.org) can hit it every 5 minutes and stop Render
// from spinning it down after 15 minutes of no traffic.
//
// Env vars:
//   PORT                      - set automatically by Render (default 10000 locally)
//   FIREBASE_SERVICE_ACCOUNT  - full JSON of a Firebase service account key (required)
//   CATCHUP_MINUTES           - on start, also notify for items created this many minutes
//                               before the last checkpoint/start (default 10)

const http = require("node:http");
const { initializeApp, cert } = require("firebase-admin/app");
const { getFirestore, FieldValue, Timestamp } = require("firebase-admin/firestore");
const { getMessaging } = require("firebase-admin/messaging");

const raw = process.env.FIREBASE_SERVICE_ACCOUNT;
if (!raw) {
  console.error("FIREBASE_SERVICE_ACCOUNT env var is missing");
  process.exit(1);
}
const serviceAccount = JSON.parse(raw);
initializeApp({ credential: cert(serviceAccount) });

const db = getFirestore();
const messaging = getMessaging();
const CATCHUP_MS = Number(process.env.CATCHUP_MINUTES || 10) * 60 * 1000;
const checkpointRef = db.doc("_system/pushWorker");

// What to send for each room subcollection
const SOURCES = {
  messages: (d) => ({
    senderUid: d.senderUid,
    title: "{sender}",
    body: d.image ? "Sent a photo 📷" : (d.text || "Sent a message"),
    tab: "chat"
  }),
  memories: (d) => ({
    senderUid: d.uploadedBy,
    title: "{sender} added a photo",
    body: d.caption || "Shared Gallery",
    tab: "memories"
  }),
  posts: (d) => ({
    senderUid: d.authorUid,
    title: "{sender} left a note",
    body: d.content || "Shared Notes",
    tab: "feed"
  }),
  pings: (d) => ({
    senderUid: d.senderUid,
    title: "{sender}",
    body: "Thinking of you ♡",
    tab: "home"
  })
};

const seen = new Set(); // doc paths already handled in this process
const roomListeners = new Map(); // code -> [unsubscribe]

async function notifyPartner({ code, senderUid, title, body, tab }) {
  if (!code || !senderUid) return;

  const roomSnap = await db.doc(`rooms/${code}`).get();
  if (!roomSnap.exists) return;

  const memberUids = roomSnap.data().memberUids || [];
  const partnerUid = memberUids.find((uid) => uid !== senderUid);
  if (!partnerUid) return;

  const [senderSnap, partnerSnap] = await Promise.all([
    db.doc(`rooms/${code}/members/${senderUid}`).get(),
    db.doc(`rooms/${code}/members/${partnerUid}`).get()
  ]);
  if (!partnerSnap.exists) return;

  const tokens = partnerSnap.data().fcmTokens || [];
  if (!Array.isArray(tokens) || tokens.length === 0) return;

  const senderName = (senderSnap.exists && senderSnap.data().name) || "Partner";
  const response = await messaging.sendEachForMulticast({
    tokens,
    notification: {
      title: title.replace("{sender}", senderName),
      body: String(body).slice(0, 200)
    },
    data: { tab: tab || "home" },
    android: {
      priority: "high",
      notification: { channelId: "lereio_default", sound: "default" }
    }
  });

  const invalid = [];
  response.responses.forEach((res, i) => {
    const c = res.error?.code || "";
    if (!res.success && (c === "messaging/registration-token-not-registered" || c === "messaging/invalid-registration-token")) {
      invalid.push(tokens[i]);
    }
  });
  if (invalid.length) {
    await partnerSnap.ref.update({ fcmTokens: FieldValue.arrayRemove(...invalid) });
  }
  lastNotifyAt = new Date().toISOString();
  console.log(`[${code}] ${tab}: sent ${response.successCount}/${tokens.length}`);
}

function watchRoom(code, since) {
  if (roomListeners.has(code)) return;
  const unsubs = Object.entries(SOURCES).map(([sub, build]) =>
    db.collection(`rooms/${code}/${sub}`)
      .where("createdAt", ">", since)
      .onSnapshot((snap) => {
        snap.docChanges().forEach((change) => {
          if (change.type !== "added") return;
          const path = change.doc.ref.path;
          if (seen.has(path)) return;
          seen.add(path);
          notifyPartner({ code, ...build(change.doc.data()) })
            .catch((err) => console.error(`notify failed for ${path}`, err));
        });
      }, (err) => console.error(`listener error rooms/${code}/${sub}`, err))
  );
  roomListeners.set(code, unsubs);
  console.log(`Watching room ${code}`);
}

function unwatchRoom(code) {
  (roomListeners.get(code) || []).forEach((u) => u());
  roomListeners.delete(code);
}

const startedAt = new Date();
let lastNotifyAt = null;

function startHealthServer() {
  const port = Number(process.env.PORT || 10000);
  http.createServer((req, res) => {
    if (req.method !== "GET" && req.method !== "HEAD") {
      res.writeHead(405).end();
      return;
    }
    const body = JSON.stringify({
      ok: true,
      rooms: roomListeners.size,
      uptimeSeconds: Math.round((Date.now() - startedAt) / 1000),
      lastNotifyAt
    });
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(req.method === "HEAD" ? undefined : body);
  }).listen(port, () => console.log(`Health server listening on port ${port}`));
}

async function main() {
  startHealthServer();

  const cp = await checkpointRef.get();
  const lastSeen = cp.exists && cp.data().lastAlive?.toMillis ? cp.data().lastAlive.toMillis() : Date.now();
  // Catch up on anything created while the worker was down (bounded), but never earlier than CATCHUP window.
  const since = Timestamp.fromMillis(Math.max(lastSeen, Date.now() - CATCHUP_MS) - 5000);
  console.log(`Push worker starting; notifying items created after ${since.toDate().toISOString()}`);

  db.collection("rooms").onSnapshot((snap) => {
    snap.docChanges().forEach((change) => {
      if (change.type === "removed") unwatchRoom(change.doc.id);
      else watchRoom(change.doc.id, since);
    });
  }, (err) => {
    console.error("rooms listener error", err);
    process.exit(1); // let Render restart us
  });

  const heartbeat = () => checkpointRef.set({ lastAlive: FieldValue.serverTimestamp() }, { merge: true })
    .catch((err) => console.error("heartbeat failed", err));
  heartbeat();
  setInterval(heartbeat, 60 * 1000);
}

process.on("SIGTERM", () => {
  console.log("Shutting down");
  roomListeners.forEach((_, code) => unwatchRoom(code));
  process.exit(0);
});

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
