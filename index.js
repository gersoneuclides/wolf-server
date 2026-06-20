"use strict";

/**
 * WOLFSTREAM — Cérebro autónomo (versão servidor Node.js, SEM Firebase Functions).
 * Corre em qualquer host Node grátis (Render, Railway, Glitch, etc.).
 * Usa o Firestore (plano gratuito Spark) via service account.
 *
 * Rotas HTTP:
 *   GET  /                -> healthcheck
 *   POST /enqueue  { jobId, comprovativo, operadora?, ..., secret }
 *   POST /claim    { deviceId, secret }
 *   POST /report   { jobId, deviceId, status, erro?, secret }   status = sent|confirmed|nocap|failed|review
 *   POST /reaper   { secret }   -> faz o trabalho do reaper (chamar 1x/min por um cron externo)
 *
 * Variáveis de ambiente (configurar no host):
 *   CLAIM_SECRET          -> palavra-passe (a mesma dos telemóveis)
 *   MOZCHATS_KEY          -> chave do bot mozchats (alertas WhatsApp)
 *   SERVICE_ACCOUNT_JSON  -> conteúdo do ficheiro JSON da service account do Firebase
 *   REAPER_SECRET         -> (opcional) segredo do /reaper; por defeito = CLAIM_SECRET
 *   PORT                  -> (opcional) porta; o host normalmente define isto sozinho
 *
 * Regra de ouro: nunca re-enviar no caso ambíguo (evita envio duplicado).
 */

const express = require("express");
const { initializeApp, cert, applicationDefault } = require("firebase-admin/app");
const { getFirestore, FieldValue, Timestamp } = require("firebase-admin/firestore");

const CLAIM_SECRET = process.env.CLAIM_SECRET || "";
const MOZCHATS_KEY = process.env.MOZCHATS_KEY || "";
const REAPER_SECRET = process.env.REAPER_SECRET || CLAIM_SECRET;
const PORT = process.env.PORT || 8080;

// Canal de alertas no WhatsApp (bot mozchats). Muda se precisares.
const MOZ_URL = "https://mozchats.com/api/external/messages/send";
const MOZ_BOT = "suporte-online";
const MOZ_GROUP = "258841371509-1612040637@g.us";

// ---- credenciais do Firebase ----
let credential;
if (process.env.SERVICE_ACCOUNT_JSON) {
  credential = cert(JSON.parse(process.env.SERVICE_ACCOUNT_JSON));
} else {
  credential = applicationDefault(); // fallback (ex: ambiente Google)
}
initializeApp({ credential });
const db = getFirestore();

const JOBS = "jobs";
const ALERTAS = "alertas";
const LEASE_MS = 2 * 60 * 1000;
const MAX_RETRY = 2;
const STALE_MS = 60 * 1000;

// ---------- helpers ----------
function checkSecret(req, res) {
  const p = req.get("x-claim-secret") || (req.body && req.body.secret);
  if (!p || p !== CLAIM_SECRET) {
    res.status(401).json({ ok: false, erro: "auth" });
    return false;
  }
  return true;
}
const bad = (res, m) => res.status(400).json({ ok: false, erro: m });
const logEntry = (estado, extra) => Object.assign({ estado, ts: Date.now() }, extra || {});

async function pushWhats(text) {
  try {
    await fetch(MOZ_URL, {
      method: "POST",
      headers: { "x-api-key": MOZCHATS_KEY, "Content-Type": "application/json" },
      body: JSON.stringify({ botId: MOZ_BOT, targetType: "group", groupId: MOZ_GROUP, messageText: text }),
    });
  } catch (e) {
    console.error("pushWhats", e);
  }
}

async function alerta(tipo, detalhe) {
  await db.collection(ALERTAS).add({
    tipo, detalhe: detalhe || null, ts: FieldValue.serverTimestamp(), visto: false,
  });
  let msg;
  if (tipo === "todos-sem-capacidade") {
    msg = `🧠⚠️ *Fila WOLFSTREAM*\nNenhum aparelho com capacidade. ${(detalhe && detalhe.quantidade) || ""} pagamento(s) à espera.\nTroca/zera cartões para libertar.`;
  } else if (tipo === "revisao") {
    msg = `🧠🔎 *Revisão necessária*\nEnvio não confirmado${detalhe && detalhe.jobId ? ` (job ${detalhe.jobId})` : (detalhe && detalhe.quantidade ? ` (${detalhe.quantidade} job/s)` : "")}.\nVerifica no histórico do SIM antes de reenviar.`;
  } else {
    msg = `🧠 *Alerta* ${tipo}`;
  }
  await pushWhats(msg);
  console.warn(`ALERTA ${tipo}`, detalhe || {});
}

// ---------- app ----------
const app = express();
app.use(express.json());

app.get("/", (req, res) => res.json({ ok: true, service: "wolfstream-fila" }));

// ---- /enqueue ----
app.post("/enqueue", async (req, res) => {
  try {
    if (!checkSecret(req, res)) return;
    const b = req.body || {};
    const jobId = String(b.jobId || "").trim();
    if (!jobId) return bad(res, "jobId");
    if (!b.comprovativo) return bad(res, "comprovativo");

    const ref = db.collection(JOBS).doc(jobId);
    try {
      await ref.create({
        jobId,
        comprovativo: String(b.comprovativo),
        operadora: b.operadora ? String(b.operadora) : null,
        valor: b.valor != null ? Number(b.valor) : null,
        numeroCliente: b.numeroCliente ? String(b.numeroCliente) : null,
        valorPago: b.valorPago != null ? Number(b.valorPago) : null,
        estado: "pending",
        claimedBy: null,
        leaseUntil: null,
        tentativas: 0,
        alertadoDemora: false,
        criadoEm: FieldValue.serverTimestamp(),
        atualizadoEm: FieldValue.serverTimestamp(),
        historico: [logEntry("pending")],
      });
      return res.status(200).json({ ok: true, jobId, created: true });
    } catch (e) {
      if (e.code === 6) return res.status(200).json({ ok: true, jobId, created: false });
      throw e;
    }
  } catch (e) {
    console.error("enqueue", e);
    res.status(500).json({ ok: false, erro: "interno" });
  }
});

// ---- /claim ----
app.post("/claim", async (req, res) => {
  try {
    if (!checkSecret(req, res)) return;
    const deviceId = String((req.body && req.body.deviceId) || "").trim();
    if (!deviceId) return bad(res, "deviceId");

    const job = await db.runTransaction(async (tx) => {
      const q = db.collection(JOBS)
        .where("estado", "==", "pending")
        .orderBy("criadoEm", "asc")
        .limit(1);
      const snap = await tx.get(q);
      if (snap.empty) return null;
      const d0 = snap.docs[0];
      const now = Date.now();
      tx.update(d0.ref, {
        estado: "claimed",
        claimedBy: deviceId,
        leaseUntil: Timestamp.fromMillis(now + LEASE_MS),
        tentativas: FieldValue.increment(1),
        alertadoDemora: false,
        atualizadoEm: FieldValue.serverTimestamp(),
        historico: FieldValue.arrayUnion(logEntry("claimed", { deviceId })),
      });
      const d = d0.data();
      return {
        jobId: d0.id,
        comprovativo: d.comprovativo,
        operadora: d.operadora,
        valor: d.valor,
        numeroCliente: d.numeroCliente,
        valorPago: d.valorPago,
        tentativas: (d.tentativas || 0) + 1,
      };
    });

    if (!job) return res.status(200).json({ ok: true, hasJob: false, jobId: "" });
    return res.status(200).json(Object.assign({ ok: true, hasJob: true }, job));
  } catch (e) {
    console.error("claim", e);
    res.status(500).json({ ok: false, erro: "interno" });
  }
});

// ---- /report ----
app.post("/report", async (req, res) => {
  try {
    if (!checkSecret(req, res)) return;
    const b = req.body || {};
    const jobId = String(b.jobId || "").trim();
    const deviceId = String(b.deviceId || "").trim();
    const status = String(b.status || "").trim();
    if (!jobId || !deviceId || !status) return bad(res, "campos");
    if (!["sent", "confirmed", "nocap", "failed", "review"].includes(status)) return bad(res, "status");

    const ref = db.collection(JOBS).doc(jobId);
    const out = await db.runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      if (!snap.exists) return { code: 404 };
      const d = snap.data();
      const now = Date.now();

      if (status === "confirmed") {
        tx.update(ref, {
          estado: "confirmed", leaseUntil: null,
          atualizadoEm: FieldValue.serverTimestamp(),
          historico: FieldValue.arrayUnion(logEntry("confirmed", { deviceId })),
        });
        return { code: 200, estado: "confirmed" };
      }
      if (status === "sent") {
        tx.update(ref, {
          estado: "sent", leaseUntil: Timestamp.fromMillis(now + LEASE_MS),
          atualizadoEm: FieldValue.serverTimestamp(),
          historico: FieldValue.arrayUnion(logEntry("sent", { deviceId })),
        });
        return { code: 200, estado: "sent" };
      }
      if (status === "nocap") {
        tx.update(ref, {
          estado: "pending", claimedBy: null, leaseUntil: null,
          tentativas: FieldValue.increment(-1),
          atualizadoEm: FieldValue.serverTimestamp(),
          historico: FieldValue.arrayUnion(logEntry("nocap", { deviceId })),
        });
        return { code: 200, estado: "pending" };
      }
      if (status === "review") {
        tx.update(ref, {
          estado: "review", leaseUntil: null,
          atualizadoEm: FieldValue.serverTimestamp(),
          historico: FieldValue.arrayUnion(logEntry("review", { deviceId, motivo: b.erro || "sem-confirmacao" })),
        });
        return { code: 200, estado: "review", alerta: "revisao" };
      }
      // failed
      const tentativas = d.tentativas || 0;
      if (tentativas >= MAX_RETRY) {
        tx.update(ref, {
          estado: "review", claimedBy: null, leaseUntil: null,
          atualizadoEm: FieldValue.serverTimestamp(),
          historico: FieldValue.arrayUnion(logEntry("review", { deviceId, motivo: "max-retry", erro: b.erro || null })),
        });
        return { code: 200, estado: "review", alerta: "revisao" };
      }
      tx.update(ref, {
        estado: "pending", claimedBy: null, leaseUntil: null,
        atualizadoEm: FieldValue.serverTimestamp(),
        historico: FieldValue.arrayUnion(logEntry("requeue", { deviceId, erro: b.erro || null })),
      });
      return { code: 200, estado: "pending" };
    });

    if (out.alerta) await alerta(out.alerta, { jobId, deviceId });
    res.status(out.code).json({ ok: out.code === 200, estado: out.estado || null });
  } catch (e) {
    console.error("report", e);
    res.status(500).json({ ok: false, erro: "interno" });
  }
});

// ---- /reaper (chamar 1x/min por um cron externo: cron-job.org) ----
app.post("/reaper", async (req, res) => {
  try {
    const p = req.get("x-claim-secret") || (req.body && req.body.secret) || req.query.secret;
    if (!p || p !== REAPER_SECRET) return res.status(401).json({ ok: false, erro: "auth" });

    const q = db.collection(JOBS)
      .where("leaseUntil", "<", Timestamp.now())
      .orderBy("leaseUntil", "asc")
      .limit(50);
    const snap = await q.get();
    if (!snap.empty) {
      const batch = db.batch();
      let revisoes = 0;
      snap.docs.forEach((doc) => {
        const d = doc.data();
        if (d.estado === "sent") {
          batch.update(doc.ref, {
            estado: "review", leaseUntil: null,
            atualizadoEm: FieldValue.serverTimestamp(),
            historico: FieldValue.arrayUnion(logEntry("review", { motivo: "lease-sent" })),
          });
          revisoes++;
        } else {
          batch.update(doc.ref, {
            estado: "pending", claimedBy: null, leaseUntil: null,
            atualizadoEm: FieldValue.serverTimestamp(),
            historico: FieldValue.arrayUnion(logEntry("requeue", { motivo: "lease-claimed" })),
          });
        }
      });
      await batch.commit();
      if (revisoes > 0) await alerta("revisao", { quantidade: revisoes, motivo: "lease-sent" });
      console.info(`reaper: ${snap.size} job(s), ${revisoes} p/ revisão`);
    }

    const stale = await db.collection(JOBS)
      .where("estado", "==", "pending")
      .where("criadoEm", "<", Timestamp.fromMillis(Date.now() - STALE_MS))
      .orderBy("criadoEm", "asc")
      .limit(50)
      .get();
    const porAvisar = stale.docs.filter((x) => !x.data().alertadoDemora);
    if (porAvisar.length > 0) {
      const batch = db.batch();
      porAvisar.forEach((x) => batch.update(x.ref, { alertadoDemora: true }));
      await batch.commit();
      await alerta("todos-sem-capacidade", { quantidade: porAvisar.length });
    }

    res.json({ ok: true });
  } catch (e) {
    console.error("reaper", e);
    res.status(500).json({ ok: false, erro: "interno" });
  }
});

app.listen(PORT, () => console.log(`WOLFSTREAM a ouvir na porta ${PORT}`));
