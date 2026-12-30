const { Pool } = require("pg");

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});

const GRAPH_VERSION = process.env.META_GRAPH_VERSION || "v21.0";
const GRAPH_BASE = `https://graph.facebook.com/${GRAPH_VERSION}`;

// Mesma regra usada pelo publisher local (scripts/ig-publisher.js):
// slug -> "META_ACCESS_TOKEN_<SLUG>" (maiúsculas, hífens/espaços/outros -> underscore)
function getToken(slug) {
  const key = `META_ACCESS_TOKEN_${String(slug).toUpperCase().replace(/[^A-Z0-9]/g, "_")}`;
  return process.env[key] || process.env.META_ACCESS_TOKEN;
}

function isVideoFile(p) {
  return /\.(mp4|mov)(\?|$)/i.test(String(p || ""));
}

// REEL é sempre vídeo; STORY é vídeo se a mídia for .mp4
function isVideoRow(row) {
  if (row.tipo === "REEL") return true;
  if (row.tipo === "STORY") {
    const urls = Array.isArray(row.urls_publicas) ? row.urls_publicas : [];
    return isVideoFile(urls[0]);
  }
  return false;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function graphRequest(path, params) {
  const res = await fetch(`${GRAPH_BASE}/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams(params).toString(),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.error) {
    const msg = data.error ? `${data.error.message} (code ${data.error.code})` : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data;
}

async function getContainerStatus(containerId, token) {
  const url = `${GRAPH_BASE}/${containerId}?fields=status_code&access_token=${encodeURIComponent(token)}`;
  const res = await fetch(url);
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.error) {
    const msg = data.error ? `${data.error.message} (code ${data.error.code})` : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data.status_code;
}

async function waitForContainer(containerId, token, attempts = 15, delayMs = 3000) {
  for (let i = 0; i < attempts; i++) {
    const status = await getContainerStatus(containerId, token);
    if (status === "FINISHED" || status === "PUBLISHED") return;
    if (status === "ERROR" || status === "EXPIRED") {
      throw new Error(`Container ${containerId} falhou com status ${status}`);
    }
    await sleep(delayMs);
  }
  throw new Error(`Timeout aguardando container ${containerId} ficar pronto`);
}

async function publishContainer(igUser, containerId, token) {
  const published = await graphRequest(`${igUser}/media_publish`, {
    creation_id: containerId,
    access_token: token,
  });
  return published.id;
}

// Cria o container conforme o tipo. Retorna o container id (pai, no caso de carrossel).
async function createContainer(row, token, caption) {
  const urls = Array.isArray(row.urls_publicas) ? row.urls_publicas : [];
  if (urls.length === 0) throw new Error("urls_publicas vazio");
  const igUser = row.ig_user_id;

  if (row.tipo === "IMAGE") {
    const c = await graphRequest(`${igUser}/media`, {
      image_url: urls[0],
      caption,
      access_token: token,
    });
    return c.id;
  }

  if (row.tipo === "CAROUSEL") {
    const childIds = [];
    for (const url of urls) {
      const child = await graphRequest(`${igUser}/media`, {
        image_url: url,
        is_carousel_item: "true",
        access_token: token,
      });
      await waitForContainer(child.id, token);
      childIds.push(child.id);
    }
    const parent = await graphRequest(`${igUser}/media`, {
      media_type: "CAROUSEL",
      children: childIds.join(","),
      caption,
      access_token: token,
    });
    return parent.id;
  }

  if (row.tipo === "STORY") {
    const params = { media_type: "STORIES", access_token: token };
    if (isVideoFile(urls[0])) params.video_url = urls[0];
    else params.image_url = urls[0];
    // Stories não usam caption
    const c = await graphRequest(`${igUser}/media`, params);
    return c.id;
  }

  if (row.tipo === "REEL") {
    if (!isVideoFile(urls[0])) throw new Error("REEL exige video_url .mp4");
    const params = {
      media_type: "REELS",
      video_url: urls[0],
      caption,
      share_to_feed: "true",
      access_token: token,
    };
    if (row.capa_url) params.cover_url = row.capa_url;
    const c = await graphRequest(`${igUser}/media`, params);
    return c.id;
  }

  throw new Error(`Tipo não suportado: ${row.tipo}`);
}

async function markPublished(id, mediaId) {
  await pool.query(
    `UPDATE ig_scheduled_posts
     SET status = 'PUBLISHED', media_id = $2, published_at = NOW(), error_message = NULL
     WHERE id = $1`,
    [id, mediaId]
  );
}

async function markFailed(id, message) {
  await pool.query(
    `UPDATE ig_scheduled_posts SET status = 'FAILED', error_message = $2 WHERE id = $1`,
    [id, String(message || "erro desconhecido").slice(0, 1000)]
  );
}

// Checagem curta para containers de vídeo: 2 tentativas com 5s de intervalo.
// Retorna 'PUBLISHED' | 'FAILED' | 'PROCESSING'.
async function quickCheckVideo(row, token, containerId) {
  let lastStatus = null;
  for (let attempt = 0; attempt < 2; attempt++) {
    lastStatus = await getContainerStatus(containerId, token);
    if (lastStatus === "FINISHED" || lastStatus === "PUBLISHED") {
      const mediaId = await publishContainer(row.ig_user_id, containerId, token);
      await markPublished(row.id, mediaId);
      return { status: "PUBLISHED", media_id: mediaId };
    }
    if (lastStatus === "ERROR" || lastStatus === "EXPIRED") {
      const msg = `Container ${containerId} falhou com status ${lastStatus}`;
      await markFailed(row.id, msg);
      return { status: "FAILED", error: msg };
    }
    if (attempt === 0) await sleep(5000);
  }
  // Ainda IN_PROGRESS: segue PROCESSING e o próximo cron termina o trabalho
  return { status: "PROCESSING", meta_container_id: containerId, container_status: lastStatus };
}

// Processa um item que já estava em PROCESSING (container de vídeo criado no disparo anterior).
async function resumeProcessing(row) {
  const token = getToken(row.slug);
  if (!token) throw new Error(`Token da Meta não configurado para o slug "${row.slug}"`);
  const containerId = row.meta_container_id;

  let status;
  try {
    status = await getContainerStatus(containerId, token);
  } catch (err) {
    // Falha transitória de rede/API: mantém PROCESSING para o próximo cron
    return { id: row.id, post_id: row.post_id, status: "PROCESSING", error: err.message };
  }

  if (status === "FINISHED" || status === "PUBLISHED") {
    const mediaId = await publishContainer(row.ig_user_id, containerId, token);
    await markPublished(row.id, mediaId);
    return { id: row.id, post_id: row.post_id, status: "PUBLISHED", media_id: mediaId };
  }
  if (status === "ERROR" || status === "EXPIRED") {
    const msg = `Container ${containerId} falhou com status ${status}`;
    await markFailed(row.id, msg);
    return { id: row.id, post_id: row.post_id, status: "FAILED", error: msg };
  }
  return { id: row.id, post_id: row.post_id, status: "PROCESSING", container_status: status };
}

// Processa um item recém-pegado (status SCHEDULED -> PROCESSING já aplicado no banco).
async function processScheduledRow(row) {
  const token = getToken(row.slug);
  if (!token) throw new Error(`Token da Meta não configurado para o slug "${row.slug}"`);
  const caption = row.legenda || "";

  try {
    if (isVideoRow(row)) {
      // Vídeo (REEL ou STORY .mp4): cria container, salva meta_container_id,
      // checa 2x com 5s e, se ainda IN_PROGRESS, deixa em PROCESSING para o próximo cron.
      const containerId = await createContainer(row, token, caption);
      await pool.query(
        `UPDATE ig_scheduled_posts SET meta_container_id = $2, status = 'PROCESSING' WHERE id = $1`,
        [row.id, containerId]
      );
      const result = await quickCheckVideo(row, token, containerId);
      return { id: row.id, post_id: row.post_id, ...result };
    }

    // Imagem (IMAGE, CAROUSEL, STORY imagem): espera o container e publica na hora
    const containerId = await createContainer(row, token, caption);
    await pool.query(
      `UPDATE ig_scheduled_posts SET meta_container_id = $2 WHERE id = $1`,
      [row.id, containerId]
    );
    await waitForContainer(containerId, token);
    const mediaId = await publishContainer(row.ig_user_id, containerId, token);
    await markPublished(row.id, mediaId);
    return { id: row.id, post_id: row.post_id, status: "PUBLISHED", media_id: mediaId };
  } catch (err) {
    const message = String(err.message || err).slice(0, 1000);
    await markFailed(row.id, message).catch(() => {});
    return { id: row.id, post_id: row.post_id, status: "FAILED", error: message };
  }
}

module.exports = async function handler(req, res) {
  const secret = process.env.CRON_SECRET;
  const auth = req.headers.authorization || "";
  if (!secret || auth !== `Bearer ${secret}`) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  let processingRows = [];
  let scheduledRows = [];
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    // 1) Primeiro os itens em PROCESSING (containers de vídeo criados em disparos anteriores)
    const proc = await client.query(
      `SELECT * FROM ig_scheduled_posts
       WHERE status = 'PROCESSING' AND meta_container_id IS NOT NULL
       ORDER BY id ASC
       LIMIT 2
       FOR UPDATE SKIP LOCKED`
    );
    processingRows = proc.rows;

    // 2) Completa as vagas (máximo 2 no total) com itens SCHEDULED já vencidos
    const remaining = 2 - processingRows.length;
    if (remaining > 0) {
      const sched = await client.query(
        `SELECT * FROM ig_scheduled_posts
         WHERE status = 'SCHEDULED' AND scheduled_at <= NOW()
         ORDER BY scheduled_at ASC
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        [remaining]
      );
      scheduledRows = sched.rows;
      if (scheduledRows.length > 0) {
        const ids = scheduledRows.map((r) => r.id);
        await client.query(
          `UPDATE ig_scheduled_posts SET status = 'PROCESSING' WHERE id = ANY($1::int[])`,
          [ids]
        );
      }
    }

    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    client.release();
    return res.status(500).json({ error: err.message });
  }
  client.release();

  const results = [];
  for (const row of processingRows) {
    try {
      results.push(await resumeProcessing(row));
    } catch (err) {
      results.push({ id: row.id, post_id: row.post_id, status: "PROCESSING", error: err.message });
    }
  }
  for (const row of scheduledRows) {
    results.push(await processScheduledRow(row));
  }

  return res.status(200).json({ processed: results.length, results });
};
