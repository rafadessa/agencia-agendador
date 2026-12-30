const { Pool } = require("pg");

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});

const GRAPH_VERSION = process.env.META_GRAPH_VERSION || "v21.0";
const GRAPH_BASE = `https://graph.facebook.com/${GRAPH_VERSION}`;

function getToken(slug) {
  const key = `META_ACCESS_TOKEN_${String(slug).toUpperCase().replace(/[^A-Z0-9]/g, "_")}`;
  return process.env[key] || process.env.META_ACCESS_TOKEN;
}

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
    const msg = data.error ? data.error.message : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data.status_code;
}

async function waitForContainer(containerId, token) {
  const attempts = 15;
  const delayMs = 3000;
  for (let i = 0; i < attempts; i++) {
    const status = await getContainerStatus(containerId, token);
    if (status === "FINISHED" || status === "PUBLISHED") return;
    if (status === "ERROR" || status === "EXPIRED") {
      throw new Error(`Container ${containerId} falhou com status ${status}`);
    }
    await new Promise((r) => setTimeout(r, delayMs));
  }
  throw new Error(`Timeout aguardando container ${containerId} ficar pronto`);
}

async function publishPost(row) {
  const token = getToken(row.slug);
  if (!token) throw new Error(`Token da Meta não configurado para o slug "${row.slug}"`);

  const urls = Array.isArray(row.urls_publicas) ? row.urls_publicas : [];
  if (urls.length === 0) throw new Error("urls_publicas vazio");
  const caption = row.legenda || "";
  const igUser = row.ig_user_id;

  let containerId;

  if (row.tipo === "IMAGE") {
    const c = await graphRequest(`${igUser}/media`, {
      image_url: urls[0],
      caption,
      access_token: token,
    });
    containerId = c.id;
  } else if (row.tipo === "CAROUSEL") {
    const childIds = [];
    for (const url of urls) {
      const child = await graphRequest(`${igUser}/media`, {
        image_url: url,
        is_carousel_item: "true",
        access_token: token,
      });
      childIds.push(child.id);
    }
    const parent = await graphRequest(`${igUser}/media`, {
      media_type: "CAROUSEL",
      children: childIds.join(","),
      caption,
      access_token: token,
    });
    containerId = parent.id;
  } else if (row.tipo === "REEL") {
    const params = {
      media_type: "REELS",
      video_url: urls[0],
      caption,
      access_token: token,
    };
    if (row.capa_url) params.cover_url = row.capa_url;
    const c = await graphRequest(`${igUser}/media`, params);
    containerId = c.id;
  } else {
    throw new Error(`Tipo não suportado: ${row.tipo}`);
  }

  await waitForContainer(containerId, token);

  const published = await graphRequest(`${igUser}/media_publish`, {
    creation_id: containerId,
    access_token: token,
  });

  return published.id;
}

module.exports = async function handler(req, res) {
  const secret = process.env.CRON_SECRET;
  const auth = req.headers.authorization || "";
  if (!secret || auth !== `Bearer ${secret}`) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  let rows = [];
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await client.query(
      `SELECT * FROM ig_scheduled_posts
       WHERE status = 'SCHEDULED' AND scheduled_at <= NOW()
       ORDER BY scheduled_at ASC
       LIMIT 2
       FOR UPDATE SKIP LOCKED`
    );
    rows = result.rows;
    if (rows.length > 0) {
      const ids = rows.map((r) => r.id);
      await client.query(
        `UPDATE ig_scheduled_posts SET status = 'PROCESSING' WHERE id = ANY($1::int[])`,
        [ids]
      );
    }
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    client.release();
    return res.status(500).json({ error: err.message });
  }
  client.release();

  const results = [];
  for (const row of rows) {
    try {
      const mediaId = await publishPost(row);
      await pool.query(
        `UPDATE ig_scheduled_posts
         SET status = 'PUBLISHED', media_id = $2, published_at = NOW(), error_message = NULL
         WHERE id = $1`,
        [row.id, mediaId]
      );
      results.push({ id: row.id, post_id: row.post_id, status: "PUBLISHED", media_id: mediaId });
    } catch (err) {
      const message = String(err.message || err).slice(0, 1000);
      await pool.query(
        `UPDATE ig_scheduled_posts SET status = 'FAILED', error_message = $2 WHERE id = $1`,
        [row.id, message]
      ).catch(() => {});
      results.push({ id: row.id, post_id: row.post_id, status: "FAILED", error: message });
    }
  }

  return res.status(200).json({ processed: results.length, results });
};
