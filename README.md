# ProposalLink

An interactive client proposal & SOW tracker that connects to Claude via MCP (Model Context Protocol).

- **Zero AI inside the app** — no AI SDKs, no API keys, no external dependencies.
- **Zero build step** — single-file Node.js handler (`index.js`) with server-rendered HTML.
- **Upstash Redis / Vercel KV ready** — automatic in-memory fallback for local testing.

---

## 1. Run Locally

Requires Node.js 18+.

```bash
npm start
```

Open `http://localhost:3000`.

Without Redis environment variables, ProposalLink stores data in an in-memory `Map` (data resets when the server restarts). To test with Redis locally, set:

```bash
UPSTASH_REDIS_REST_URL=https://your-db.upstash.io
UPSTASH_REDIS_REST_TOKEN=your-token
npm start
```

---

## 2. Deploy to Vercel with Upstash Redis

1. Push this folder to a GitHub/GitLab/Bitbucket repository (or use the Vercel CLI).
2. Import the project in [Vercel](https://vercel.com/new) and deploy (`vercel.json` routes all requests to `index.js`).
3. In your Vercel project dashboard, go to **Storage** → **Create Database** / **Marketplace** → **Upstash Redis** and link it to the project.
4. Confirm that Vercel automatically added `KV_REST_API_URL` / `KV_REST_API_TOKEN` (or `UPSTASH_REDIS_REST_URL` / `UPSTASH_REDIS_REST_TOKEN`) under **Settings → Environment Variables**.
5. Redeploy once so the serverless function picks up the new environment variables.

---

## 3. Connect Your Live `/mcp/:key` URL to Claude

1. Visit your deployed ProposalLink URL and enter your name or business to create a workspace.
2. Bookmark your private dashboard URL (`/d/:key`).
3. Copy your **MCP connector URL** shown on the dashboard:
   ```text
   https://your-app.vercel.app/mcp/<your-key>
   ```
4. In Claude, go to **Settings → Connectors → Add custom connector** (remote MCP server).
5. Paste the `/mcp/<your-key>` URL and save.
6. Try asking Claude:
   > *"Create a proposal for Acme Co for a landing page redesign with 3 milestones and pricing items in INR."*

Claude will use the exposed MCP tools (`create_proposal`, `list_proposals`, `get_proposal`, `update_proposal`) to manage proposals in your workspace and give you both the client share link and edit link.
