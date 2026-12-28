# BEAM Self-Hosted Backend (`\$0/month` — All 3 Functions)

Unified Docker Compose stack powering **Analytics**, **Scan**, and **Gripper** with real open-source engines:
- **`yt-dlp`** — real-time public video stats & direct `.mp4` downloads (TikTok, Instagram, YouTube).
- **`evil0ctal/douyin_tiktok_download_api`** — watermark-free TikTok videos, stats, and metadata.
- **`Instaloader`** — real Instagram profiles, followers, avatars, bios, and hashtag discovery.

## Deploy Free on Oracle Cloud Always Free (or any Linux VPS)
1. Upload this `beam-backend/` folder to your VM (or `git clone`).
2. Run:
   ```bash
   cd beam-backend
   export BEAM_API_KEY="pick-a-strong-random-key"
   docker compose up -d --build
   ```
3. Verify: `curl http://<YOUR-VM-IP>:8000/health` → `{"ok": true, ...}`.

## Connect to BEAM (`https://aya-eye.pages.dev`)
In **Cloudflare Pages → `aya-eye` → Settings → Variables and secrets**, add:
- **`BEAM_BACKEND_URL`** = `http://<YOUR-VM-IP>:8000` (or HTTPS domain via Caddy/Cloudflare Tunnel)
- **`BEAM_API_KEY`** = same key you exported above

*(Tip: For free HTTPS without opening ports, install `cloudflared` tunnel on the VM pointing to `http://localhost:8000`.)*
