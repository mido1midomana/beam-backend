import asyncio
import json
import os
import random
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import httpx
import instaloader
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="BEAM Self-Hosted Social Engine", version="2.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

BEAM_API_KEY = os.getenv("BEAM_API_KEY", "").strip()
TIKTOK_API_URL = os.getenv("TIKTOK_API_URL", "http://tiktok-api:80").rstrip("/")
IG_SESSION_FILE = os.getenv("IG_SESSION_FILE", "").strip()
IG_SESSION_COOKIE = os.getenv("IG_SESSION_COOKIE", "").strip()

PROFILE_CACHE_TTL_SECONDS = 24 * 60 * 60  # 24 hours
MAX_CONCURRENCY = 3

# In-memory 24h profile cache: key = "platform:handle_lower" -> (expires_at, data_dict)
_profile_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
_last_profile_lookup_ts: float = 0.0
_rate_limit_lock = asyncio.Lock()

CITY_TAGS = {
    "jeddah": ["jeddah", "جدة"],
    "riyadh": ["riyadh", "الرياض"],
    "dammam": ["dammam", "الدمام"],
    "khobar": ["khobar", "الخبر"],
    "dubai": ["dubai", "دبي"],
    "cairo": ["cairo", "القاهرة"],
    "kuwait": ["kuwait", "الكويت"],
    "doha": ["doha", "الدوحة"],
}

NICHE_TAGS = {
    "food": ["food", "jeddahfood", "مطاعم", "كافيهات"],
    "beauty": ["beauty", "makeup", "مكياج", "تجميل"],
    "fashion": ["fashion", "موضة", "ازياء"],
    "travel": ["travel", "سفر", "سياحة"],
    "fitness": ["fitness", "رياضة", "لياقة"],
    "tech": ["tech", "تقنية"],
    "lifestyle": ["lifestyle", "لايف_ستايل"],
}

FEMALE_HINTS = [
    "أم ", "بنت", "بنات", "مدونة", "مؤثرة", "خبيرة", "ميكب", "فاشنستا",
    "نورة", "سارة", "رهف", "ريم", "لينا", "دانة", "مها", "أمل", "هند", "شهد", "رغد",
    "sara", "noura", "reem", "rahaf", "dana", "maha", "amal", "lina", "maya",
    "wife", "mom", "girl", "woman", "beauty", "makeup",
]
MALE_HINTS = [
    "أبو ", "شاب", "مدون", "شيف", "محمد", "أحمد", "خالد", "فيصل", "عمر", "عبدالله",
    "سعود", "تركي", "بدر", "فهد", "mohammed", "ahmed", "khalid", "faisal", "omar",
    "abdullah", "saud", "turki", "badr", "fahad",
]

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9,ar;q=0.8",
}


def verify_key(
    x_api_key: Optional[str] = Header(default=None),
    authorization: Optional[str] = Header(default=None),
):
    if not BEAM_API_KEY:
        return
    token = (x_api_key or "").strip()
    if not token and authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    if token != BEAM_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


def _get_cached_profile(platform: str, handle: str) -> Optional[Dict[str, Any]]:
    key = f"{platform}:{handle.lower().lstrip('@')}"
    entry = _profile_cache.get(key)
    if not entry:
        return None
    expires_at, data = entry
    if time.time() > expires_at:
        _profile_cache.pop(key, None)
        return None
    return data


def _set_cached_profile(platform: str, handle: str, data: Dict[str, Any]) -> None:
    key = f"{platform}:{handle.lower().lstrip('@')}"
    _profile_cache[key] = (time.time() + PROFILE_CACHE_TTL_SECONDS, data)


async def _respect_rate_limit() -> None:
    """Wait a random 2 to 5 seconds between uncached profile lookups."""
    global _last_profile_lookup_ts
    async with _rate_limit_lock:
        now = time.monotonic()
        wait_target = random.uniform(2.0, 5.0)
        elapsed = now - _last_profile_lookup_ts
        if _last_profile_lookup_ts > 0 and elapsed < wait_target:
            await asyncio.sleep(wait_target - elapsed)
        _last_profile_lookup_ts = time.monotonic()


def make_ig_loader() -> instaloader.Instaloader:
    loader = instaloader.Instaloader(
        download_pictures=False,
        download_videos=False,
        download_video_thumbnails=False,
        download_geotags=False,
        download_comments=False,
        save_metadata=False,
        max_connection_attempts=1,
        request_timeout=20,
        quiet=True,
    )
    # Optional session cookie from Render env var IG_SESSION_COOKIE (throwaway account only)
    if IG_SESSION_COOKIE:
        cookie_str = IG_SESSION_COOKIE.strip()
        if "=" in cookie_str:
            for part in cookie_str.split(";"):
                if "=" not in part:
                    continue
                k, v = part.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"')
                if k and v:
                    loader.context._session.cookies.set(k, v, domain=".instagram.com")
        else:
            loader.context._session.cookies.set("sessionid", cookie_str, domain=".instagram.com")
    elif IG_SESSION_FILE and os.path.exists(IG_SESSION_FILE):
        try:
            loader.load_session_from_file(username="beam", filename=IG_SESSION_FILE)
        except Exception:
            pass
    return loader


def _is_rate_limit_or_block(err_text: str) -> bool:
    low = (err_text or "").lower()
    return any(tok in low for tok in ["429", "too many requests", "rate limit", "wait a few minutes", "checkpoint", "login required", "403", "forbidden", "blocked"])


def parse_compact(val: Any) -> Optional[int]:
    if val is None or str(val).strip() == "":
        return None
    s = str(val).strip().lower().replace(",", "")
    try:
        if s.endswith("b"):
            return int(round(float(s[:-1]) * 1_000_000_000))
        if s.endswith("m"):
            return int(round(float(s[:-1]) * 1_000_000))
        if s.endswith("k"):
            return int(round(float(s[:-1]) * 1_000))
        return int(round(float(s)))
    except Exception:
        return None


def detect_platform(raw: str, hint: str = "auto") -> str:
    low = (raw or "").lower()
    if "tiktok.com" in low or "tt.site" in low:
        return "tiktok"
    if "instagram.com" in low or "instagr.am" in low:
        return "instagram"
    if hint in ("tiktok", "instagram"):
        return hint
    return "tiktok"


def extract_handle(raw: str, platform: str) -> str:
    s = (raw or "").strip()
    if not s.startswith("http"):
        return s.lstrip("@").split("/")[0].strip()
    try:
        u = urlparse(s)
        parts = [p for p in u.path.split("/") if p]
        if platform == "tiktok":
            for p in parts:
                if p.startswith("@"):
                    return p[1:]
        elif platform == "instagram" and parts:
            if parts[0].lower() not in {"p", "reel", "reels", "tv", "explore", "stories"}:
                return parts[0].lstrip("@")
    except Exception:
        pass
    return ""


def estimate_gender(name: str, handle: str, bio: str) -> str:
    blob = f" {name} {handle} {bio} ".lower()
    f_score = sum(1 for h in FEMALE_HINTS if h in blob)
    m_score = sum(1 for h in MALE_HINTS if h in blob)
    if f_score > m_score and f_score >= 1:
        return "female"
    if m_score > f_score and m_score >= 1:
        return "male"
    return "unknown"


def extract_contacts(bio: str) -> Dict[str, Any]:
    email_m = re.search(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}", bio or "")
    phone_m = re.search(r"(?:\+?966|05|\+\d{1,3})[\s-]?\d{2,3}[\s-]?\d{3}[\s-]?\d{3,4}", bio or "")
    return {
        "email": email_m.group(0) if email_m else None,
        "phone": phone_m.group(0).strip() if phone_m else None,
        "dm": "DM via profile",
        "whatsapp": bool(phone_m),
    }


def compute_missing_fields(
    followers_count: Any,
    avatar_url: Any,
    post_stats: Optional[Dict[str, Any]] = None,
) -> List[str]:
    missing: List[str] = []
    if followers_count is None:
        missing.append("followersCount")
    if not avatar_url:
        missing.append("avatarUrl")
    if post_stats is not None:
        for k in ("viewsCount", "likesCount", "commentsCount", "sharesCount", "savesCount"):
            if post_stats.get(k) is None:
                missing.append(k)
    return missing


async def run_ytdlp_json(url: str) -> Tuple[Optional[Dict[str, Any]], str]:
    proc = await asyncio.create_subprocess_exec(
        "yt-dlp",
        "--dump-single-json",
        "--no-warnings",
        "--no-playlist",
        "--socket-timeout", "20",
        "-f", "best[ext=mp4]/best",
        url,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=45)
    except asyncio.TimeoutError:
        proc.kill()
        return None, "yt-dlp timed out after 45s"
    err_text = (stderr or b"").decode("utf-8", errors="ignore").strip()
    if proc.returncode != 0 or not stdout:
        return None, (err_text[:300] or f"yt-dlp exited with code {proc.returncode}")
    try:
        return json.loads(stdout.decode("utf-8", errors="ignore")), ""
    except Exception as exc:
        return None, f"Invalid yt-dlp JSON: {str(exc)[:180]}"


async def fetch_tiktok_via_api(url: str) -> Optional[Dict[str, Any]]:
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.get(f"{TIKTOK_API_URL}/api/hybrid/video_data", params={"url": url, "minimal": "false"})
            if r.status_code == 200:
                payload = r.json()
                return payload.get("data") or payload
    except Exception:
        pass
    return None


async def fetch_tiktok_profile(handle: str) -> Tuple[Optional[Dict[str, Any]], str, bool]:
    """Read a public TikTok profile for followers, following, totalLikes, and avatarUrl.
    Returns (profile_dict_or_None, error_msg, blocked_flag).
    """
    clean = handle.strip().lstrip("@")
    if not clean:
        return None, "Empty TikTok handle", False

    cached = _get_cached_profile("tiktok", clean)
    if cached is not None:
        return cached, "", False

    await _respect_rate_limit()
    profile_url = f"https://www.tiktok.com/@{clean}"

    # Method 1: Parse public TikTok profile page JSON (__UNIVERSAL_DATA_FOR_REHYDRATION__)
    try:
        async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True, timeout=20) as client:
            r = await client.get(profile_url)
            if r.status_code == 429 or r.status_code == 403:
                return None, f"TikTok profile HTTP {r.status_code} (rate-limited or blocked)", True
            if r.status_code == 200:
                html = r.text
                m = re.search(
                    r'<script[^>]*id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>(.*?)</script>',
                    html,
                    re.S,
                )
                if m:
                    data = json.loads(m.group(1))
                    scope = data.get("__DEFAULT_SCOPE__", {})
                    detail = scope.get("webapp.user-detail", {})
                    user_info = detail.get("userInfo") or {}
                    user = user_info.get("user") or {}
                    stats = user_info.get("stats") or {}
                    if user or stats:
                        prof = {
                            "handle": user.get("uniqueId") or clean,
                            "displayName": user.get("nickname") or clean,
                            "avatarUrl": user.get("avatarLarger") or user.get("avatarMedium") or user.get("avatarThumb") or None,
                            "followers": stats.get("followerCount"),
                            "following": stats.get("followingCount"),
                            "totalLikes": stats.get("heartCount") if stats.get("heartCount") is not None else stats.get("heart"),
                            "postCount": stats.get("videoCount"),
                            "bio": user.get("signature") or "",
                            "profileUrl": profile_url,
                            "engagementRate": None,
                        }
                        _set_cached_profile("tiktok", clean, prof)
                        return prof, "", False
    except Exception as exc:
        err_msg = str(exc)[:180]
        if _is_rate_limit_or_block(err_msg):
            return None, f"TikTok profile blocked: {err_msg}", True

    # Method 2: Try optional local TikTok API service if running
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(f"{TIKTOK_API_URL}/api/tiktok/web/fetch_user_profile", params={"uniqueId": clean})
            if r.status_code == 200:
                payload = r.json()
                user_info = (payload.get("data") or {}).get("userInfo") or {}
                user = user_info.get("user") or {}
                stats = user_info.get("stats") or {}
                if user or stats:
                    prof = {
                        "handle": user.get("uniqueId") or clean,
                        "displayName": user.get("nickname") or clean,
                        "avatarUrl": user.get("avatarLarger") or user.get("avatarMedium") or None,
                        "followers": stats.get("followerCount"),
                        "following": stats.get("followingCount"),
                        "totalLikes": stats.get("heartCount") if stats.get("heartCount") is not None else stats.get("heart"),
                        "postCount": stats.get("videoCount"),
                        "bio": user.get("signature") or "",
                        "profileUrl": profile_url,
                        "engagementRate": None,
                    }
                    _set_cached_profile("tiktok", clean, prof)
                    return prof, "", False
    except Exception:
        pass

    # Method 3: yt-dlp flat profile fallback (gives thumbnail/followers when exposed)
    info, ytdlp_err = await run_ytdlp_json(profile_url)
    if info:
        prof = {
            "handle": info.get("uploader_id") or clean,
            "displayName": info.get("uploader") or clean,
            "avatarUrl": info.get("thumbnail") or None,
            "followers": info.get("channel_follower_count"),
            "following": None,
            "totalLikes": None,
            "postCount": info.get("playlist_count"),
            "bio": (info.get("description") or "")[:240],
            "profileUrl": profile_url,
            "engagementRate": None,
        }
        if prof["followers"] is not None or prof["avatarUrl"]:
            _set_cached_profile("tiktok", clean, prof)
        return prof, "", False

    return None, (ytdlp_err or "TikTok profile data unavailable"), _is_rate_limit_or_block(ytdlp_err)


def _fetch_ig_profile_sync(handle: str, include_er: bool = False) -> Tuple[Optional[Dict[str, Any]], str, bool]:
    try:
        loader = make_ig_loader()
        profile = instaloader.Profile.from_username(loader.context, handle)
        followers = profile.followers
        er: Optional[float] = None
        if include_er and followers and followers > 0:
            total_likes = 0
            total_comments = 0
            post_samples = 0
            try:
                for post in profile.get_posts():
                    total_likes += post.likes or 0
                    total_comments += post.comments or 0
                    post_samples += 1
                    if post_samples >= 10:
                        break
                if post_samples > 0:
                    er = round((((total_likes + total_comments) / post_samples) / followers) * 100, 2)
            except Exception:
                # Posts may be unavailable when logged out; leave engagementRate as null
                er = None

        return {
            "handle": profile.username,
            "displayName": profile.full_name or profile.username,
            "avatarUrl": str(profile.profile_pic_url) if profile.profile_pic_url else None,
            "followers": followers,
            "following": profile.followees,
            "postCount": profile.mediacount,
            "totalLikes": None,
            "bio": profile.biography or "",
            "profileUrl": f"https://www.instagram.com/{profile.username}/",
            "engagementRate": er,
        }, "", False
    except Exception as exc:
        msg = f"Instaloader profile error: {str(exc)[:220]}"
        return None, msg, _is_rate_limit_or_block(msg)


async def fetch_ig_profile(handle: str, include_er: bool = False) -> Tuple[Optional[Dict[str, Any]], str, bool]:
    clean = handle.strip().lstrip("@")
    if not clean:
        return None, "Empty Instagram handle", False

    cached = _get_cached_profile("instagram", clean)
    if cached is not None and (not include_er or cached.get("engagementRate") is not None):
        return cached, "", False

    await _respect_rate_limit()
    prof, err, blocked = await asyncio.to_thread(_fetch_ig_profile_sync, clean, include_er)
    if prof:
        _set_cached_profile("instagram", clean, prof)
    return prof, err, blocked


def fetch_ig_hashtag_sync(tag: str, limit: int) -> Tuple[List[Dict[str, Any]], str]:
    results = []
    try:
        loader = make_ig_loader()
        hashtag = instaloader.Hashtag.from_name(loader.context, tag.lstrip("#"))
        seen = set()
        for post in hashtag.get_posts():
            if len(results) >= limit:
                break
            owner = post.owner_profile
            if owner.username in seen:
                continue
            seen.add(owner.username)
            views = getattr(post, "video_view_count", None)
            likes = post.likes
            comments = post.comments
            er = None
            if owner.followers and owner.followers > 0 and likes is not None:
                er = round((((likes or 0) + (comments or 0)) / owner.followers) * 100, 2)
            results.append({
                "handle": owner.username,
                "displayName": owner.full_name or owner.username,
                "avatarUrl": str(owner.profile_pic_url) if owner.profile_pic_url else None,
                "followers": owner.followers,
                "bio": owner.biography or "",
                "profileUrl": f"https://www.instagram.com/{owner.username}/",
                "highestImpressions": views,
                "topPostUrl": f"https://www.instagram.com/p/{post.shortcode}/",
                "topPostCaption": (post.caption or "")[:120],
                "engagementRate": er,
            })
        return results, ""
    except Exception as exc:
        return results, f"Instaloader #{tag} error: {str(exc)[:240]}"


def build_hashtags(criteria: Dict[str, Any]) -> List[str]:
    niche_raw = str(criteria.get("niche") or "").lower()
    city_raw = str(criteria.get("location") or "").lower()
    city_terms: List[str] = []
    for k, vals in CITY_TAGS.items():
        if k in city_raw or any(v in city_raw for v in vals):
            city_terms.extend(vals)
    if not city_terms and city_raw:
        city_terms.append(city_raw.split(",")[0].strip().replace(" ", ""))
    niche_terms: List[str] = []
    for k, vals in NICHE_TAGS.items():
        if k in niche_raw or any(v in niche_raw for v in vals):
            niche_terms.extend(vals)
    if not niche_terms and niche_raw:
        niche_terms.append(niche_raw.split(",")[0].strip().replace(" ", ""))
    tags: List[str] = []
    if city_terms and niche_terms:
        tags.append(f"{city_terms[0]}{niche_terms[0]}")
        tags.append(f"{niche_terms[0]}{city_terms[0]}")
    for t in (city_terms + niche_terms):
        if t and t not in tags:
            tags.append(t)
    return tags[:4] or ["jeddahfood", "riyadhfood"]


class EnrichItem(BaseModel):
    id: str
    input: str
    platformHint: str = "auto"


class EnrichRequest(BaseModel):
    items: List[EnrichItem]


class ResolveRequest(BaseModel):
    urls: List[str]


class ScanRequest(BaseModel):
    criteria: Dict[str, Any] = {}


class ProfileEnrichRequest(BaseModel):
    candidates: List[Dict[str, Any]] = []


@app.get("/health")
async def health():
    tiktok_ok = False
    try:
        async with httpx.AsyncClient(timeout=4) as client:
            r = await client.get(f"{TIKTOK_API_URL}/")
            tiktok_ok = r.status_code < 500
    except Exception:
        pass
    return {
        "ok": True,
        "service": "beam-api",
        "version": "2.0.0",
        "tiktokApiReachable": tiktok_ok,
        "igCookieConfigured": bool(IG_SESSION_COOKIE or (IG_SESSION_FILE and os.path.exists(IG_SESSION_FILE))),
        "cachedProfiles": len(_profile_cache),
    }


@app.post("/resolve", dependencies=[Depends(verify_key)])
async def resolve_videos(req: ResolveRequest):
    results = []
    for raw_url in req.urls[:30]:
        url = raw_url.strip()
        if not url.startswith(("http://", "https://")):
            results.append({"ok": False, "sourceUrl": url, "directMediaUrl": None, "error": "Invalid URL"})
            continue

        info, ytdlp_err = await run_ytdlp_json(url)
        if info:
            direct = info.get("url")
            if not direct and isinstance(info.get("requested_formats"), list):
                mp4 = next((f.get("url") for f in info["requested_formats"] if f.get("ext") == "mp4" and f.get("url")), None)
                direct = mp4
            results.append({
                "ok": bool(direct),
                "sourceUrl": url,
                "directMediaUrl": direct,
                "author": info.get("uploader_id") or info.get("uploader") or None,
                "title": info.get("title") or info.get("description") or "",
                "thumbnail": info.get("thumbnail"),
                "views": info.get("view_count"),
                "likes": info.get("like_count"),
                "comments": info.get("comment_count"),
                "shares": info.get("repost_count"),
            })
            continue

        if "tiktok" in url.lower():
            tt = await fetch_tiktok_via_api(url)
            video = (tt or {}).get("video_data") or {}
            direct = video.get("nwm_video_url_HQ") or video.get("nwm_video_url") or video.get("wm_video_url")
            if direct:
                author = (tt or {}).get("author") or {}
                stats = (tt or {}).get("statistics") or {}
                results.append({
                    "ok": True,
                    "sourceUrl": url,
                    "directMediaUrl": direct,
                    "author": author.get("unique_id") or author.get("nickname"),
                    "title": (tt or {}).get("desc") or "",
                    "thumbnail": (tt or {}).get("cover"),
                    "views": stats.get("play_count"),
                    "likes": stats.get("digg_count"),
                    "comments": stats.get("comment_count"),
                    "shares": stats.get("share_count"),
                })
                continue

        results.append({"ok": False, "sourceUrl": url, "directMediaUrl": None, "error": ytdlp_err or "Could not extract media"})
    return {"ok": True, "results": results}


async def _enrich_single_item(item: EnrichItem, sem: asyncio.Semaphore) -> Dict[str, Any]:
    async with sem:
        platform = detect_platform(item.input, item.platformHint)
        handle = extract_handle(item.input, platform)
        is_post = any(seg in item.input.lower() for seg in ["/video/", "/reel/", "/p/", "vt.tiktok.com", "vm.tiktok.com"])
        err_notes: List[str] = []
        blocked = False

        try:
            # Pure profile URL / @handle (not a video post)
            if not is_post and handle:
                if platform == "instagram":
                    prof, ig_err, blocked = await fetch_ig_profile(handle, include_er=False)
                else:
                    prof, ig_err, blocked = await fetch_tiktok_profile(handle)
                if prof:
                    missing = compute_missing_fields(prof.get("followers"), prof.get("avatarUrl"), None)
                    return {
                        "id": item.id,
                        "ok": True,
                        "platform": platform,
                        "inputType": "profile",
                        "handle": prof["handle"],
                        "displayName": prof.get("displayName") or prof["handle"],
                        "profileUrl": prof.get("profileUrl") or item.input,
                        "avatarUrl": prof.get("avatarUrl"),
                        "followersCount": prof.get("followers"),
                        "followingCount": prof.get("following"),
                        "totalLikesCount": prof.get("totalLikes"),
                        "postCount": prof.get("postCount"),
                        "postStats": None,
                        "missingFields": missing,
                        "status": "rate_limited" if blocked else ("fetched" if not missing else "partial"),
                        "source": "beam_selfhost",
                        "message": ig_err or ("Live profile fetched" if not missing else f"Missing: {', '.join(missing)}"),
                    }
                if ig_err:
                    err_notes.append(ig_err)
                if blocked:
                    return {
                        "id": item.id,
                        "ok": False,
                        "platform": platform,
                        "inputType": "profile",
                        "handle": handle,
                        "followersCount": None,
                        "avatarUrl": None,
                        "postStats": None,
                        "missingFields": ["followersCount", "avatarUrl"],
                        "status": "rate_limited",
                        "source": "beam_selfhost",
                        "message": f"Blocked / rate-limited by {platform}: {ig_err}",
                    }

            # Video / Reel post lookup + SECOND profile lookup for followers & avatar
            if item.input.startswith(("http://", "https://")):
                info, ytdlp_err = await run_ytdlp_json(item.input)
                if info:
                    author = (info.get("uploader_id") or info.get("uploader") or handle or "").strip().lstrip("@") or None
                    followers = info.get("channel_follower_count")
                    avatar_url = None
                    following = None
                    total_likes = None
                    post_count = None
                    profile_url = (
                        f"https://www.instagram.com/{author}/"
                        if (platform == "instagram" and author)
                        else (f"https://www.tiktok.com/@{author}" if author else item.input)
                    )

                    # Second lookup: profile page (cached 24h, jittered 2-5s)
                    if author:
                        if platform == "instagram":
                            prof, p_err, p_blocked = await fetch_ig_profile(author, include_er=False)
                        else:
                            prof, p_err, p_blocked = await fetch_tiktok_profile(author)
                        if prof:
                            if prof.get("followers") is not None:
                                followers = prof["followers"]
                            if prof.get("avatarUrl"):
                                avatar_url = prof["avatarUrl"]
                            following = prof.get("following")
                            total_likes = prof.get("totalLikes")
                            post_count = prof.get("postCount")
                        if p_err:
                            err_notes.append(p_err)
                        if p_blocked:
                            blocked = True

                    # savesCount: yt-dlp does not expose saves on IG/TikTok; check only if explicitly present
                    saves_val = info.get("save_count") if isinstance(info.get("save_count"), (int, float)) else None
                    post_stats = {
                        "postUrl": item.input,
                        "viewsCount": info.get("view_count"),
                        "likesCount": info.get("like_count"),
                        "commentsCount": info.get("comment_count"),
                        "sharesCount": info.get("repost_count"),
                        "savesCount": saves_val,
                        "caption": (info.get("description") or info.get("title") or "")[:240],
                        "thumbnailUrl": info.get("thumbnail") or None,
                    }
                    missing = compute_missing_fields(followers, avatar_url, post_stats)
                    status = "rate_limited" if blocked else ("fetched" if not missing else "partial")
                    msg_parts = []
                    if blocked:
                        msg_parts.append(f"Partial data ({platform} blocked/429)")
                    elif missing:
                        msg_parts.append(f"Live via yt-dlp + profile lookup (missing: {', '.join(missing)})")
                    else:
                        msg_parts.append("Live via yt-dlp + profile lookup")
                    if err_notes:
                        msg_parts.append(" | ".join(err_notes))

                    return {
                        "id": item.id,
                        "ok": True,
                        "platform": platform,
                        "inputType": "post" if is_post else "profile",
                        "handle": author,
                        "displayName": info.get("uploader") or author,
                        "profileUrl": profile_url,
                        "avatarUrl": avatar_url,
                        "followersCount": followers,
                        "followingCount": following,
                        "totalLikesCount": total_likes,
                        "postCount": post_count,
                        "postStats": post_stats,
                        "missingFields": missing,
                        "status": status,
                        "source": "beam_selfhost",
                        "message": " — ".join(msg_parts),
                    }
                if ytdlp_err:
                    err_notes.append(ytdlp_err)
                    if _is_rate_limit_or_block(ytdlp_err):
                        blocked = True

            empty_stats = {
                "postUrl": item.input,
                "viewsCount": None,
                "likesCount": None,
                "commentsCount": None,
                "sharesCount": None,
                "savesCount": None,
                "caption": None,
                "thumbnailUrl": None,
            } if is_post else None
            missing = compute_missing_fields(None, None, empty_stats)
            return {
                "id": item.id,
                "ok": False,
                "platform": platform,
                "inputType": "post" if is_post else "profile",
                "handle": handle or None,
                "avatarUrl": None,
                "followersCount": None,
                "postStats": empty_stats,
                "missingFields": missing,
                "status": "rate_limited" if blocked else "partial",
                "source": "beam_selfhost",
                "message": " | ".join(err_notes) if err_notes else "Could not fetch live stats (private, blocked, or rate-limited)",
            }
        except Exception as exc:
            return {
                "id": item.id,
                "ok": False,
                "platform": platform,
                "avatarUrl": None,
                "followersCount": None,
                "postStats": None,
                "missingFields": ["followersCount", "avatarUrl"],
                "status": "error",
                "source": "beam_selfhost",
                "message": str(exc)[:180],
            }


@app.post("/enrich", dependencies=[Depends(verify_key)])
async def enrich(req: EnrichRequest):
    sem = asyncio.Semaphore(MAX_CONCURRENCY)
    tasks = [_enrich_single_item(item, sem) for item in req.items]
    results = await asyncio.gather(*tasks)
    return {"ok": True, "results": list(results)}


@app.post("/profile-enrich", dependencies=[Depends(verify_key)])
async def profile_enrich(req: ProfileEnrichRequest):
    """Enrich Scan candidates (e.g. from Tavily) with followers, avatarUrl, and engagementRate."""
    sem = asyncio.Semaphore(MAX_CONCURRENCY)

    async def _enrich_cand(cand: Dict[str, Any]) -> Dict[str, Any]:
        async with sem:
            platform = str(cand.get("platform") or "instagram").lower()
            handle = str(cand.get("handle") or "").strip().lstrip("@")
            if not handle:
                return cand
            if platform == "instagram":
                prof, err, blocked = await fetch_ig_profile(handle, include_er=True)
            else:
                prof, err, blocked = await fetch_tiktok_profile(handle)
            updated = dict(cand)
            if prof:
                if prof.get("followers") is not None:
                    updated["followers"] = prof["followers"]
                if prof.get("avatarUrl"):
                    updated["avatarUrl"] = prof["avatarUrl"]
                if prof.get("engagementRate") is not None:
                    updated["engagementRate"] = prof["engagementRate"]
                if prof.get("bio") and not updated.get("bio"):
                    updated["bio"] = prof["bio"][:220]
            missing = []
            if updated.get("followers") is None:
                missing.append("followers")
            if not updated.get("avatarUrl"):
                missing.append("avatarUrl")
            if updated.get("engagementRate") is None:
                missing.append("engagementRate")
            updated["missingFields"] = missing
            if blocked:
                updated["enrichStatus"] = f"rate_limited: {err}"
            elif err and not prof:
                updated["enrichStatus"] = err
            return updated

    enriched = await asyncio.gather(*[_enrich_cand(c) for c in req.candidates[:30]])
    return {"ok": True, "candidates": list(enriched)}


@app.post("/scan", dependencies=[Depends(verify_key)])
async def scan(req: ScanRequest):
    criteria = req.criteria or {}
    limit = max(1, min(60, int(criteria.get("limit") or 12)))
    min_f = parse_compact(criteria.get("minFollowers"))
    max_f = parse_compact(criteria.get("maxFollowers"))
    req_gender = str(criteria.get("gender") or "any").lower()
    platforms = criteria.get("platforms") or ["instagram", "tiktok"]
    tags = build_hashtags(criteria)

    candidates: List[Dict[str, Any]] = []
    scan_errors: List[str] = []
    seen = set()

    if "instagram" in platforms:
        for tag in tags[:2]:
            found, tag_err = await asyncio.to_thread(fetch_ig_hashtag_sync, tag, max(10, limit))
            if tag_err:
                scan_errors.append(tag_err)
            for item in found:
                h = item["handle"]
                if h.lower() in seen:
                    continue
                followers = item.get("followers")
                if followers is not None:
                    if min_f is not None and followers < min_f:
                        continue
                    if max_f is not None and followers > max_f:
                        continue
                g = estimate_gender(item["displayName"], h, item["bio"])
                if req_gender == "female" and g == "male":
                    continue
                if req_gender == "male" and g == "female":
                    continue
                seen.add(h.lower())
                candidates.append({
                    "id": f"ig-{h}",
                    "displayName": item["displayName"],
                    "handle": h,
                    "platform": "instagram",
                    "profileUrl": item["profileUrl"],
                    "avatarUrl": item["avatarUrl"],
                    "followers": followers,
                    "location": str(criteria.get("location") or ""),
                    "genderEst": "Female (est.)" if g == "female" else ("Male (est.)" if g == "male" else "Unknown"),
                    "ageRangeEst": f"{criteria.get('minAge') or 20}–{criteria.get('maxAge') or 45}",
                    "bio": item["bio"][:220],
                    "contact": extract_contacts(item["bio"]),
                    "otherPlatforms": [],
                    "contentHighlights": [item.get("topPostCaption") or f"Matches #{tag}", f"Est. ER: {item.get('engagementRate') or 'N/A'}"],
                    "highestImpressions": item.get("highestImpressions"),
                    "topPostUrl": item.get("topPostUrl") or item["profileUrl"],
                    "topPostCaption": item.get("topPostCaption") or "",
                    "engagementRate": item.get("engagementRate"),
                    "matchScore": 90 if (g == req_gender and req_gender != "any") else 80,
                    "matchReasons": [f"#{tag}", *([f"{g} (est.)"] if g != "unknown" else [])],
                    "source": "beam_selfhost",
                })
                if len(candidates) >= limit:
                    break
            if len(candidates) >= limit:
                break

    candidates.sort(key=lambda c: c.get("highestImpressions") or 0, reverse=True)
    return {
        "ok": True,
        "mode": "beam_selfhost",
        "queries": {
            "hashtags": tags,
            "keywords": " ".join(filter(None, [criteria.get("location"), criteria.get("niche")])),
            "searchLinks": {
                "instagramTag": f"https://www.instagram.com/explore/tags/{tags[0]}/",
                "tiktokTag": f"https://www.tiktok.com/tag/{tags[0]}",
                "tiktokSearch": f"https://www.tiktok.com/search/user?q={tags[0]}",
            },
        },
        "candidates": candidates[:limit],
        "errors": scan_errors,
        "note": (
            f"Found {len(candidates[:limit])} real creator(s) via self-hosted BEAM engine."
            + (f" Upstream details: {' | '.join(scan_errors)}" if scan_errors else "")
        ),
    }
