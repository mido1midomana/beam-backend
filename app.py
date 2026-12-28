import asyncio
import json
import os
import re
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import httpx
import instaloader
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="BEAM Self-Hosted Social Engine", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

BEAM_API_KEY = os.getenv("BEAM_API_KEY", "").strip()
TIKTOK_API_URL = os.getenv("TIKTOK_API_URL", "http://tiktok-api:80").rstrip("/")
IG_SESSION_FILE = os.getenv("IG_SESSION_FILE", "").strip()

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

FEMALE_HINTS = ["أم ", "بنت", "بنات", "مدونة", "مؤثرة", "خبيرة", "ميكب", "فاشنستا", "نورة", "سارة", "رهف", "ريم", "لينا", "دانة", "مها", "أمل", "هند", "شهد", "رغد", "sara", "noura", "reem", "rahaf", "dana", "maha", "amal", "lina", "maya", "wife", "mom", "girl", "woman", "beauty", "makeup"]
MALE_HINTS = ["أبو ", "شاب", "مدون", "شيف", "محمد", "أحمد", "خالد", "فيصل", "عمر", "عبدالله", "سعود", "تركي", "بدر", "فهد", "mohammed", "ahmed", "khalid", "faisal", "omar", "abdullah", "saud", "turki", "badr", "fahad"]


def verify_key(x_api_key: Optional[str] = Header(default=None), authorization: Optional[str] = Header(default=None)):
    if not BEAM_API_KEY:
        return
    token = (x_api_key or "").strip()
    if not token and authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    if token != BEAM_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized")


def make_ig_loader() -> instaloader.Instaloader:
    loader = instaloader.Instaloader(
        download_pictures=False,
        download_videos=False,
        download_video_thumbnails=False,
        download_geotags=False,
        download_comments=False,
        save_metadata=False,
        quiet=True,
    )
    if IG_SESSION_FILE and os.path.exists(IG_SESSION_FILE):
        try:
            loader.load_session_from_file(username="beam", filename=IG_SESSION_FILE)
        except Exception:
            pass
    return loader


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


async def run_ytdlp_json(url: str) -> tuple[Optional[Dict[str, Any]], str]:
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
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.get(f"{TIKTOK_API_URL}/api/hybrid/video_data", params={"url": url, "minimal": "false"})
            if r.status_code == 200:
                payload = r.json()
                return payload.get("data") or payload
    except Exception:
        pass
    return None


def fetch_ig_profile_sync(handle: str) -> tuple[Optional[Dict[str, Any]], str]:
    try:
        loader = make_ig_loader()
        profile = instaloader.Profile.from_username(loader.context, handle)
        return {
            "handle": profile.username,
            "displayName": profile.full_name or profile.username,
            "avatarUrl": str(profile.profile_pic_url),
            "followers": profile.followers,
            "bio": profile.biography or "",
            "profileUrl": f"https://www.instagram.com/{profile.username}/",
        }, ""
    except Exception as exc:
        return None, f"Instaloader profile error: {str(exc)[:220]}"


def fetch_ig_hashtag_sync(tag: str, limit: int) -> tuple[List[Dict[str, Any]], str]:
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
            views = getattr(post, "video_view_count", None) or 0
            likes = post.likes or 0
            comments = post.comments or 0
            er = round(((likes + comments) / max(views or owner.followers or 1, 1)) * 100, 1)
            results.append({
                "handle": owner.username,
                "displayName": owner.full_name or owner.username,
                "avatarUrl": str(owner.profile_pic_url),
                "followers": owner.followers,
                "bio": owner.biography or "",
                "profileUrl": f"https://www.instagram.com/{owner.username}/",
                "highestImpressions": views or likes * 12,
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


@app.get("/health")
async def health():
    tiktok_ok = False
    try:
        async with httpx.AsyncClient(timeout=4) as client:
            r = await client.get(f"{TIKTOK_API_URL}/")
            tiktok_ok = r.status_code < 500
    except Exception:
        pass
    return {"ok": True, "service": "beam-api", "tiktokApiReachable": tiktok_ok}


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


@app.post("/enrich", dependencies=[Depends(verify_key)])
async def enrich(req: EnrichRequest):
    results = []
    for item in req.items:
        platform = detect_platform(item.input, item.platformHint)
        handle = extract_handle(item.input, platform)
        is_post = any(seg in item.input.lower() for seg in ["/video/", "/reel/", "/p/", "vt.tiktok.com", "vm.tiktok.com"])

        try:
            err_notes: List[str] = []
            if platform == "instagram" and not is_post and handle:
                prof, ig_err = await asyncio.to_thread(fetch_ig_profile_sync, handle)
                if prof:
                    results.append({
                        "id": item.id,
                        "ok": True,
                        "platform": "instagram",
                        "inputType": "profile",
                        "handle": prof["handle"],
                        "displayName": prof["displayName"],
                        "profileUrl": prof["profileUrl"],
                        "avatarUrl": prof["avatarUrl"],
                        "followersCount": prof["followers"],
                        "status": "fetched",
                        "source": "beam_selfhost",
                        "message": "Live via Instaloader",
                    })
                    continue
                if ig_err:
                    err_notes.append(ig_err)

            if item.input.startswith(("http://", "https://")):
                info, ytdlp_err = await run_ytdlp_json(item.input)
                if info:
                    author = info.get("uploader_id") or info.get("uploader") or handle or None
                    followers = info.get("channel_follower_count")
                    if platform == "instagram" and author and followers is None:
                        prof, _ = await asyncio.to_thread(fetch_ig_profile_sync, author.lstrip("@"))
                        if prof:
                            followers = prof["followers"]
                    results.append({
                        "id": item.id,
                        "ok": True,
                        "platform": platform,
                        "inputType": "post" if is_post else "profile",
                        "handle": author,
                        "displayName": info.get("uploader") or author,
                        "profileUrl": f"https://www.instagram.com/{author.lstrip('@')}/" if (platform == "instagram" and author) else (f"https://www.tiktok.com/@{author.lstrip('@')}" if author else item.input),
                        "avatarUrl": info.get("thumbnail"),
                        "followersCount": followers,
                        "postStats": {
                            "postUrl": item.input,
                            "viewsCount": info.get("view_count"),
                            "likesCount": info.get("like_count"),
                            "commentsCount": info.get("comment_count"),
                            "sharesCount": info.get("repost_count"),
                            "caption": (info.get("description") or info.get("title") or "")[:240],
                            "thumbnailUrl": info.get("thumbnail"),
                        },
                        "status": "fetched",
                        "source": "beam_selfhost",
                        "message": "Live via yt-dlp",
                    })
                    continue
                if ytdlp_err:
                    err_notes.append(ytdlp_err)

            results.append({
                "id": item.id,
                "ok": False,
                "platform": platform,
                "status": "partial",
                "source": "beam_selfhost",
                "message": " | ".join(err_notes) if err_notes else "Could not fetch live stats (private, blocked, or rate-limited)",
            })
        except Exception as exc:
            results.append({
                "id": item.id,
                "ok": False,
                "platform": platform,
                "status": "error",
                "source": "beam_selfhost",
                "message": str(exc)[:140],
            })
    return {"ok": True, "results": results}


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
                    "contentHighlights": [item.get("topPostCaption") or f"Matches #{tag}", f"Est. ER: {item.get('engagementRate') or 0}%"],
                    "highestImpressions": item.get("highestImpressions"),
                    "topPostUrl": item.get("topPostUrl") or item["profileUrl"],
                    "topPostCaption": item.get("topPostCaption") or "",
                    "engagementRate": item.get("engagementRate"),
                    "matchScore": 90 if (g == req_gender and req_gender != "any") else 80,
                    "matchReasons": [f"#{tag}", *( [f"{g} (est.)"] if g != "unknown" else [] )],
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
