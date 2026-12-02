# Identify by Code
# Native Identify only matches stash-box scenes by fingerprint, so files nobody
# has submitted (re-encodes, split parts) never match even though a manual
# Tagger search for the code finds them instantly. This plugin does that search
# automatically: it reads the JAV code from the filename (e.g. PYM-547), searches
# each stash-box source from the saved Identify defaults, and applies a result
# only when exactly one result carries that same code. Field strategies,
# create-missing, gender filter and cover image follow the saved Identify
# defaults, so the outcome matches what Identify would have done.

import sys
import json
import os
import re
import time

PLUGIN_ID = "identify_by_code"
SEARCH_DELAY = 1.0          # seconds between stash-box searches
DEFAULT_MATCH_TAG = "Identified by Code"
GENDERS = {"MALE", "FEMALE", "TRANSGENDER_MALE", "TRANSGENDER_FEMALE", "INTERSEX", "NON_BINARY"}


# ---------------------------------------------------------------------------
# Logging (Stash raw plugin protocol via stderr)
# ---------------------------------------------------------------------------
def stash_log(level, msg):
    print(f"\x01{level}\x02{msg}", file=sys.stderr, flush=True)

def log(msg):
    stash_log("i", msg)

def log_warn(msg):
    stash_log("w", msg)

def log_err(msg):
    stash_log("e", msg)

def log_progress(pct):
    stash_log("p", f"{pct:.2f}")


def first_nonempty(*values):
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def setting_bool(value, default):
    if value is None or (isinstance(value, str) and not value.strip()):
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


# ---------------------------------------------------------------------------
# Code extraction (pure)
# ---------------------------------------------------------------------------
FC2_RE = re.compile(r"FC2[-_ ]?(?:PPV[-_ ]?)?(\d{5,8})(?!\d)", re.I)
# Optional numeric label prefix (300MIUM, 259LUXU), letters, hyphen, number.
HYPHEN_RE = re.compile(r"(?<![A-Za-z0-9])(\d{0,4}[A-Za-z]{2,8})[-_](\d{2,7})(?!\d)")
# Fallback for codes written without the hyphen (abp123), letters must be 2-6.
PLAIN_RE = re.compile(r"(?<![A-Za-z0-9])([A-Za-z]{2,6})(\d{3,5})(?![A-Za-z0-9])")
PART_RE = re.compile(r"[-_ .](?:pt|part|cd|disc|disk)[-_ ]?\d{1,2}(?![0-9])", re.I)
NOT_CODES = {"PT", "PART", "CD", "DISC", "DISK", "MP", "MKV", "AVI", "WMV", "HEVC", "AVC", "AAC"}


def code_key(text):
    """Return (normalized_key, display_code) for the first JAV code in text, or None.
    The key compares numbers numerically, so SNOS-095 == SNOS-95."""
    if not text:
        return None
    m = FC2_RE.search(text)
    if m:
        return (("FC2-PPV", int(m.group(1))), f"FC2-PPV-{m.group(1)}")
    for rx in (HYPHEN_RE, PLAIN_RE):
        for m in rx.finditer(text):
            prefix, num = m.group(1).upper(), m.group(2)
            if prefix in NOT_CODES:
                continue
            if len(num) > 3 and num.startswith("0"):  # zero-padded rips: SSIS00123 -> SSIS-123
                num = str(int(num)).zfill(3)
            return ((prefix, int(num)), f"{prefix}-{num}")
    return None


def is_multipart(basename):
    return bool(PART_RE.search(os.path.splitext(basename or "")[0]))


def scene_code(scene):
    """Code from the primary file name, then its folder, then the scene's code field."""
    files = scene.get("files") or []
    candidates = []
    if files:
        candidates.append(os.path.splitext(files[0].get("basename") or "")[0])
        path = (files[0].get("path") or "").replace("\\", "/")
        candidates.append(path.rsplit("/", 2)[-2] if path.count("/") >= 1 else "")
    candidates.append(scene.get("code"))
    for c in candidates:
        found = code_key(c)
        if found:
            return found
    return None


def pick_match(results, key):
    """Results whose code (or title, when code is empty) is exactly `key`.
    Returns (match or None, candidates)."""
    hits = {}
    for r in results or []:
        found = code_key(r.get("code")) if r.get("code") else code_key(r.get("title"))
        if found and found[0] == key:
            hits.setdefault(r.get("remote_site_id") or id(r), r)
    cands = list(hits.values())
    return (cands[0] if len(cands) == 1 else None), cands


# ---------------------------------------------------------------------------
# Identify options (pure)
# ---------------------------------------------------------------------------
def norm_endpoint(ep):
    return (ep or "").strip().rstrip("/").lower()


def resolve_sources(identify, stash_boxes):
    """Ordered stash-box endpoints from saved Identify defaults; falls back to all
    configured stash-boxes (JavStash first) when no defaults are saved."""
    eps = []
    for src in ((identify or {}).get("sources") or []):
        s = src.get("source") or {}
        ep = s.get("stash_box_endpoint")
        if not ep and s.get("stash_box_index") is not None:
            idx = s["stash_box_index"]
            if 0 <= idx < len(stash_boxes):
                ep = stash_boxes[idx]["endpoint"]
        if ep and ep not in eps:
            eps.append(ep)
    if not eps:
        eps = sorted((b["endpoint"] for b in stash_boxes),
                     key=lambda e: 0 if "javstash" in e.lower() else 1)
    return eps


def resolve_options(identify):
    opts = (identify or {}).get("options") or {}
    fields = {}
    for fo in opts.get("fieldOptions") or []:
        fields[fo["field"]] = {"strategy": fo.get("strategy") or "MERGE",
                               "createMissing": bool(fo.get("createMissing"))}
    genders = opts.get("performerGenders")
    if not genders and opts.get("includeMalePerformers") is False:
        genders = sorted(GENDERS - {"MALE"})
    return {
        "fields": fields,
        "setCoverImage": opts.get("setCoverImage") is not False,
        "setOrganized": bool(opts.get("setOrganized")),
        "genders": set(genders) if genders else None,
        "skipSingleNamePerformers": opts.get("skipSingleNamePerformers") is not False,
    }


def field_opt(options, *names):
    for n in names:
        if n in options["fields"]:
            return options["fields"][n]
    return {"strategy": "MERGE", "createMissing": False}


# ---------------------------------------------------------------------------
# GraphQL
# ---------------------------------------------------------------------------
PLUGIN_SETTINGS_QUERY = """
query PluginSettings($include: [ID!]) { configuration { plugins(include: $include) } }
"""

CONFIG_QUERY = """
query {
  configuration {
    general { stashBoxes { endpoint name } }
    defaults { identify {
      sources { source { stash_box_endpoint stash_box_index scraper_id } }
      options {
        fieldOptions { field strategy createMissing }
        setCoverImage setOrganized includeMalePerformers performerGenders
        skipSingleNamePerformers
      }
    } }
  }
}
"""

SCENES_QUERY = """
query {
  findScenes(filter: { per_page: -1 }) {
    scenes {
      id title code date details director urls organized
      studio { id }
      performers { id }
      tags { id }
      stash_ids { endpoint stash_id }
      files { basename path }
    }
  }
}
"""

SCRAPE_QUERY = """
query Scrape($ep: String!, $q: String!) {
  scrapeSingleScene(source: { stash_box_endpoint: $ep }, input: { query: $q }) {
    title code details director urls date image remote_site_id
    studio { stored_id name urls remote_site_id parent { stored_id } }
    tags { stored_id name }
    performers {
      stored_id name disambiguation gender aliases birthdate country
      urls images remote_site_id
    }
  }
}
"""

FIND_TAG_QUERY = """
query FindTag($name: String!) {
  findTags(tag_filter: { name: { value: $name, modifier: EQUALS } }) { tags { id } }
}
"""

TAG_CREATE = "mutation($input: TagCreateInput!) { tagCreate(input: $input) { id } }"
STUDIO_CREATE = "mutation($input: StudioCreateInput!) { studioCreate(input: $input) { id } }"
PERFORMER_CREATE = "mutation($input: PerformerCreateInput!) { performerCreate(input: $input) { id } }"
SCENE_UPDATE = "mutation($input: SceneUpdateInput!) { sceneUpdate(input: $input) { id } }"
SUBMIT_FINGERPRINTS = """
mutation($input: StashBoxFingerprintSubmissionInput!) { submitStashBoxFingerprints(input: $input) }
"""


# ---------------------------------------------------------------------------
# Applying a match
# ---------------------------------------------------------------------------
class Creator:
    """Finds or creates performers/studios/tags, caching within one run so a
    performer in several matched scenes is created once."""

    def __init__(self, stash, dry_run):
        self.stash, self.dry_run = stash, dry_run
        self.cache = {}
        self.created = {"performers": 0, "studios": 0, "tags": 0}

    def _create(self, kind, key, mutation, field, payload, label):
        if key in self.cache:
            return self.cache[key]
        self.created[kind] += 1
        if self.dry_run:
            log(f"      [DRY] Would create {kind[:-1]} '{label}'")
            new_id = f"new:{key}"
        else:
            new_id = self.stash.call_GQL(mutation, {"input": payload})[field]["id"]
            log(f"      Created {kind[:-1]} '{label}' (id={new_id})")
        self.cache[key] = new_id
        return new_id

    def performer(self, p, endpoint):
        stash_ids = [{"endpoint": endpoint, "stash_id": p["remote_site_id"]}] if p.get("remote_site_id") else []
        payload = {"name": p["name"], "stash_ids": stash_ids}
        if p.get("disambiguation"):
            payload["disambiguation"] = p["disambiguation"]
        aliases = [a.strip() for a in (p.get("aliases") or "").split(",") if a.strip()]
        if aliases:
            payload["alias_list"] = aliases
        gender = (p.get("gender") or "").upper().replace(" ", "_")
        if gender in GENDERS:
            payload["gender"] = gender
        for src, dst in (("birthdate", "birthdate"), ("country", "country")):
            if p.get(src):
                payload[dst] = p[src]
        if p.get("urls"):
            payload["urls"] = p["urls"]
        if p.get("images"):
            payload["image"] = p["images"][0]
        key = ("performer", p.get("remote_site_id") or p["name"])
        return self._create("performers", key, PERFORMER_CREATE, "performerCreate", payload, p["name"])

    def studio(self, s, endpoint):
        payload = {"name": s["name"]}
        if s.get("remote_site_id"):
            payload["stash_ids"] = [{"endpoint": endpoint, "stash_id": s["remote_site_id"]}]
        if s.get("urls"):
            payload["urls"] = s["urls"]
        parent = (s.get("parent") or {}).get("stored_id")
        if parent:
            payload["parent_id"] = parent
        key = ("studio", s.get("remote_site_id") or s["name"])
        return self._create("studios", key, STUDIO_CREATE, "studioCreate", payload, s["name"])

    def tag(self, name):
        key = ("tag", name.lower())
        if key not in self.cache and not self.dry_run:
            found = self.stash.call_GQL(FIND_TAG_QUERY, {"name": name})["findTags"]["tags"]
            if found:
                self.cache[key] = found[0]["id"]
        if key in self.cache:
            return self.cache[key]
        return self._create("tags", key, TAG_CREATE, "tagCreate", {"name": name}, name)


def is_single_name(p):
    return " " not in (p.get("name") or "").strip() and not p.get("disambiguation")


def build_update(scene, match, endpoint, options, creator, match_tag):
    """Return (SceneUpdateInput, [change descriptions]) following Identify's rules:
    IGNORE skips a field, MERGE fills empty single values and unions lists,
    OVERWRITE replaces with the scraped value when one exists."""
    upd = {"id": scene["id"]}
    changes = []

    for field in ("title", "code", "date", "details", "director"):
        new = (match.get(field) or "").strip()
        strategy = field_opt(options, field)["strategy"]
        if not new or strategy == "IGNORE":
            continue
        if strategy == "OVERWRITE" or not (scene.get(field) or "").strip():
            if new != (scene.get(field) or ""):
                upd[field] = new
                changes.append(field)

    fo = field_opt(options, "urls", "url")
    if match.get("urls") and fo["strategy"] != "IGNORE":
        old = scene.get("urls") or []
        new = match["urls"] if fo["strategy"] == "OVERWRITE" else old + [u for u in match["urls"] if u not in old]
        if new != old:
            upd["urls"] = new
            changes.append("urls")

    fo = field_opt(options, "studio")
    s = match.get("studio")
    if s and fo["strategy"] != "IGNORE" and (fo["strategy"] == "OVERWRITE" or not scene.get("studio")):
        sid = s.get("stored_id")
        if not sid and fo["createMissing"]:
            sid = creator.studio(s, endpoint)
        if sid:
            if sid != (scene.get("studio") or {}).get("id"):
                upd["studio_id"] = sid
                changes.append(f"studio '{s['name']}'")
        else:
            changes.append(f"studio '{s['name']}' skipped (not in library, create-missing off)")

    fo = field_opt(options, "performers")
    if fo["strategy"] != "IGNORE":
        ids, skipped = [], []
        for p in match.get("performers") or []:
            gender = (p.get("gender") or "").upper().replace(" ", "_")
            if options["genders"] is not None and gender and gender not in options["genders"]:
                continue
            pid = p.get("stored_id")
            if not pid:
                if fo["createMissing"] and not (options["skipSingleNamePerformers"] and is_single_name(p)):
                    pid = creator.performer(p, endpoint)
                else:
                    skipped.append(p.get("name"))
            if pid:
                ids.append(pid)
        old = [p["id"] for p in scene.get("performers") or []]
        if ids:
            new = ids if fo["strategy"] == "OVERWRITE" else old + [i for i in ids if i not in old]
            if new != old:
                upd["performer_ids"] = new
                changes.append(f"{len(new)} performer(s)")
        if skipped:
            changes.append(f"performers skipped (not in library): {', '.join(skipped)}")

    fo = field_opt(options, "tags")
    old_tags = [t["id"] for t in scene.get("tags") or []]
    tag_ids = []
    if fo["strategy"] != "IGNORE":
        for t in match.get("tags") or []:
            tid = t.get("stored_id") or (creator.tag(t["name"]) if fo["createMissing"] else None)
            if tid:
                tag_ids.append(tid)
    base = tag_ids if (fo["strategy"] == "OVERWRITE" and tag_ids) else old_tags + [i for i in tag_ids if i not in old_tags]
    if match_tag:
        mt = creator.tag(match_tag)
        if mt not in base:
            base = base + [mt]
    if base != old_tags:
        upd["tag_ids"] = base
        changes.append(f"{len(base)} tag(s)")

    fo = field_opt(options, "stash_ids")
    if fo["strategy"] != "IGNORE" and match.get("remote_site_id"):
        old = [{"endpoint": x["endpoint"], "stash_id": x["stash_id"]} for x in scene.get("stash_ids") or []]
        new_id = {"endpoint": endpoint, "stash_id": match["remote_site_id"]}
        keep = [] if fo["strategy"] == "OVERWRITE" else [x for x in old if norm_endpoint(x["endpoint"]) != norm_endpoint(endpoint)]
        upd["stash_ids"] = keep + [new_id]
        changes.append("stash id")

    if options["setCoverImage"] and match.get("image"):
        upd["cover_image"] = match["image"]
        changes.append("cover")
    if options["setOrganized"] and not scene.get("organized"):
        upd["organized"] = True
        changes.append("organized")

    return upd, changes


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def load_settings(stash, plugin_input):
    saved = {}
    try:
        result = stash.call_GQL(PLUGIN_SETTINGS_QUERY, {"include": [PLUGIN_ID]}) or {}
        saved = ((result.get("configuration") or {}).get("plugins") or {}).get(PLUGIN_ID) or {}
    except Exception as e:
        log_warn(f"Could not read plugin settings, using defaults: {e}")
    args = plugin_input.get("args", {}) or {}

    def pick(key):
        value = args.get(key)
        if value is None or (isinstance(value, str) and not value.strip()):
            value = saved.get(key)
        return value

    return {
        "submit_fingerprints": setting_bool(pick("submit_fingerprints"), False),
        "match_tag": first_nonempty(pick("match_tag")) or DEFAULT_MATCH_TAG,
    }


def run(stash, dry_run, settings, sleep=time.sleep):
    cfg = stash.call_GQL(CONFIG_QUERY)["configuration"]
    stash_boxes = (cfg.get("general") or {}).get("stashBoxes") or []
    identify = (cfg.get("defaults") or {}).get("identify")
    sources = resolve_sources(identify, stash_boxes)
    options = resolve_options(identify)
    if not sources:
        log_err("No stash-box configured. Add one under Settings > Metadata Providers.")
        return None
    log(f"Sources (in order): {', '.join(sources)}")

    scenes = stash.call_GQL(SCENES_QUERY)["findScenes"]["scenes"]
    todo = [s for s in scenes if not s.get("stash_ids")]
    log(f"{len(todo)} of {len(scenes)} scene(s) have no stash ID")

    stats = {"matched": [], "ambiguous": [], "not_found": [], "no_code": [], "errors": []}
    search_cache = {}  # code key -> (endpoint, match) or ("ambiguous", cands) or None
    creator = Creator(stash, dry_run)
    to_submit = {}  # endpoint -> [scene ids]

    for idx, scene in enumerate(todo):
        log_progress(idx / max(len(todo), 1))
        basename = ((scene.get("files") or [{}])[0]).get("basename") or f"scene {scene['id']}"
        found = scene_code(scene)
        if not found:
            stats["no_code"].append(basename)
            continue
        key, code = found

        if key not in search_cache:
            result = None
            for ep in sources:
                if search_cache:
                    sleep(SEARCH_DELAY)
                try:
                    results = stash.call_GQL(SCRAPE_QUERY, {"ep": ep, "q": code})["scrapeSingleScene"]
                except Exception as e:
                    log_warn(f"  {code}: search on {ep} failed: {e}")
                    continue
                match, cands = pick_match(results, key)
                if match:
                    result = (ep, match)
                    break
                if len(cands) > 1:
                    result = ("ambiguous", ep, cands)
                    break
            search_cache[key] = result

        result = search_cache[key]
        if result is None:
            stats["not_found"].append(f"{basename} ({code})")
            continue
        if result[0] == "ambiguous":
            titles = "; ".join((c.get("title") or "?")[:40] for c in result[2][:3])
            stats["ambiguous"].append(f"{basename}: {len(result[2])} results for {code} on {result[1]} ({titles})")
            continue

        ep, match = result
        try:
            upd, changes = build_update(scene, match, ep, options, creator, settings["match_tag"])
            log(f"  {basename} -> {code} \"{(match.get('title') or '')[:60]}\" [{ep}]")
            log(f"      sets: {', '.join(changes) or 'nothing new'}")
            if not dry_run and len(upd) > 1:
                stash.call_GQL(SCENE_UPDATE, {"input": upd})
            stats["matched"].append(basename)
            if not is_multipart(basename):
                to_submit.setdefault(ep, []).append(scene["id"])
        except Exception as e:
            log_err(f"  {basename}: update failed: {e}")
            stats["errors"].append(basename)

    if settings["submit_fingerprints"]:
        for ep, ids in to_submit.items():
            if dry_run:
                log(f"[DRY] Would submit fingerprints for {len(ids)} scene(s) to {ep}")
                continue
            try:
                stash.call_GQL(SUBMIT_FINGERPRINTS, {"input": {"scene_ids": ids, "stash_box_endpoint": ep}})
                log(f"Submitted fingerprints for {len(ids)} scene(s) to {ep}")
            except Exception as e:
                log_warn(f"Fingerprint submission to {ep} failed: {e}")

    log("=" * 60)
    log("Summary" + (" (PREVIEW, nothing was written)" if dry_run else ""))
    log(f"  Matched:   {len(stats['matched'])}")
    log(f"  New performers/studios/tags: {creator.created['performers']}/{creator.created['studios']}/{creator.created['tags']}")
    for label, k in (("Ambiguous (skipped)", "ambiguous"), ("Not found", "not_found"),
                     ("No code in filename", "no_code"), ("Errors", "errors")):
        log(f"  {label}: {len(stats[k])}")
        for item in stats[k]:
            log(f"    - {item}")
    log("=" * 60)
    log_progress(1)
    return stats


def main():
    raw = sys.stdin.read()
    try:
        plugin_input = json.loads(raw)
    except Exception:
        plugin_input = {}

    server = plugin_input.get("server_connection", {})
    host = server.get("Host", "localhost")
    if host in ("0.0.0.0", ""):
        host = "localhost"
    conn = {
        "scheme": server.get("Scheme", "http"),
        "host": host,
        "port": server.get("Port", 9999),
        "ApiKey": first_nonempty((plugin_input.get("args") or {}).get("api_key"),
                                 os.environ.get("STASH_API_KEY")),
    }
    # Stash authenticates plugins with a session cookie, not an API key.
    if server.get("SessionCookie"):
        conn["SessionCookie"] = server["SessionCookie"]

    try:
        from stashapi.stashapp import StashInterface
    except ImportError:
        log_err("stashapp-tools is not installed. Run: pip install stashapp-tools")
        print(json.dumps({"output": "error"}))
        sys.exit(1)

    stash = StashInterface(conn)
    dry_run = (plugin_input.get("args") or {}).get("mode", "preview") != "apply"
    log(f"Mode: {'PREVIEW' if dry_run else 'APPLY'}")
    run(stash, dry_run, load_settings(stash, plugin_input))
    print(json.dumps({"output": "ok"}))


if __name__ == "__main__":
    main()
