"""Checks uploads into an external library folder against a throwaway local Immich (compose.test.yml)."""
import base64, hashlib, io, json, os, secrets, subprocess, sys, time, urllib.error, urllib.request, uuid
from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
API = "http://127.0.0.1:22283/api"
token, failed = None, 0

def compose(*args, env=None, check=True, stdin=None):
    r = subprocess.run(["docker", "compose", "-f", os.path.join(HERE, "compose.test.yml"), *args], input=stdin,
                       capture_output=True, env={**os.environ, "MSYS_NO_PATHCONV": "1", **(env or {})})
    if check and r.returncode: raise RuntimeError(r.stderr.decode(errors="replace")[-800:])
    return r.stdout.decode(errors="replace").strip()

def sh(cmd, stdin=None): return compose("exec", "-T", "server", "sh", "-c", cmd, stdin=stdin)
def sql(q): return compose("exec", "-T", "db", "psql", "-U", "postgres", "-d", "immich", "-Atc", q)

def call(method, path, body=None, headers=None, raw=None):
    h = {"Accept": "application/json", **(headers or {})}
    if token: h["Authorization"] = "Bearer " + token
    if body is not None: raw, h["Content-Type"] = json.dumps(body).encode(), "application/json"
    try:
        with urllib.request.urlopen(urllib.request.Request(API + path, raw, h, method=method), timeout=30) as r:
            t = r.read(); return json.loads(t) if t else None
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{method} {path} {e.code} {e.read()[:300]}")

def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(("ok   " if ok else "FAIL ") + name + (f"  [{detail}]" if detail or not ok else ""), flush=True)

def wait(f, seconds=40):
    end = time.time() + seconds
    while time.time() < end:
        v = f()
        if v: return v
        time.sleep(0.5)
    return f()

def idle():
    quiet = 0
    def f():
        nonlocal quiet
        busy = sum(sum(v for k, v in q["statistics"].items() if k in ("active", "waiting", "delayed")) for q in call("GET", "/queues"))
        quiet = 0 if busy else quiet + 1
        return quiet >= 3
    if not wait(f, 90): raise RuntimeError("jobs did not finish")

def ready():
    def f():
        try: return call("GET", "/server/ping")
        except Exception: return None
    if not wait(f, 90): raise RuntimeError("server did not start: " + compose("logs", "--tail", "30", "server"))

def jpg(seed, date="2026:12:27 10:00:00"):
    im = Image.effect_noise((320, 240), 40 + seed).convert("RGB"); ex = Image.Exif()
    ex[306] = date; ex.get_ifd(0x8769)[36867] = date
    b = io.BytesIO(); im.save(b, "JPEG", exif=ex); return b.getvalue()

def upload(data, name):
    b, body = uuid.uuid4().hex, b""
    for k, v in {"fileCreatedAt": "2026-12-27T01:00:00.123Z", "fileModifiedAt": "2026-12-27T01:00:00.123Z", "filename": name}.items():
        body += f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
    body += f'--{b}\r\nContent-Disposition: form-data; name="assetData"; filename="{name}"\r\nContent-Type: application/octet-stream\r\n\r\n'.encode() + data + f"\r\n--{b}--\r\n".encode()
    return call("POST", "/assets", raw=body, headers={"Content-Type": f"multipart/form-data; boundary={b}"})

def scan():
    call("POST", f"/libraries/{lib}/scan"); time.sleep(1); idle()

def rows(where="true"): return sql(f'select count(*) from asset where {where}')
def path_of(i): return sql(f"""select "originalPath" from asset where id='{i}'""")
def put(path, data): sh(f"mkdir -p $(dirname {path}) && cat > {path}", stdin=data)
def has(path): return sh(f"[ -e {path} ] && echo y || echo n") == "y"
def sha(path): return sh(f"sha1sum {path} | cut -d' ' -f1")

compose("down", "-v", "--remove-orphans", check=False)
try:
    compose("up", "-d"); ready()
    pw, mail = secrets.token_urlsafe(16), "test@example.test"
    call("POST", "/auth/admin-sign-up", {"email": mail, "password": pw, "name": "test"})
    r = call("POST", "/auth/login", {"email": mail, "password": pw}); token, me = r["accessToken"], r["userId"]
    c = call("GET", "/system-config")
    c["machineLearning"]["enabled"] = False
    c["storageTemplate"].update(enabled=True, template="{{y}}/{{y}}-{{MM}}-{{dd}}/{{filename}}")
    call("PUT", "/system-config", c)
    put("/mnt/photo/2020/2020-01-01/old.jpg", old := jpg(1, "2020:01:01 10:00:00"))
    lib = call("POST", "/libraries", {"ownerId": me, "name": "Photo", "importPaths": ["/mnt/photo"]})["id"]
    scan(); check("existing photo is registered", rows() == "1", rows())

    compose("up", "-d", env={"UPLOAD_LIBRARY_ID": lib}); os.environ["UPLOAD_LIBRARY_ID"] = lib; time.sleep(2); ready()

    a = jpg(2); ia = upload(a, "IMG_1.jpg")["id"]; idle()
    want = "/mnt/photo/2026/2026-12-27/IMG_1.jpg"
    check("upload lands in the date folder", path_of(ia) == want, path_of(ia))
    check("uploaded bytes are unchanged", has(want) and sha(want) == hashlib.sha1(a).hexdigest())
    check("no copy left behind in /data", sh("find /data/upload /data/library -name '*.jpg' | wc -l") == "0")
    scan(); check("scan does not duplicate the upload", rows() == "2", rows())
    scan(); check("second scan does not either", rows() == "2" and rows('"isOffline"') == "0", rows())
    check("same photo is not accepted twice", upload(a, "again.jpg")["status"] == "duplicate" and rows() == "2")
    chk = call("POST", "/assets/bulk-upload-check", {"assets": [{"id": "x", "checksum": hashlib.sha1(a).hexdigest()}]})
    check("app is told it is already uploaded", chk["results"][0]["action"] == "reject")

    b = jpg(3); ib = upload(b, "IMG_1.jpg")["id"]; idle()
    check("same name gets a new file", path_of(ib) != want and sha(want) == hashlib.sha1(a).hexdigest() and sha(path_of(ib)) == hashlib.sha1(b).hexdigest(), path_of(ib))
    put("/mnt/photo/2026/2026-12-27/CAM_1.jpg", cam := jpg(4)); ic = upload(jpg(5), "CAM_1.jpg")["id"]; idle()
    check("a file placed over SMB is never overwritten", sha("/mnt/photo/2026/2026-12-27/CAM_1.jpg") == hashlib.sha1(cam).hexdigest(), path_of(ic))
    scan(); check("a file placed over SMB is registered once", rows() == "5", rows())

    sh(f"mv {want} /tmp/keep.jpg"); scan()
    check("file deleted over SMB goes to the trash", sql(f"""select "isOffline", "deletedAt" is not null from asset where id='{ia}'""") == "t|t")
    sh(f"cp -p /tmp/keep.jpg {want}"); scan()
    check("putting it back restores it", sql(f"""select "isOffline", "deletedAt" is null from asset where id='{ia}'""") == "f|t")

    sh("mkdir /tmp/away && mv /mnt/photo/* /tmp/away/"); scan()
    check("empty storage does not trash anything", rows('"isOffline" or "deletedAt" is not null') == "0", rows('"isOffline"'))
    iw = upload(jpg(6), "IMG_W.jpg")["id"]; idle()
    check("upload during that stays safe in /data", path_of(iw).startswith("/data/upload/") and has(path_of(iw)), path_of(iw))
    sh("mv /tmp/away/* /mnt/photo/"); call("PUT", "/jobs/storageTemplateMigration", {"command": "start", "force": False}); time.sleep(1); idle()
    check("and moves over once storage is back", path_of(iw) == "/mnt/photo/2026/2026-12-27/IMG_W.jpg", path_of(iw))

    n = int(rows()); ids = []
    for k in range(40):
        ids.append(upload(jpg(100 + k), f"RACE_{k}.jpg")["id"])
        if k % 4 == 0: call("POST", f"/libraries/{lib}/scan")
    idle(); check("uploading while scanning makes no duplicates", rows() == str(n + 40), f"{rows()} of {n + 40}")
    check("and trashes nothing", rows('"isOffline" or "deletedAt" is not null') == "0", rows('"isOffline" or "deletedAt" is not null'))
    scan(); check("still consistent after another scan", rows() == str(n + 40) and rows('"isOffline"') == "0")

    oldid = sql("""select id from asset where "originalPath" like '%/old.jpg'""")
    call("DELETE", "/assets", {"ids": [ib, oldid], "force": False}); pb = path_of(ib); scan()
    check("photos in the trash keep their files", has(pb) and has("/mnt/photo/2020/2020-01-01/old.jpg"))
    call("POST", "/trash/empty"); time.sleep(1); idle(); scan()
    check("emptying the trash removes both files for good", not has(pb) and not has("/mnt/photo/2020/2020-01-01/old.jpg") and rows() == str(n + 38), rows())

    u2 = call("POST", "/admin/users", {"email": "two@example.test", "password": pw, "name": "two"})["id"]
    before = sh("find /mnt/photo -type f | wc -l")
    call("DELETE", f"/admin/users/{u2}", {"force": True}); call("DELETE", f"/libraries/{lib}"); time.sleep(2); idle()
    check("deleting a user and the library keeps every file", sh("find /mnt/photo -type f | wc -l") == before, before)
    compose("rm", "-sf", "server"); left = subprocess.run(["docker", "run", "--rm", "-v", "immich-fork-test_photo:/p", "--entrypoint", "sh", "immich-fork:test", "-c", "find /p -type f | wc -l"], capture_output=True, text=True, env={**os.environ, "MSYS_NO_PATHCONV": "1"}).stdout.strip()
    check("files remain without Immich", left == before, left)
except Exception as e:
    failed += 1; print("ERROR", e); print(compose("logs", "--tail", "25", "server", check=False)[-3000:])
finally:
    if "--keep" not in sys.argv: compose("down", "-v", "--remove-orphans", check=False)
print("failed:", failed); sys.exit(bool(failed))
