"""Checks uploads into an external library folder against a throwaway local Immich (compose.test.yml)."""
import base64, hashlib, http.client, io, json, os, secrets, subprocess, sys, time, urllib.error, urllib.request, uuid
from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
PART = next((a for a in sys.argv[1:] if a in ("uploads", "files", "trash")), "uploads")  # three independent parts, can run at the same time
PORT = {"uploads": 22283, "files": 22284, "trash": 22285}[PART]
PROJECT = f"immich-fork-test-{PART}"
os.environ["TEST_PORT"] = str(PORT)
API = f"http://127.0.0.1:{PORT}/api"

read_status = http.client.HTTPResponse._read_status
def skip_interim(self):
    while (status := read_status(self))[1] == 104: http.client._read_headers(self.fp)
    return status
http.client.HTTPResponse._read_status = skip_interim
token, failed = None, 0

def compose(*args, env=None, check=True, stdin=None):
    r = subprocess.run(["docker", "compose", "-p", PROJECT, "-f", os.path.join(HERE, "compose.test.yml"), *args], input=stdin,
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

def tif(date, model):
    im = Image.effect_noise((200, 150), 50).convert("RGB"); ex = Image.Exif(); ex[272] = model; ex[306] = date; ex.get_ifd(0x8769)[36867] = date
    b = io.BytesIO(); im.save(b, "TIFF", exif=ex); return b.getvalue()

def jpg(seed, date="2026:12:27 10:00:00", model=None):
    im = Image.effect_noise((320, 240), 40 + seed).convert("RGB"); ex = Image.Exif()
    ex[306] = date; ex.get_ifd(0x8769)[36867] = date
    if model: ex[272] = model
    b = io.BytesIO(); im.save(b, "JPEG", exif=ex); return b.getvalue()

def upload(data, name, **extra):
    b, body = uuid.uuid4().hex, b""
    for k, v in {"fileCreatedAt": "2026-12-27T01:00:00.123Z", "fileModifiedAt": "2026-12-27T01:00:00.123Z", "filename": name, **extra}.items():
        body += f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
    body += f'--{b}\r\nContent-Disposition: form-data; name="assetData"; filename="{name}"\r\nContent-Type: application/octet-stream\r\n\r\n'.encode() + data + f"\r\n--{b}--\r\n".encode()
    return call("POST", "/assets", raw=body, headers={"Content-Type": f"multipart/form-data; boundary={b}"})

def send(data, name, first=None):
    """resumable upload, as used by the phone app; sends only the first bytes in the first request when given"""
    sha1 = base64.b64encode(hashlib.sha1(data).digest()).decode(); part = data[:first] if first else data
    h = {"Content-Type": "application/octet-stream", "Upload-Draft-Interop-Version": "8", "Upload-Complete": "?0" if first else "?1",
         "Upload-Length": str(len(data)), "Repr-Digest": f"sha=:{sha1}:",
         "x-immich-asset-data": f'original-file-name="{name}", file-created-at="2026-12-27T01:00:00.123Z", file-modified-at="2026-12-27T01:00:00.123Z"'}
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30); c.request("POST", "/api/uploads", part, {**h, "Authorization": "Bearer " + token})
    r = c.getresponse(); t, loc = r.read(), r.getheader("Location")
    if r.status == 201:
        c.request("PATCH", loc, data[first:], {"Authorization": "Bearer " + token, "Content-Type": "application/partial-upload", "Upload-Draft-Interop-Version": "8", "Upload-Complete": "?1", "Upload-Offset": str(first)})
        r = c.getresponse(); t = r.read()
    if r.status != 200: raise RuntimeError(f"resumable upload {r.status} {t[:300]}")
    return json.loads(t)

def known_to_app(data):
    r = call("POST", "/assets/bulk-upload-check", {"assets": [{"id": "x", "checksum": hashlib.sha1(data).hexdigest()}]})
    return r["results"][0]["action"] == "reject"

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

    check("before that it is identified by its path", sql('select "checksumAlgorithm" from asset') == "sha1-path")
    scan(); check("then by its content", sql("""select encode(checksum, 'hex') from asset""") == hashlib.sha1(old).hexdigest() and rows() == "1")
    check("app is told an existing photo is already there", known_to_app(old))
    check("uploading an existing photo keeps one (web)", upload(old, "fromweb.jpg")["status"] == "duplicate" and rows() == "1")
    check("uploading an existing photo keeps one (app)", send(old, "fromapp.jpg")["status"] == "duplicate" and rows() == "1")
    check("and writes no file", sh("find /mnt/photo /data/upload /data/library -name '*.jpg' | wc -l") == "1")

    if PART == "files":
        ph = jpg(7); ip = send(ph, "PHONE.jpg", 5000)["id"]; idle()
        check("interrupted app upload lands in the date folder", path_of(ip) == "/mnt/photo/2026/2026-12-27/PHONE.jpg" and sha(path_of(ip)) == hashlib.sha1(ph).hexdigest(), path_of(ip))
        sh("mkdir -p /mnt/photo/2026/moved && mv /mnt/photo/2026/2026-12-27/PHONE.jpg /mnt/photo/2026/moved/New.jpg"); scan()
        check("a file moved over SMB stays the same photo", path_of(ip) == "/mnt/photo/2026/moved/New.jpg" and rows() == "2" and rows('"isOffline" or "deletedAt" is not null') == "0", path_of(ip))
        call("DELETE", "/assets", {"ids": [ip], "force": True}); time.sleep(1); idle(); check("a moved photo can be deleted", rows() == "1" and not has("/mnt/photo/2026/moved/New.jpg"))

        put("/mnt/photo/2021/x.jpg", tw := jpg(8)); put("/mnt/photo/2021/y.jpg", tw); scan()
        check("two copies that already exist are both shown", rows() == "3", rows())
        before = sql('select max("updatedAt") from asset'); scan()
        check("and are not processed again at every scan", sql('select max("updatedAt") from asset') == before and rows() == "3")
        put("/mnt/photo/2021/y.jpg", ed := jpg(9)); scan()
        check("an edited file is identified by its new content", known_to_app(ed) and known_to_app(tw) and rows() == "3")
        call("DELETE", "/assets", {"ids": sql("""select string_agg(id::text, ',') from asset where "originalPath" like '%/2021/%'""").split(","), "force": True}); time.sleep(1); idle()

        sh("ffmpeg -v error -f lavfi -i testsrc=d=1:s=160x120 -metadata creation_time=2026-12-27T01:00:00Z -pix_fmt yuv420p /tmp/m.mov")
        mov = base64.b64decode(sh("base64 -w0 /tmp/m.mov")); im = upload(mov, "LIVE.mov")["id"]; il = upload(jpg(10), "LIVE.jpg", livePhotoVideoId=im)["id"]; idle(); scan()
        check("both parts of a live photo are stored together", path_of(il).startswith("/mnt/photo/2026/") and path_of(im).rsplit("/", 1)[0] == path_of(il).rsplit("/", 1)[0], path_of(im))
        check("and stay one item", rows() == "3" and rows(f"""id='{im}' and visibility='hidden'""") == "1", rows())
        call("DELETE", "/assets", {"ids": [il], "force": True}); time.sleep(1); idle(); check("deleting it removes both parts", rows() == "1" and sh("find /mnt/photo -name 'LIVE*' -not -path '*/.recycle/*' | wc -l") == "0", rows())
    elif PART == "trash":
        P, T = "/mnt/photo/2020/2020-01-01/old.jpg", "/mnt/photo/.recycle/2020/2020-01-01/old.jpg"; io_ = sql("select id from asset"); h = hashlib.sha1(old).hexdigest()
        state = lambda i=io_: sql(f"""select status, "isOffline", "deletedAt" is not null from asset where id='{i}'""")
        trash = lambda *i: (call("DELETE", "/assets", {"ids": list(i), "force": False}), time.sleep(1), idle())
        restore = lambda *i: (call("POST", "/trash/restore/assets", {"ids": list(i)}), time.sleep(1), idle())
        m0 = sh(f"stat -c %Y {P}"); trash(io_)
        check("trashing moves the file to the share's trash", not has(P) and sha(T) == h and state() == "trashed|t|t", state())
        scan(); check("a scan leaves it there", state() == "trashed|t|t" and rows() == "1", state())
        restore(io_); check("restoring moves it back unchanged", sha(P) == h and not has(T) and state() == "active|f|f" and sh(f"stat -c %Y {P}") == m0, state())
        sh(f"mkdir -p $(dirname {T}) && mv {P} {T}"); scan()
        check("a file deleted over SMB is in the trash of Immich", state() == "trashed|t|t", state())
        restore(io_); check("and can be restored in Immich", sha(P) == h and state() == "active|f|f", state())
        put(T, jpg(3)); trash(io_)
        check("another file in the trash is not overwritten", sha(T.replace("old.jpg", "'Copy #1 of old.jpg'")) == h and sha(T) != h)
        call("POST", "/trash/restore"); time.sleep(1); idle()
        check("restoring everything picks the right one", sha(P) == h and sha(T) != h and state() == "active|f|f", state())
        trash(io_); sh(f"mv {T.replace('old.jpg', chr(39) + 'Copy #1 of old.jpg' + chr(39))} {P}"); scan()
        check("moving it back over SMB restores it too", state() == "active|f|f", state())
        trash(io_); sh(f"mv {T.replace('old.jpg', chr(39) + 'Copy #1 of old.jpg' + chr(39))} /tmp/gone.jpg"); restore(io_)
        check("a file that is gone from both stays in the trash", state() == "trashed|t|t", state()); sh(f"mv /tmp/gone.jpg {P}"); scan()

        D = "/mnt/photo/2024/2024-05-05"
        put(f"{D}/A1.jpg", jpg(4, "2024:05:05 10:00:00", "CAM")); put(f"{D}/A1.tif", tif("2024:05:05 10:00:00", "CAM"))
        put(f"{D}/f100.jpg", jpg(5, "2024:05:05 11:00:00", "CAM")); put(f"{D}/f200.tif", tif("2024:05:05 11:00:00", "CAM"))
        for k in (1, 2): put(f"{D}/b{k}.jpg", jpg(6 + k, "2024:05:05 12:00:00", "CAM")); put(f"{D}/r{k}.tif", tif("2024:05:05 12:00:00", "CAM"))
        sh(f"E=$(find -L /usr/src/app/server/node_modules /usr/src/app/node_modules -path '*exiftool-vendored.pl/bin/exiftool' 2>/dev/null | head -1); cd {D} && for f in *.tif *.jpg; do perl $E -q -overwrite_original '-DateTimeOriginal<ModifyDate' $f; done")
        scan(); scan(); sid = lambda n: sql(f"""select a.id from asset a where a."originalPath"='{D}/{n}'""")
        st = sql("""select string_agg(split_part(p."originalPath",'/',6) || '+' || split_part(o."originalPath",'/',6), ',' order by p."originalPath") from stack s join asset p on p.id=s."primaryAssetId" join asset o on o."stackId"=s.id and o.id<>p.id""")
        check("RAW files are stacked under their photo, unclear ones are not", st == "A1.jpg+A1.tif,f100.jpg+f200.tif", st)
        s0 = sql("select string_agg(id::text, ',' order by id) from stack"); scan(); check("stacks are made once", s0 == sql("select string_agg(id::text, ',' order by id) from stack"))
        x = sid("f100.jpg"); trash(x); check("the RAW file is trashed with its photo", sh(f"ls {D} | grep -c '^f'; true") == "0")
        restore(x); check("and restored with it", sh(f"ls {D} | grep -c '^f'") == "2" and rows('"deletedAt" is not null') == "0")
        call("DELETE", "/assets", {"ids": [x], "force": True}); time.sleep(1); idle()
        check("permanent deletion also leaves both in the share's trash", sh(f"ls {D} | grep -c '^f'; true") == "0" and sh(f"ls {D.replace('photo', 'photo/.recycle')} | grep -c '^f'") == "2" and rows("""status='deleted'""") == "0")
        for k in range(120): put(f"/mnt/photo/2023/2023-03-03/n{k}.jpg", jpg(100 + k))
        for _ in range(4): call("POST", f"/libraries/{lib}/scan"); time.sleep(0.4)
        time.sleep(1); idle()
        check("overlapping scans register a file once", sql("""select count(*), count(distinct "originalPath"), count(*) filter (where "checksumAlgorithm" = 'sha1') from asset where "originalPath" like '%/n%.jpg'""") == "120|120|120", sql("""select count(*), count(distinct "originalPath") from asset where "originalPath" like '%/n%.jpg'"""))
    else:
        a = jpg(2); ia = upload(a, "IMG_1.jpg")["id"]; idle()
        want = "/mnt/photo/2026/2026-12-27/IMG_1.jpg"
        check("upload lands in the date folder", path_of(ia) == want, path_of(ia))
        check("uploaded bytes are unchanged", has(want) and sha(want) == hashlib.sha1(a).hexdigest())
        check("no copy left behind in /data", sh("find /data/upload /data/library -name '*.jpg' | wc -l") == "0")
        scan(); check("scan does not duplicate the upload", rows() == "2", rows())
        scan(); check("second scan does not either", rows() == "2" and rows('"isOffline"') == "0", rows())
        check("same photo is not accepted twice", upload(a, "again.jpg")["status"] == "duplicate" and rows() == "2")
        check("app is told it is already uploaded", known_to_app(a))

        b = jpg(3); ib = upload(b, "IMG_1.jpg")["id"]; idle()
        check("same name gets a new file", path_of(ib) != want and sha(want) == hashlib.sha1(a).hexdigest() and sha(path_of(ib)) == hashlib.sha1(b).hexdigest(), path_of(ib))
        put("/mnt/photo/2026/2026-12-27/CAM_1.jpg", cam := jpg(4)); ic = upload(jpg(5), "CAM_1.jpg")["id"]; idle()
        check("a file placed over SMB is never overwritten", sha("/mnt/photo/2026/2026-12-27/CAM_1.jpg") == hashlib.sha1(cam).hexdigest(), path_of(ic))
        scan(); check("a file placed over SMB is registered once", rows() == "5", rows())

        check("a file placed over SMB is not uploaded again", upload(cam, "cam.jpg")["status"] == "duplicate" and rows() == "5")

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
        check("photos in the trash leave the folder", not has(pb) and has(pb.replace("/mnt/photo", "/mnt/photo/.recycle")) and has("/mnt/photo/.recycle/2020/2020-01-01/old.jpg") and not has("/mnt/photo/2020/2020-01-01/old.jpg"))
        call("POST", "/trash/empty"); time.sleep(1); idle(); scan()
        check("emptying the trash removes them from Immich, the share keeps them for its own purge", not has(pb) and has("/mnt/photo/.recycle/2020/2020-01-01/old.jpg") and rows() == str(n + 38), rows())

    check("all files are regular library files", rows('"isExternal" and "libraryId" is not null') == rows() and rows("\"checksumAlgorithm\"='sha1-path'") == "0")
    errors = [l for l in compose("logs", "server").splitlines() if ("ERROR" in l or "FATAL" in l) and "is empty" not in l and "unavailable or empty" not in l]
    check("no unexpected server errors", not errors, "\n".join(errors[:5]))
    u2 = call("POST", "/admin/users", {"email": "two@example.test", "password": pw, "name": "two"})["id"]
    before = sh("find /mnt/photo -type f | wc -l")
    call("DELETE", f"/admin/users/{u2}", {"force": True}); call("DELETE", f"/libraries/{lib}"); time.sleep(2); idle()
    check("deleting a user and the library keeps every file", sh("find /mnt/photo -type f | wc -l") == before, before)
    compose("rm", "-sf", "server"); left = subprocess.run(["docker", "run", "--rm", "-v", f"{PROJECT}_photo:/p", "--entrypoint", "sh", "immich-fork:test", "-c", "find /p -type f | wc -l"], capture_output=True, text=True, env={**os.environ, "MSYS_NO_PATHCONV": "1"}).stdout.strip()
    check("files remain without Immich", left == before, left)
except Exception as e:
    failed += 1; print("ERROR", e); print(compose("logs", "--tail", "25", "server", check=False)[-3000:])
finally:
    if "--keep" not in sys.argv: compose("down", "-v", "--remove-orphans", check=False)
print("failed:", failed); sys.exit(bool(failed))
