import json, collections, threading, http.server, socketserver, os, sqlite3, csv
import hashlib, secrets
from datetime import datetime
from urllib.parse import urlparse, parse_qs
import numpy as np
from sklearn.linear_model import LinearRegression
import paho.mqtt.client as mqtt

# ============ CONFIG ============
BROKER = "127.0.0.1"
PORT = 1883
HTTP_PORT = 8000
INPUT_TOPIC = "smartcampus/sensor"
OUTPUT_TOPIC = "smartcampus/analytics"
STATUS_TOPIC = "smartcampus/status"
RELAY_TOPIC_PREFIX = "smartcampus/relay"
RELAY_STATE_TOPIC_PREFIX = "smartcampus/relay_state"
TEMP_CORRECTION = "auto"

ADMIN_PASSWORD = "admin123"
ADMIN_PASSWORD_HASH = hashlib.sha256(ADMIN_PASSWORD.encode()).hexdigest()
active_tokens = set()
# ================================

DASHBOARD_DIR = os.path.dirname(os.path.abspath(__file__))
DB_FILE = os.path.join(DASHBOARD_DIR, "smartcampus.db")
CSV_FILE = os.path.join(DASHBOARD_DIR, "telemetry_log.csv")

# Per-node buffers for anomaly detection
node_buffers = {}
publish_client = None


def get_buffer(node):
    if node not in node_buffers:
        node_buffers[node] = {
            't': collections.deque(maxlen=30),
            'h': collections.deque(maxlen=30),
            'l': collections.deque(maxlen=30),
        }
    return node_buffers[node]


def verify_admin(token):
    return bool(token) and token in active_tokens


def init_db():
    conn = sqlite3.connect(DB_FILE)
    conn.execute("""CREATE TABLE IF NOT EXISTS telemetry (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
        node TEXT DEFAULT 'ESP8266-A1',
        temperature REAL, humidity REAL, light INTEGER,
        pred_temp REAL, pred_hum REAL, pred_light INTEGER,
        temp_anomaly INTEGER, light_anomaly INTEGER)""")
    try:
        conn.execute("ALTER TABLE telemetry ADD COLUMN node TEXT DEFAULT 'ESP8266-A1'")
    except Exception:
        pass
    conn.execute("CREATE INDEX IF NOT EXISTS idx_ts ON telemetry(ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_node_ts ON telemetry(node, ts)")
    conn.execute("""CREATE TABLE IF NOT EXISTS rules (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        node TEXT NOT NULL, metric TEXT NOT NULL, op TEXT NOT NULL,
        threshold REAL NOT NULL, action_device TEXT NOT NULL,
        action_value TEXT NOT NULL, enabled INTEGER DEFAULT 1,
        created TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS relays (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        node TEXT NOT NULL, device TEXT NOT NULL,
        state TEXT NOT NULL, updated TEXT,
        UNIQUE(node, device))""")
    conn.commit()
    conn.close()


def log_to_db(node, t, h, l, pt, ph, pl, ta, la):
    try:
        conn = sqlite3.connect(DB_FILE, timeout=5)
        conn.execute("INSERT INTO telemetry (ts,node,temperature,humidity,light,pred_temp,pred_hum,pred_light,temp_anomaly,light_anomaly) VALUES (?,?,?,?,?,?,?,?,?,?)",
                     (datetime.now().isoformat(), node, t, h, l, pt, ph, pl, int(ta), int(la)))
        conn.commit()
        conn.close()
    except Exception as e:
        print("[DB Error]", e)


def log_to_csv(node, t, h, l, pt, ph, pl, ta, la):
    try:
        new = not os.path.exists(CSV_FILE)
        with open(CSV_FILE, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["time","node","temperature","humidity","light","pred_temp","pred_hum","pred_light","temp_anomaly","light_anomaly"])
            w.writerow([datetime.now().isoformat(), node, t, h, l, pt, ph, pl, int(ta), int(la)])
    except Exception as e:
        print("[CSV Error]", e)


def update_relay_state(node, device, state):
    try:
        conn = sqlite3.connect(DB_FILE, timeout=5)
        now = datetime.now().isoformat()
        conn.execute("INSERT INTO relays (node, device, state, updated) VALUES (?,?,?,?) "
                     "ON CONFLICT(node, device) DO UPDATE SET state=excluded.state, updated=excluded.updated",
                     (node, device, state, now))
        conn.commit()
        conn.close()
        if publish_client:
            topic = f"{RELAY_STATE_TOPIC_PREFIX}/{node}"
            payload = json.dumps({"node": node, "device": device, "state": state}, separators=(',', ':'))
            publish_client.publish(topic, payload)
            print(f"[STATE] Broadcast {node}/{device} -> {state}")
    except Exception as e:
        print("[Relay DB Error]", e)


def get_relays(node):
    conn = sqlite3.connect(DB_FILE, timeout=5)
    rows = conn.execute("SELECT device, state, updated FROM relays WHERE node=?", (node,)).fetchall()
    conn.close()
    return {r[0]: {"state": r[1], "updated": r[2]} for r in rows}


def get_rules():
    conn = sqlite3.connect(DB_FILE, timeout=5)
    rows = conn.execute("SELECT id,node,metric,op,threshold,action_device,action_value,enabled,created FROM rules").fetchall()
    conn.close()
    return [{"id":r[0],"node":r[1],"metric":r[2],"op":r[3],"threshold":r[4],"action_device":r[5],"action_value":r[6],"enabled":bool(r[7]),"created":r[8]} for r in rows]


def add_rule(node, metric, op, threshold, device, value):
    conn = sqlite3.connect(DB_FILE, timeout=5)
    cur = conn.execute("INSERT INTO rules (node,metric,op,threshold,action_device,action_value,enabled,created) VALUES (?,?,?,?,?,?,1,?)",
                       (node, metric, op, threshold, device, value, datetime.now().isoformat()))
    rid = cur.lastrowid
    conn.commit()
    conn.close()
    return rid


def delete_rule(rid):
    conn = sqlite3.connect(DB_FILE, timeout=5)
    conn.execute("DELETE FROM rules WHERE id=?", (rid,))
    conn.commit()
    conn.close()


def evaluate_rules(node, t, h, l, client):
    rules = get_rules()
    for r in rules:
        if not r["enabled"]:
            continue
        if r["node"] not in (node, "*"):
            continue
        val = {"temperature": t, "humidity": h, "light": l}.get(r["metric"])
        if val is None:
            continue
        op = r["op"]
        th = r["threshold"]
        triggered = (
            (op == ">" and val > th) or (op == "<" and val < th) or
            (op == ">=" and val >= th) or (op == "<=" and val <= th)
        )
        if triggered:
            topic = f"{RELAY_TOPIC_PREFIX}/{node}"
            payload = json.dumps({"device": r["action_device"], "state": r["action_value"]}, separators=(',', ':'))
            client.publish(topic, payload)
            update_relay_state(node, r["action_device"], r["action_value"])
            print(f"[RULE] {node} {r['metric']}{op}{th} -> {r['action_device']}={r['action_value']}")


class DashboardHandler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=DASHBOARD_DIR, **kw)

    def log_message(self, fmt, *a):
        pass

    def do_GET(self):
        p = urlparse(self.path)
        try:
            if p.path == "/api/history":
                return self._api_history(p)
            if p.path == "/api/anomalies":
                return self._api_anomalies(p)
            if p.path == "/api/stats":
                return self._api_stats(p)
            if p.path == "/api/nodes":
                return self._api_nodes()
            if p.path == "/api/export.csv":
                return self._api_csv()
            if p.path == "/api/rules":
                return self._json(get_rules())
            if p.path == "/api/relays":
                return self._api_relays(p)
            if p.path == "/api/session":
                q = parse_qs(p.query)
                tok = q.get("token", [""])[0]
                return self._json({"admin": verify_admin(tok)})
        except Exception as e:
            return self._json({"error": str(e)}, 500)
        return super().do_GET()

    def do_POST(self):
        p = urlparse(self.path)
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length).decode() if length else "{}"
        try:
            data = json.loads(body)
        except Exception:
            return self._json({"error": "invalid json"}, 400)
        try:
            if p.path == "/api/login":
                pw = data.get("password", "")
                if hashlib.sha256(pw.encode()).hexdigest() == ADMIN_PASSWORD_HASH:
                    tok = secrets.token_hex(24)
                    active_tokens.add(tok)
                    print("[AUTH] Admin login OK")
                    return self._json({"ok": True, "token": tok})
                print("[AUTH] Failed login attempt")
                return self._json({"error": "invalid password"}, 401)

            if p.path == "/api/logout":
                tok = data.get("token", "")
                active_tokens.discard(tok)
                return self._json({"ok": True})

            if p.path == "/api/relay":
                if not verify_admin(data.get("token", "")):
                    return self._json({"error": "admin auth required"}, 401)
                node = data["node"]
                dev = data["device"]
                st = data["state"]
                topic = f"{RELAY_TOPIC_PREFIX}/{node}"
                payload = json.dumps({"device": dev, "state": st}, separators=(',', ':'))
                publish_client.publish(topic, payload)
                update_relay_state(node, dev, st)
                return self._json({"ok": True})

            if p.path == "/api/rules":
                if not verify_admin(data.get("token", "")):
                    return self._json({"error": "admin auth required"}, 401)
                rid = add_rule(data["node"], data["metric"], data["op"],
                               float(data["threshold"]), data["device"], data["value"])
                return self._json({"ok": True, "id": rid})

        except Exception as e:
            return self._json({"error": str(e)}, 500)
        return self._json({"error": "not found"}, 404)

    def do_DELETE(self):
        p = urlparse(self.path)
        q = parse_qs(p.query)
        if p.path == "/api/rules":
            tok = q.get("token", [""])[0]
            if not verify_admin(tok):
                return self._json({"error": "admin auth required"}, 401)
            rid = int(q.get("id", ["0"])[0])
            if rid:
                delete_rule(rid)
                return self._json({"ok": True})
        self._json({"error": "not found"}, 404)

    def _json(self, obj, s=200):
        b = json.dumps(obj, default=str).encode()
        self.send_response(s)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _api_nodes(self):
        conn = sqlite3.connect(DB_FILE, timeout=5)
        rows = conn.execute("SELECT node, MAX(ts), COUNT(*) FROM telemetry GROUP BY node").fetchall()
        conn.close()
        result = []
        for node, last_ts, cnt in rows:
            age_s = (datetime.now() - datetime.fromisoformat(last_ts)).total_seconds() if last_ts else 9999
            result.append({"node": node, "last": last_ts, "count": cnt, "online": age_s < 10})
        return self._json(result)

    def _api_history(self, p):
        q = parse_qs(p.query)
        node = q.get("node", ["*"])[0]
        hours = int(q.get("hours", ["24"])[0])
        limit = int(q.get("limit", ["1000"])[0])
        conn = sqlite3.connect(DB_FILE, timeout=5)
        if node == "*":
            rows = conn.execute("SELECT ts,temperature,humidity,light,pred_temp,pred_hum,pred_light FROM telemetry WHERE ts >= datetime('now', ?) ORDER BY ts ASC LIMIT ?",
                                (f"-{hours} hours", limit)).fetchall()
        else:
            rows = conn.execute("SELECT ts,temperature,humidity,light,pred_temp,pred_hum,pred_light FROM telemetry WHERE node=? AND ts >= datetime('now', ?) ORDER BY ts ASC LIMIT ?",
                                (node, f"-{hours} hours", limit)).fetchall()
        conn.close()
        cols = ["ts","temperature","humidity","light","pred_temp","pred_hum","pred_light"]
        return self._json([dict(zip(cols, r)) for r in rows])

    def _api_anomalies(self, p):
        q = parse_qs(p.query)
        node = q.get("node", ["*"])[0]
        conn = sqlite3.connect(DB_FILE, timeout=5)
        if node == "*":
            rows = conn.execute("SELECT ts,temperature,humidity,light,temp_anomaly,light_anomaly FROM telemetry WHERE temp_anomaly=1 OR light_anomaly=1 ORDER BY ts DESC LIMIT 50").fetchall()
        else:
            rows = conn.execute("SELECT ts,temperature,humidity,light,temp_anomaly,light_anomaly FROM telemetry WHERE node=? AND (temp_anomaly=1 OR light_anomaly=1) ORDER BY ts DESC LIMIT 50", (node,)).fetchall()
        conn.close()
        cols = ["ts","temperature","humidity","light","temp_anomaly","light_anomaly"]
        return self._json([dict(zip(cols, r)) for r in rows])

    def _api_stats(self, p):
        q = parse_qs(p.query)
        node = q.get("node", ["*"])[0]
        conn = sqlite3.connect(DB_FILE, timeout=5)
        if node == "*":
            row = conn.execute("SELECT COUNT(*),AVG(temperature),MIN(temperature),MAX(temperature),AVG(humidity),MIN(humidity),MAX(humidity),AVG(light),MIN(light),MAX(light),SUM(temp_anomaly),SUM(light_anomaly) FROM telemetry").fetchone()
        else:
            row = conn.execute("SELECT COUNT(*),AVG(temperature),MIN(temperature),MAX(temperature),AVG(humidity),MIN(humidity),MAX(humidity),AVG(light),MIN(light),MAX(light),SUM(temp_anomaly),SUM(light_anomaly) FROM telemetry WHERE node=?", (node,)).fetchone()
        conn.close()
        keys = ["count","t_avg","t_min","t_max","h_avg","h_min","h_max","l_avg","l_min","l_max","t_anomalies","l_anomalies"]
        return self._json(dict(zip(keys, row)))

    def _api_relays(self, p):
        q = parse_qs(p.query)
        node = q.get("node", ["ESP8266-A1"])[0]
        return self._json(get_relays(node))

    def _api_csv(self):
        if not os.path.exists(CSV_FILE):
            return self._json({"error": "no data"}, 404)
        with open(CSV_FILE, "rb") as f:
            d = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "text/csv")
        self.send_header("Content-Disposition", 'attachment; filename="smartcampus.csv"')
        self.send_header("Content-Length", str(len(d)))
        self.end_headers()
        self.wfile.write(d)


def start_http():
    os.chdir(DASHBOARD_DIR)
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("0.0.0.0", HTTP_PORT), DashboardHandler) as httpd:
        print("[HTTP] Console on port " + str(HTTP_PORT))
        httpd.serve_forever()


def correct_temperature(raw):
    if TEMP_CORRECTION == "none":
        return float(raw)
    if isinstance(TEMP_CORRECTION, (int, float)):
        return float(raw) * float(TEMP_CORRECTION)
    if TEMP_CORRECTION == "div10":
        return float(raw) / 10.0
    if TEMP_CORRECTION == "f2c":
        return (float(raw) - 32.0) * 5.0 / 9.0
    r = float(raw)
    if r > 200:
        return r / 10.0
    if r > 60:
        return (r - 32.0) * 5.0 / 9.0
    return r


def detect_anomaly(val, hist, min_d=1.5, z=3.0):
    if len(hist) < 8:
        return False
    m = float(np.mean(hist))
    s = float(np.std(hist))
    d = abs(float(val) - m)
    if d < min_d:
        return False
    if s < 0.3:
        return bool(d >= min_d)
    return bool((d / s) > z)


def predict_next(hist):
    if len(hist) < 5:
        return float(hist[-1]) if hist else 0.0
    x = np.arange(len(hist)).reshape(-1, 1)
    y = np.array(hist)
    model = LinearRegression().fit(x, y)
    return float(np.round(float(model.predict(np.array([[len(hist)]]))[0]), 1))


def on_connect(client, ud, flags, rc, props=None):
    print("[MQTT] Subscribed to " + INPUT_TOPIC)
    client.subscribe(INPUT_TOPIC)


def on_message(client, ud, msg):
    try:
        d = json.loads(msg.payload.decode())
        node = str(d.get("node", "ESP8266-A1"))
        t = correct_temperature(d.get("temperature", 0.0))
        h = float(d.get("humidity", 0.0))
        l = int(d.get("light", 0))
        if t < -50 or t > 100 or h < 0 or h > 100:
            return

        buf = get_buffer(node)
        ta = detect_anomaly(t, buf['t'], 1.8, 3.0)
        la = detect_anomaly(l, buf['l'], 150, 2.8)
        buf['t'].append(t)
        buf['h'].append(h)
        buf['l'].append(l)

        pt = predict_next(buf['t'])
        ph = predict_next(buf['h'])
        pl = int(predict_next(buf['l']))

        enriched = {
            "node": node,
            "temperature": float(round(t, 2)),
            "humidity": float(round(h, 2)),
            "light": int(l),
            "predicted_temp": float(pt),
            "predicted_hum": float(ph),
            "predicted_light": int(pl),
            "temp_anomaly": bool(ta),
            "light_anomaly": bool(la),
            "ts": datetime.now().isoformat(),
        }
        client.publish(OUTPUT_TOPIC, json.dumps(enriched))
        log_to_db(node, t, h, l, pt, ph, pl, ta, la)
        log_to_csv(node, t, h, l, pt, ph, pl, ta, la)
        try:
            evaluate_rules(node, t, h, l, client)
        except Exception as e:
            print("[Rules Error]", e)
        if ta or la:
            print(f"[ALERT] {node} T={round(t,1)} H={round(h,1)} L={l}")
    except Exception as e:
        print("[Engine Error]", e)


if __name__ == "__main__":
    init_db()
    threading.Thread(target=start_http, daemon=True).start()
    publish_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    publish_client.on_connect = on_connect
    publish_client.on_message = on_message
    publish_client.connect(BROKER, PORT, 60)
    print("[MQTT] Connecting...")
    print(f"[AUTH] Admin password: {ADMIN_PASSWORD}  (change in code)")
    publish_client.loop_forever()