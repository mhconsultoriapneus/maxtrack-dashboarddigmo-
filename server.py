# -*- coding: utf-8 -*-
"""
Digmo Dashboard - Consumer RabbitMQ ao vivo
Mesmo visual do relatorio de jornadas, mas em tempo real
"""
import json, threading, time, logging, os
from datetime import datetime, date
from zoneinfo import ZoneInfo
from flask import Flask, jsonify, request, Response
from flask_cors import CORS
try:
    import pika
    PIKA_OK = True
except ImportError:
    PIKA_OK = False
try:
    import psycopg2
    import psycopg2.extras
    PG_OK = True
except ImportError:
    PG_OK = False

BR_TZ = ZoneInfo("America/Sao_Paulo")

RABBIT_HOST  = os.environ.get("RABBIT_HOST",  "amqp.denox.com.br")
RABBIT_PORT  = int(os.environ.get("RABBIT_PORT", "5672"))
RABBIT_USER  = os.environ.get("RABBIT_USER",  "externo_klabin_Digmo")
RABBIT_PASS  = os.environ.get("RABBIT_PASS",  "ccc8e6620c2c48e1b0e47817022034d7")
RABBIT_VHOST = os.environ.get("RABBIT_VHOST", "/")
RABBIT_QUEUE = os.environ.get("RABBIT_QUEUE", "externo_klabin_Digmo")
DATABASE_URL = os.environ.get("DATABASE_URL", "")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

def get_db():
    if DATABASE_URL and PG_OK:
        conn = psycopg2.connect(DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)
        return conn, "pg"
    import sqlite3
    conn = sqlite3.connect("/tmp/digmo.db", timeout=10)
    conn.row_factory = sqlite3.Row
    return conn, "sqlite"

def now_br():
    return datetime.now(BR_TZ).strftime("%Y-%m-%d %H:%M:%S")

def today_br():
    return datetime.now(BR_TZ).strftime("%Y-%m-%d")

def init_db():
    conn, dbtype = get_db()
    c = conn.cursor()
    if dbtype == "pg":
        c.execute("""
            CREATE TABLE IF NOT EXISTS digmo_jornadas (
                id SERIAL PRIMARY KEY,
                driver_id TEXT NOT NULL,
                driver_name TEXT NOT NULL,
                cpf TEXT,
                placa TEXT,
                frota TEXT,
                veiculo TEXT,
                inicio TEXT,
                fim TEXT,
                duracao_ms BIGINT,
                dir_ms BIGINT DEFAULT 0,
                fora_ms BIGINT DEFAULT 0,
                ref_inicio TEXT,
                ref_fim TEXT,
                ref_ms BIGINT DEFAULT 0,
                status TEXT DEFAULT 'Em andamento',
                updated_at TEXT DEFAULT NOW()::TEXT
            );
            CREATE TABLE IF NOT EXISTS digmo_periodos (
                id SERIAL PRIMARY KEY,
                jornada_id INTEGER NOT NULL,
                driver_id TEXT NOT NULL,
                driver_name TEXT,
                placa TEXT,
                frota TEXT,
                macro TEXT NOT NULL,
                local TEXT,
                inicio TEXT NOT NULL,
                fim TEXT,
                duracao_ms BIGINT
            );
            CREATE TABLE IF NOT EXISTS digmo_estado (
                driver_id TEXT PRIMARY KEY,
                driver_name TEXT, cpf TEXT,
                placa TEXT, frota TEXT, veiculo TEXT,
                macro_atual TEXT, local_atual TEXT,
                latitude REAL, longitude REAL,
                macro_inicio TEXT,
                jornada_id INTEGER,
                jornada_inicio TEXT,
                periodo_id INTEGER,
                ultima_msg TEXT,
                duration_secs INTEGER DEFAULT 0,
                speed INTEGER DEFAULT 0,
                fuel INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_dj_driver ON digmo_jornadas(driver_id);
            CREATE INDEX IF NOT EXISTS idx_dj_status ON digmo_jornadas(status);
            CREATE INDEX IF NOT EXISTS idx_dp_jornada ON digmo_periodos(jornada_id);
            CREATE INDEX IF NOT EXISTS idx_dp_driver ON digmo_periodos(driver_id);
        """)
        # Migration
        for col in ["dir_ms BIGINT DEFAULT 0","fora_ms BIGINT DEFAULT 0",
                    "ref_inicio TEXT","ref_fim TEXT","ref_ms BIGINT DEFAULT 0"]:
            col_name = col.split()[0]
            try:
                c.execute(f"ALTER TABLE digmo_jornadas ADD COLUMN {col}")
                conn.commit()
            except: conn.rollback()
        for col in ["duration_secs INTEGER DEFAULT 0","speed INTEGER DEFAULT 0","fuel INTEGER DEFAULT 0"]:
            col_name = col.split()[0]
            try:
                c.execute(f"ALTER TABLE digmo_estado ADD COLUMN {col}")
                conn.commit()
            except: conn.rollback()
    else:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS digmo_jornadas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                driver_id TEXT NOT NULL, driver_name TEXT NOT NULL,
                cpf TEXT, placa TEXT, frota TEXT, veiculo TEXT,
                inicio TEXT, fim TEXT, duracao_ms INTEGER,
                dir_ms INTEGER DEFAULT 0, fora_ms INTEGER DEFAULT 0,
                ref_inicio TEXT, ref_fim TEXT, ref_ms INTEGER DEFAULT 0,
                status TEXT DEFAULT 'Em andamento',
                updated_at TEXT DEFAULT (datetime('now','localtime'))
            );
            CREATE TABLE IF NOT EXISTS digmo_periodos (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                jornada_id INTEGER NOT NULL, driver_id TEXT NOT NULL,
                driver_name TEXT, placa TEXT, frota TEXT,
                macro TEXT NOT NULL, local TEXT,
                inicio TEXT NOT NULL, fim TEXT, duracao_ms INTEGER
            );
            CREATE TABLE IF NOT EXISTS digmo_estado (
                driver_id TEXT PRIMARY KEY, driver_name TEXT, cpf TEXT,
                placa TEXT, frota TEXT, veiculo TEXT,
                macro_atual TEXT, local_atual TEXT, latitude REAL, longitude REAL,
                macro_inicio TEXT, jornada_id INTEGER, jornada_inicio TEXT,
                periodo_id INTEGER, ultima_msg TEXT,
                duration_secs INTEGER DEFAULT 0, speed INTEGER DEFAULT 0, fuel INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_dj_driver ON digmo_jornadas(driver_id);
            CREATE INDEX IF NOT EXISTS idx_dp_jornada ON digmo_periodos(jornada_id);
        """)
    conn.commit(); conn.close()
    log.info("Banco Digmo inicializado")

def extrair(p):
    report = p.get("newReportData") or {}
    users  = report.get("user") or []
    user   = users[0] if users else {}
    driver_name = user.get("userName") or ""
    driver_cpf  = str(user.get("userCpf") or "")
    driver_id   = driver_cpf if driver_cpf else str(p.get("deviceID") or "SEM_ID")
    cdata  = p.get("customerData") or {}
    placa  = cdata.get("plate") or ""
    frota  = cdata.get("fleetId") or ""
    modelo = cdata.get("deviceModel") or ""
    veiculo = f"{modelo} {frota}".strip()
    operational = report.get("operational") or p.get("operational") or {}
    macro = (operational.get("actualOperationalLabel") or
             operational.get("actualoperationallabel") or "")
    if not macro:
        try:
            actions = report.get("events", {}).get("actions", [])
            if actions: macro = actions[0].get("platformData", {}).get("name") or ""
        except: pass
    if not macro:
        evt = p.get("event") or {}
        macro = evt.get("name") or evt.get("desc") or ""
    if not macro: macro = "Evento"
    pos_list = report.get("positionInfo") or []
    pos  = pos_list[0] if pos_list else {}
    addr = pos.get("addressInfo") or {}
    if not addr:
        addr = (p.get("position") or {}).get("addressInfo") or {}
    local = ", ".join(filter(None,[addr.get("street",""),addr.get("county","")]))
    lat_raw = pos.get("latitude"); lon_raw = pos.get("longitude")
    lat = lat_raw/10_000_000 if lat_raw else ((p.get("position") or {}).get("lat"))
    lon = lon_raw/10_000_000 if lon_raw else ((p.get("position") or {}).get("lon"))
    dt_unix = report.get("dateTime") or p.get("startDate") or p.get("createDate")
    if dt_unix and isinstance(dt_unix,(int,float)) and dt_unix>1_000_000_000:
        ts = datetime.fromtimestamp(dt_unix, tz=BR_TZ).strftime("%Y-%m-%d %H:%M:%S")
    else:
        ts = now_br()
    if not driver_name: driver_name = placa or frota or f"Veículo {driver_id}"
    duration_secs = user.get("durationSecs") or 0
    telemetry = report.get("telemetry") or {}
    speed = (telemetry.get("speed") or {}).get("can") or 0
    fuel  = (telemetry.get("fuel") or {}).get("fuelLevelTank1Filtered") or 0
    return dict(driver_id=driver_id, driver_name=driver_name, cpf=driver_cpf,
                placa=placa, frota=frota, veiculo=veiculo, macro=macro,
                local=local, lat=lat, lon=lon, ts=ts,
                duration_secs=duration_secs, speed=speed, fuel=fuel)

FIM_MACROS = ["fim de jornada","fim jornada","logoff","logout",
              "direção finalizada","direcao finalizada","logoff do motorista"]
INICIO_MACROS = ["início de jornada","inicio de jornada","direção iniciada",
                 "direcao iniciada","início de viagem","inicio de viagem",
                 "reinicio de viagem","reinício de viagem"]
REF_INICIO = ["início de refeição","inicio de refeicao","refeição","almoco","almoço"]
REF_FIM    = ["fim de refeição","fim de refeicao","fim refeicao"]

def row_to_dict(row):
    if row is None: return {}
    return dict(row)

def processar_msg(raw):
    try:
        try: p = json.loads(raw)
        except: p = {}
        f = extrair(p)
        did, macro, ts = f["driver_id"], f["macro"], f["ts"]
        ml = macro.lower()
        is_fim    = any(x in ml for x in FIM_MACROS)
        is_inicio = any(x in ml for x in INICIO_MACROS) and not is_fim
        is_ref_ini = any(x in ml for x in REF_INICIO)
        is_ref_fim = any(x in ml for x in REF_FIM)

        conn, dbtype = get_db(); c = conn.cursor()
        ph = "%s" if dbtype == "pg" else "?"

        c.execute(f"SELECT * FROM digmo_estado WHERE driver_id={ph}", (did,))
        estado = row_to_dict(c.fetchone())
        macro_anterior = estado.get("macro_atual","")
        jornada_id     = estado.get("jornada_id")
        periodo_id     = estado.get("periodo_id")
        macro_mudou    = (macro.strip().upper() != macro_anterior.strip().upper())

        def get_jornada_inicio(jid):
            c.execute(f"SELECT inicio FROM digmo_jornadas WHERE id={ph}",(jid,))
            r = c.fetchone()
            return row_to_dict(r).get("inicio","") if r else ""

        def close_periodo(pid, ts_fim):
            if not pid: return 0
            c.execute(f"SELECT inicio FROM digmo_periodos WHERE id={ph}",(pid,))
            r = c.fetchone()
            if not r: return 0
            try: dur = int((datetime.fromisoformat(ts_fim)-datetime.fromisoformat(row_to_dict(r)["inicio"])).total_seconds()*1000)
            except: dur = 0
            c.execute(f"UPDATE digmo_periodos SET fim={ph},duracao_ms={ph} WHERE id={ph}",(ts_fim,dur,pid))
            return dur

        def close_jornada(jid, ts_fim):
            inicio = get_jornada_inicio(jid)
            try: dur = int((datetime.fromisoformat(ts_fim)-datetime.fromisoformat(inicio)).total_seconds()*1000)
            except: dur = 0
            status = "Hora extra" if dur > 8*3600000 else "Normal"
            c.execute(f"UPDATE digmo_jornadas SET fim={ph},duracao_ms={ph},status={ph},updated_at={ph} WHERE id={ph}",
                      (ts_fim, dur, status, ts_fim, jid))
            return dur

        def open_jornada():
            if dbtype == "pg":
                c.execute("INSERT INTO digmo_jornadas(driver_id,driver_name,cpf,placa,frota,veiculo,inicio,status) VALUES(%s,%s,%s,%s,%s,%s,%s,'Em andamento') RETURNING id",
                          (did,f["driver_name"],f["cpf"],f["placa"],f["frota"],f["veiculo"],ts))
                return c.fetchone()["id"]
            else:
                c.execute("INSERT INTO digmo_jornadas(driver_id,driver_name,cpf,placa,frota,veiculo,inicio,status) VALUES(?,?,?,?,?,?,?,'Em andamento')",
                          (did,f["driver_name"],f["cpf"],f["placa"],f["frota"],f["veiculo"],ts))
                return c.lastrowid

        def open_periodo(jid):
            if dbtype == "pg":
                c.execute("INSERT INTO digmo_periodos(jornada_id,driver_id,driver_name,placa,frota,macro,local,inicio) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                          (jid,did,f["driver_name"],f["placa"],f["frota"],macro,f["local"],ts))
                return c.fetchone()["id"]
            else:
                c.execute("INSERT INTO digmo_periodos(jornada_id,driver_id,driver_name,placa,frota,macro,local,inicio) VALUES(?,?,?,?,?,?,?,?)",
                          (jid,did,f["driver_name"],f["placa"],f["frota"],macro,f["local"],ts))
                return c.lastrowid

        # FIM DE JORNADA
        if is_fim:
            jid_fim = jornada_id
            if not jid_fim:
                c.execute(f"SELECT id FROM digmo_jornadas WHERE driver_id={ph} AND status='Em andamento' ORDER BY id DESC LIMIT 1",(did,))
                r = c.fetchone()
                if r: jid_fim = row_to_dict(r)["id"]
            if jid_fim:
                close_periodo(periodo_id, ts)
                close_jornada(jid_fim, ts)
            c.execute(f"UPDATE digmo_estado SET jornada_id=NULL,periodo_id=NULL,macro_atual={ph},ultima_msg={ph} WHERE driver_id={ph}",
                      (macro,ts,did))
            conn.commit(); conn.close()
            log.info("FIM JORNADA | %s", f["driver_name"])
            return

        # INICIO DE JORNADA
        if is_inicio:
            if jornada_id:
                close_periodo(periodo_id, ts)
                close_jornada(jornada_id, ts)
            # Encerra jornada de dia anterior
            c.execute(f"SELECT id FROM digmo_jornadas WHERE driver_id={ph} AND status='Em andamento' AND inicio<{ph} ORDER BY id DESC LIMIT 1",
                      (did, ts[:10]+" 00:00:00"))
            r = c.fetchone()
            if r:
                old_jid = row_to_dict(r)["id"]
                close_jornada(old_jid, ts)
            jornada_id = open_jornada()
            periodo_id = None
            log.info("INICIO JORNADA | %s", f["driver_name"])

        elif not jornada_id:
            c.execute(f"SELECT id FROM digmo_jornadas WHERE driver_id={ph} AND status='Em andamento' ORDER BY id DESC LIMIT 1",(did,))
            r = c.fetchone()
            if r: jornada_id = row_to_dict(r)["id"]
            else: jornada_id = open_jornada()

        # REFEIÇÃO INICIO
        if is_ref_ini and jornada_id:
            c.execute(f"UPDATE digmo_jornadas SET ref_inicio={ph} WHERE id={ph} AND (ref_inicio IS NULL OR ref_inicio='')",
                      (ts, jornada_id))

        # REFEIÇÃO FIM
        if is_ref_fim and jornada_id:
            c.execute(f"SELECT ref_inicio FROM digmo_jornadas WHERE id={ph}",(jornada_id,))
            r = c.fetchone()
            if r and row_to_dict(r).get("ref_inicio"):
                try: ref_ms = int((datetime.fromisoformat(ts)-datetime.fromisoformat(row_to_dict(r)["ref_inicio"])).total_seconds()*1000)
                except: ref_ms = 0
                c.execute(f"UPDATE digmo_jornadas SET ref_fim={ph},ref_ms={ph} WHERE id={ph}",(ts,ref_ms,jornada_id))

        # PERIODO DE MACRO
        if macro_mudou and jornada_id:
            close_periodo(periodo_id, ts)
            periodo_id = open_periodo(jornada_id)
        elif periodo_id and f["local"]:
            c.execute(f"UPDATE digmo_periodos SET local={ph} WHERE id={ph} AND (local IS NULL OR local='')",(f["local"],periodo_id))

        # ATUALIZA ESTADO
        if dbtype == "pg":
            c.execute("""INSERT INTO digmo_estado(driver_id,driver_name,cpf,placa,frota,veiculo,
                         macro_atual,local_atual,latitude,longitude,macro_inicio,
                         jornada_id,jornada_inicio,periodo_id,ultima_msg,
                         duration_secs,speed,fuel)
                         VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                         ON CONFLICT(driver_id) DO UPDATE SET
                         driver_name=EXCLUDED.driver_name,cpf=EXCLUDED.cpf,
                         placa=EXCLUDED.placa,frota=EXCLUDED.frota,veiculo=EXCLUDED.veiculo,
                         macro_atual=EXCLUDED.macro_atual,local_atual=EXCLUDED.local_atual,
                         latitude=EXCLUDED.latitude,longitude=EXCLUDED.longitude,
                         macro_inicio=CASE WHEN digmo_estado.macro_atual!=EXCLUDED.macro_atual THEN EXCLUDED.ultima_msg ELSE digmo_estado.macro_inicio END,
                         jornada_id=EXCLUDED.jornada_id,periodo_id=EXCLUDED.periodo_id,
                         ultima_msg=EXCLUDED.ultima_msg,
                         jornada_inicio=COALESCE(CASE WHEN digmo_estado.jornada_id!=EXCLUDED.jornada_id THEN EXCLUDED.jornada_inicio ELSE digmo_estado.jornada_inicio END,EXCLUDED.jornada_inicio),
                         duration_secs=EXCLUDED.duration_secs,speed=EXCLUDED.speed,fuel=EXCLUDED.fuel""",
                      (did,f["driver_name"],f["cpf"],f["placa"],f["frota"],f["veiculo"],
                       macro,f["local"],f["lat"],f["lon"],ts,jornada_id,
                       estado.get("jornada_inicio") if jornada_id==estado.get("jornada_id") else ts,
                       periodo_id,ts,f["duration_secs"],f["speed"],f["fuel"]))
        else:
            c.execute("""INSERT INTO digmo_estado(driver_id,driver_name,cpf,placa,frota,veiculo,
                         macro_atual,local_atual,latitude,longitude,macro_inicio,
                         jornada_id,jornada_inicio,periodo_id,ultima_msg,
                         duration_secs,speed,fuel)
                         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                         ON CONFLICT(driver_id) DO UPDATE SET
                         driver_name=excluded.driver_name,cpf=excluded.cpf,
                         placa=excluded.placa,frota=excluded.frota,veiculo=excluded.veiculo,
                         macro_atual=excluded.macro_atual,local_atual=excluded.local_atual,
                         latitude=excluded.latitude,longitude=excluded.longitude,
                         macro_inicio=CASE WHEN macro_atual!=excluded.macro_atual THEN excluded.ultima_msg ELSE macro_inicio END,
                         jornada_id=excluded.jornada_id,periodo_id=excluded.periodo_id,
                         ultima_msg=excluded.ultima_msg,
                         jornada_inicio=COALESCE(CASE WHEN jornada_id!=excluded.jornada_id THEN excluded.jornada_inicio ELSE jornada_inicio END,excluded.jornada_inicio),
                         duration_secs=excluded.duration_secs,speed=excluded.speed,fuel=excluded.fuel""",
                      (did,f["driver_name"],f["cpf"],f["placa"],f["frota"],f["veiculo"],
                       macro,f["local"],f["lat"],f["lon"],ts,jornada_id,
                       estado.get("jornada_inicio") if jornada_id==estado.get("jornada_id") else ts,
                       periodo_id,ts,f["duration_secs"],f["speed"],f["fuel"]))
        conn.commit(); conn.close()
    except Exception as e:
        log.error("Erro: %s", e, exc_info=True)

def processar(ch, method, props, body):
    processar_msg(body.decode("utf-8", errors="replace"))
    ch.basic_ack(delivery_tag=method.delivery_tag)

def consumer_loop():
    if not PIKA_OK: return
    while True:
        try:
            creds = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
            params = pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                virtual_host=RABBIT_VHOST, credentials=creds,
                heartbeat=600, blocked_connection_timeout=300,
                connection_attempts=3, retry_delay=5)
            log.info("Conectando %s fila=%s", RABBIT_HOST, RABBIT_QUEUE)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue=RABBIT_QUEUE, durable=True, passive=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=RABBIT_QUEUE, on_message_callback=processar)
            log.info("Conectado!")
            ch.start_consuming()
        except Exception as e:
            log.error("Consumer: %s — reconectando em 15s...", e)
            time.sleep(15)

def encerrar_antigas():
    while True:
        try:
            agora = datetime.now(BR_TZ)
            from datetime import timedelta
            prox = agora.replace(hour=0,minute=0,second=0,microsecond=0) + timedelta(days=1)
            time.sleep((prox-agora).total_seconds())
            conn, dbtype = get_db(); c = conn.cursor()
            ph = "%s" if dbtype=="pg" else "?"
            hoje = datetime.now(BR_TZ).strftime("%Y-%m-%d")
            ts = now_br()
            c.execute(f"SELECT id,driver_id,inicio FROM digmo_jornadas WHERE status='Em andamento' AND inicio<{ph}",
                      (hoje+" 00:00:00",))
            rows = [dict(r) for r in c.fetchall()]
            for j in rows:
                try: dur = int((datetime.fromisoformat(ts)-datetime.fromisoformat(j["inicio"])).total_seconds()*1000)
                except: dur = 0
                status = "Hora extra" if dur > 8*3600000 else "Normal"
                c.execute(f"UPDATE digmo_periodos SET fim={ph},duracao_ms=0 WHERE jornada_id={ph} AND fim IS NULL",
                          (ts, j["id"]))
                c.execute(f"UPDATE digmo_jornadas SET fim={ph},duracao_ms={ph},status={ph} WHERE id={ph}",
                          (ts, dur, status, j["id"]))
                c.execute(f"UPDATE digmo_estado SET jornada_id=NULL,periodo_id=NULL WHERE driver_id={ph} AND jornada_id={ph}",
                          (j["driver_id"], j["id"]))
            conn.commit(); conn.close()
            log.info("Encerramento automatico: %d jornadas", len(rows))
        except Exception as e:
            log.error("Encerramento automatico: %s", e)
            time.sleep(60)

def rows_to_list(rows):
    return [dict(r) for r in (rows or [])]

@app.route("/api/health")
def health():
    _, dbtype = get_db()
    return jsonify({"status":"ok","db":dbtype,"ts":datetime.now(BR_TZ).isoformat()})

@app.route("/api/motoristas")
def motoristas():
    conn,dbtype = get_db(); c = conn.cursor()
    c.execute("""SELECT e.driver_id,e.driver_name,e.cpf,e.placa,e.frota,e.veiculo,
                        e.macro_atual,e.local_atual,e.latitude,e.longitude,
                        e.jornada_inicio,e.macro_inicio,e.jornada_id,e.ultima_msg,
                        e.duration_secs,e.speed,e.fuel,
                        j.inicio as jornada_inicio_real,
                        j.ref_inicio,j.ref_fim,j.ref_ms,
                        j.dir_ms,j.fora_ms
                 FROM digmo_estado e
                 JOIN digmo_jornadas j ON j.id=e.jornada_id AND j.status='Em andamento'
                 WHERE e.jornada_id IS NOT NULL
                 ORDER BY e.driver_name""")
    r = rows_to_list(c.fetchall()); conn.close(); return jsonify(r)

@app.route("/api/motorista")
def motorista():
    did = request.args.get("id","")
    conn,dbtype = get_db(); c = conn.cursor()
    ph = "%s" if dbtype=="pg" else "?"
    c.execute(f"SELECT * FROM digmo_estado WHERE driver_id={ph}",(did,))
    estado = dict(c.fetchone() or {})
    c.execute(f"SELECT * FROM digmo_jornadas WHERE driver_id={ph} AND status='Em andamento' ORDER BY id DESC LIMIT 1",(did,))
    jornada = dict(c.fetchone() or {})
    jid = estado.get("jornada_id") or jornada.get("id")
    periodos = []
    if jid:
        c.execute(f"SELECT * FROM digmo_periodos WHERE jornada_id={ph} ORDER BY inicio ASC",(jid,))
        periodos = rows_to_list(c.fetchall())
    c.execute(f"SELECT * FROM digmo_jornadas WHERE driver_id={ph} ORDER BY inicio DESC LIMIT 10",(did,))
    hist = rows_to_list(c.fetchall())
    conn.close()
    return jsonify({"estado":estado,"jornada":jornada,"periodos":periodos,"historico_jornadas":hist})

@app.route("/api/placas")
def placas():
    conn,dbtype = get_db(); c = conn.cursor()
    ph = "%s" if dbtype=="pg" else "?"
    hoje = today_br()
    c.execute(f"""SELECT placa, 
                         MIN(inicio) as ini_operacao,
                         MAX(COALESCE(fim, {ph})) as fim_operacao,
                         COUNT(*) as turnos,
                         SUM(COALESCE(duracao_ms,0)) as total_ms,
                         SUM(COALESCE(dir_ms,0)) as dir_ms,
                         SUM(COALESCE(ref_ms,0)) as ref_ms
                  FROM digmo_jornadas
                  WHERE inicio>={ph} AND placa IS NOT NULL AND placa!=''
                  GROUP BY placa ORDER BY ini_operacao""",
              (hoje+" 23:59:59", hoje+" 00:00:00"))
    placas_data = rows_to_list(c.fetchall())
    
    result = []
    for p in placas_data:
        placa = p["placa"]
        c.execute(f"""SELECT e.driver_id,e.driver_name,e.macro_atual,e.local_atual,
                             e.macro_inicio,e.jornada_id,
                             j.inicio,j.fim,j.duracao_ms,j.ref_inicio,j.ref_fim,j.ref_ms,
                             j.status
                      FROM digmo_jornadas j
                      JOIN digmo_estado e ON e.driver_id=j.driver_id
                      WHERE j.placa={ph} AND j.inicio>={ph}
                      ORDER BY j.inicio ASC""",
                  (placa, hoje+" 00:00:00"))
        turnos = rows_to_list(c.fetchall())
        
        # Calcula ocioso
        ocioso_ms = 0
        for i in range(1, len(turnos)):
            prev_fim = turnos[i-1].get("fim")
            curr_ini = turnos[i].get("inicio")
            if prev_fim and curr_ini:
                try:
                    gap = int((datetime.fromisoformat(curr_ini)-datetime.fromisoformat(prev_fim)).total_seconds()*1000)
                    if gap > 0: ocioso_ms += gap
                except: pass
        
        result.append({**p, "turnos_detail": turnos, "ocioso_ms": ocioso_ms})
    
    conn.close()
    return jsonify(result)

@app.route("/api/metricas")
def metricas():
    hoje = today_br()
    conn,dbtype = get_db(); c = conn.cursor()
    ph = "%s" if dbtype=="pg" else "?"

    def fn(cur):
        r = cur.fetchone()
        if r is None: return 0
        if isinstance(r, dict): return int(r.get("n", 0) or 0)
        return int(r[0] or 0)

    c.execute("SELECT COUNT(*) as n FROM digmo_estado e JOIN digmo_jornadas j ON j.id=e.jornada_id AND j.status='Em andamento' WHERE e.jornada_id IS NOT NULL")
    ativos = fn(c)
    c.execute(f"SELECT COUNT(*) as n FROM digmo_periodos WHERE inicio>={ph}",(hoje+" 00:00:00",))
    macros_hoje = fn(c)
    if dbtype == "pg":
        c.execute("SELECT COUNT(*) as n FROM digmo_jornadas WHERE status='Em andamento' AND inicio::timestamp <= (NOW() AT TIME ZONE 'America/Sao_Paulo') - INTERVAL '8 hours'")
    else:
        c.execute("SELECT COUNT(*) as n FROM digmo_jornadas WHERE status='Em andamento' AND inicio<=datetime('now','-8 hours','localtime')")
    hora_extra = fn(c)
    c.execute(f"SELECT COUNT(*) as n FROM digmo_jornadas WHERE inicio>={ph} AND ref_inicio IS NOT NULL AND ref_inicio!=''",(hoje+" 00:00:00",))
    com_ref = fn(c)
    c.execute(f"SELECT COUNT(*) as n FROM digmo_jornadas WHERE inicio>={ph}",(hoje+" 00:00:00",))
    total_hoje = fn(c)
    sem_ref = max(0, total_hoje - com_ref)

    c.execute(f"SELECT macro,COUNT(*) as n FROM digmo_periodos WHERE inicio>={ph} GROUP BY macro ORDER BY n DESC LIMIT 20",(hoje+" 00:00:00",))
    macros = rows_to_list(c.fetchall())
    conn.close()
    return jsonify({"ativos":ativos,"macros_hoje":macros_hoje,"hora_extra":hora_extra,
                    "com_ref":com_ref,"sem_ref":sem_ref,"total_hoje":total_hoje,"macros":macros})

@app.route("/api/ingest", methods=["POST"])
def ingest():
    try:
        data = request.get_json(force=True)
        raw = data.get("raw","") if data else ""
        if not raw: return jsonify({"erro":"sem dados"}),400
        processar_msg(raw)
        return jsonify({"ok":True})
    except Exception as e:
        return jsonify({"erro":str(e)}),500

@app.route("/")
def index():
    try:
        with open("dashboard.html","r",encoding="utf-8") as f: html=f.read()
        return Response(html, mimetype="text/html")
    except: return "<h2>dashboard.html nao encontrado</h2>",404

if __name__=="__main__":
    init_db()
    threading.Thread(target=consumer_loop,daemon=True).start()
    threading.Thread(target=encerrar_antigas,daemon=True).start()
    app.run(host="0.0.0.0",port=int(os.environ.get("PORT",8766)),debug=False)

init_db()
threading.Thread(target=consumer_loop,daemon=True).start()
threading.Thread(target=encerrar_antigas,daemon=True).start()

@app.route("/api/historico")
def historico():
    de=request.args.get("de",today_br())
    ate=request.args.get("ate",today_br())
    mot=request.args.get("motorista","")
    conn,dbtype=get_db(); c=conn.cursor()
    ph="%s" if dbtype=="pg" else "?"
    if mot:
        c.execute(f"SELECT * FROM digmo_jornadas WHERE inicio>={ph} AND inicio<={ph} AND status!='Em andamento' AND (driver_name ILIKE {ph} OR placa ILIKE {ph}) ORDER BY inicio DESC LIMIT 300",
                  (de+" 00:00:00",ate+" 23:59:59",f"%{mot}%",f"%{mot}%"))
    else:
        c.execute(f"SELECT * FROM digmo_jornadas WHERE inicio>={ph} AND inicio<={ph} AND status!='Em andamento' ORDER BY inicio DESC LIMIT 300",
                  (de+" 00:00:00",ate+" 23:59:59"))
    r=rows_to_list(c.fetchall()); conn.close(); return jsonify(r)
