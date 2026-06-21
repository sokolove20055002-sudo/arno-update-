"""
ARNO склад — бэкенд (API между Telegram-приложением и базой PostgreSQL).
Все пользователи имеют полные права. Каждая операция пишется в журнал
с именем того, кто её провёл.
"""
import os
import json
import hashlib
import hmac
import threading
import urllib.request
from urllib.parse import parse_qsl

import psycopg2
import psycopg2.extras
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List

RD = psycopg2.extras.RealDictCursor

# ---------- уведомления о низких остатках в Telegram ----------
NOTIFY_CHAT = os.getenv("ARNO_NOTIFY_CHAT", "")  # id чата/группы, куда слать предупреждения


def _send_telegram(text: str):
    if not BOT_TOKEN or not NOTIFY_CHAT:
        return
    try:
        payload = json.dumps({
            "chat_id": NOTIFY_CHAT,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }).encode()
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            data=payload,
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req, timeout=10).read()
    except Exception as e:
        print("notify error:", e)


def notify_low(lines):
    """Шлёт предупреждение, только если что-то реально упало ниже минимума."""
    lines = [l for l in (lines or []) if l]
    if not lines:
        return
    text = "⚠️ <b>Низкий остаток</b>\n" + "\n".join(lines)
    threading.Thread(target=_send_telegram, args=(text,), daemon=True).start()


def _crossed_below(old, new, mn):
    """True, если остаток только что пересёк минимум сверху вниз."""
    try:
        old = int(old or 0); new = int(new or 0); mn = int(mn or 0)
    except Exception:
        return False
    return mn > 0 and old >= mn and new < mn

# ---------- подключение к базе ----------
DB = dict(
    host=os.getenv("PGHOST", "arno_db"),
    port=int(os.getenv("PGPORT", "5432")),
    user=os.getenv("PGUSER", "arno"),
    password=os.getenv("PGPASSWORD", "ArnoSklad2026"),
    dbname=os.getenv("PGDATABASE", "arno"),
)
BOT_TOKEN = os.getenv("BOT_TOKEN", "")  # если задан — проверяем подпись Telegram


def conn():
    c = psycopg2.connect(**DB)
    c.autocommit = False
    return c


def ensure_schema():
    """Тихо добавляет новые поля, если их ещё нет (миграция без потери данных)."""
    try:
        c = conn()
        cur = c.cursor()
        cur.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE")
        cur.execute("ALTER TABLE components ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE")
        cur.execute("ALTER TABLE operations ADD COLUMN IF NOT EXISTS op_id TEXT")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_ops_opid ON operations(op_id)")
        c.commit()
        c.close()
        print("ensure_schema: ok")
    except Exception as e:
        print("ensure_schema error:", e)


# ---------- определение, КТО проводит операцию ----------
def actor_from(init_data: Optional[str], fallback: Optional[str]) -> str:
    name = (fallback or "").strip()
    if init_data:
        try:
            data = dict(parse_qsl(init_data, strict_parsing=False))
            if BOT_TOKEN and "hash" in data:
                received = data.pop("hash")
                check = "\n".join(f"{k}={data[k]}" for k in sorted(data))
                secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
                calc = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
                if calc != received:
                    return name or "неизвестно"
            u = json.loads(data.get("user", "{}"))
            full = " ".join(x for x in [u.get("first_name"), u.get("last_name")] if x).strip()
            if u.get("username"):
                full = full or u["username"]
            if full:
                return full
        except Exception:
            pass
    return name or "неизвестно"


def log_op(cur, kind: str, text: str, who: str, op_id: Optional[str] = None):
    cur.execute(
        "INSERT INTO operations(kind, text, who, op_id) VALUES (%s, %s, %s, %s)",
        (kind, text, who, op_id),
    )


def already_done(cur, op_id: Optional[str]) -> bool:
    """Повтор той же операции (тот же op_id) — уже выполнена, не дублируем."""
    if not op_id:
        return False
    cur.execute("SELECT 1 FROM operations WHERE op_id=%s LIMIT 1", (op_id,))
    return cur.fetchone() is not None


# ---------- приложение ----------
app = FastAPI(title="ARNO склад API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def _startup():
    ensure_schema()


@app.get("/")
def root():
    return {"service": "ARNO склад API", "ok": True}


@app.get("/api/health")
def health():
    try:
        c = conn()
        cur = c.cursor()
        cur.execute("SELECT 1")
        cur.fetchone()
        c.close()
        return {"ok": True, "db": "connected"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


# ---------- ЧТЕНИЕ: всё состояние склада ----------
@app.get("/api/state")
def state():
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    cur.execute("SELECT article, name, finished_qty, min_qty, photo_url FROM products WHERE NOT archived ORDER BY article")
    products = cur.fetchall()
    cur.execute("SELECT article, type, name, stock, min_qty, parent, is_general, photo_url FROM components WHERE NOT archived ORDER BY article")
    components = cur.fetchall()
    cur.execute("SELECT product, component, qty FROM bom")
    bom_rows = cur.fetchall()
    c.close()
    bom = {}
    for r in bom_rows:
        bom.setdefault(r["product"], []).append(r["component"])
    for p in products:
        p["bom"] = bom.get(p["article"], [])
    return {"products": products, "components": components}


@app.get("/api/log")
def get_log(limit: int = 200):
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    cur.execute(
        "SELECT id, kind, text, who, created_at FROM operations ORDER BY id DESC LIMIT %s",
        (limit,),
    )
    rows = cur.fetchall()
    c.close()
    return {"log": rows}


# ---------- модели запросов ----------
class PackIn(BaseModel):
    article: str
    qty: int
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class StockIn(BaseModel):
    kind: str            # 'product' | 'component'
    article: str
    qty: int
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class ReceiveIn(BaseModel):
    article: str
    qty: int
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class ShipItem(BaseModel):
    article: str
    qty: int


class ShipIn(BaseModel):
    items: List[ShipItem]
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class MinIn(BaseModel):
    article: str
    qty: int
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class ProductAddIn(BaseModel):
    article: str
    name: str
    finished_qty: Optional[int] = None
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class ComponentAddIn(BaseModel):
    article: str
    type: str
    name: str
    stock: Optional[int] = 0
    min_qty: Optional[int] = 0
    parent: Optional[str] = None
    is_general: Optional[bool] = False
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


class ArticleIn(BaseModel):
    article: str
    actor: Optional[str] = None
    initData: Optional[str] = None
    op_id: Optional[str] = None


# ---------- ФАСОВКА ----------
@app.post("/api/pack")
def pack(inp: PackIn):
    who = actor_from(inp.initData, inp.actor)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT * FROM products WHERE article=%s FOR UPDATE", (inp.article,))
        prod = cur.fetchone()
        if not prod:
            return {"ok": False, "error": "продукт не найден"}
        cur.execute("SELECT component FROM bom WHERE product=%s", (inp.article,))
        comp_ids = [r["component"] for r in cur.fetchall()]
        if not comp_ids:
            return {"ok": False, "error": "у продукта не задан состав"}
        cur.execute("SELECT article, type, name, stock, min_qty FROM components WHERE article = ANY(%s) FOR UPDATE", (comp_ids,))
        comps = cur.fetchall()
        buildable = min(int(x["stock"]) for x in comps)
        effective = max(0, min(int(inp.qty), buildable))
        if effective <= 0:
            return {"ok": False, "error": "не хватает комплектующих", "buildable": buildable}
        low = []
        for x in comps:
            old = int(x["stock"]); new = old - effective
            cur.execute("UPDATE components SET stock = stock - %s WHERE article=%s", (effective, x["article"]))
            if _crossed_below(old, new, x["min_qty"]):
                low.append(f"• {x['type']} {x['name']} ({x['article']}): {new} (мин {x['min_qty']})")
        new_fin = (prod["finished_qty"] or 0) + effective
        cur.execute("UPDATE products SET finished_qty=%s WHERE article=%s", (new_fin, inp.article))
        log_op(cur, "pack", f"Фасовка {prod['name']} ({inp.article}): +{effective} готового, списаны комплектующие", who, inp.op_id)
        c.commit()
        notify_low(low)
        return {"ok": True, "packed": effective, "requested": inp.qty, "buildable_before": buildable, "finished": new_fin}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


# ---------- ПРИЁМКА ----------
@app.post("/api/receive")
def receive(inp: ReceiveIn):
    who = actor_from(inp.initData, inp.actor)
    if inp.qty <= 0:
        return {"ok": False, "error": "количество должно быть больше нуля"}
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT * FROM components WHERE article=%s FOR UPDATE", (inp.article,))
        cc = cur.fetchone()
        if not cc:
            return {"ok": False, "error": "комплектующее не найдено"}
        new_stock = int(cc["stock"]) + int(inp.qty)
        cur.execute("UPDATE components SET stock=%s WHERE article=%s", (new_stock, inp.article))
        log_op(cur, "recv", f"Приёмка {cc['type']} {cc['name']} ({inp.article}): +{inp.qty} -> {new_stock}", who, inp.op_id)
        c.commit()
        return {"ok": True, "stock": new_stock}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


# ---------- ПОСТАВКА ----------
@app.post("/api/ship")
def ship(inp: ShipIn):
    who = actor_from(inp.initData, inp.actor)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    done, skipped, low = [], [], []
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        for it in inp.items:
            cur.execute("SELECT * FROM products WHERE article=%s FOR UPDATE", (it.article,))
            prod = cur.fetchone()
            if not prod:
                skipped.append({"article": it.article, "reason": "не найден"})
                continue
            have = prod["finished_qty"] or 0
            if it.qty <= 0 or it.qty > have:
                skipped.append({"article": it.article, "reason": "не хватает", "have": have})
                continue
            new_fin = have - it.qty
            cur.execute("UPDATE products SET finished_qty=%s WHERE article=%s", (new_fin, it.article))
            log_op(cur, "ship", f"Поставка {prod['name']} ({it.article}): -{it.qty} -> {new_fin}", who, inp.op_id)
            if _crossed_below(have, new_fin, prod.get("min_qty")):
                low.append(f"• {prod['name']} ({it.article}): {new_fin} (мин {prod['min_qty']})")
            done.append({"article": it.article, "qty": it.qty, "finished": new_fin})
        c.commit()
        notify_low(low)
        return {"ok": True, "shipped": done, "skipped": skipped}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


# ---------- ИНВЕНТАРИЗАЦИЯ / ручная правка остатка ----------
def kind_label_text(k: str) -> str:
    return {"inv": "Инвентаризация", "edit": "Правка остатка"}.get(k, "Изменение")


def _set_stock(inp: StockIn, kind_label: str):
    who = actor_from(inp.initData, inp.actor)
    if inp.qty < 0:
        return {"ok": False, "error": "остаток не может быть отрицательным"}
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    low = []
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        if inp.kind == "product":
            cur.execute("SELECT * FROM products WHERE article=%s FOR UPDATE", (inp.article,))
            row = cur.fetchone()
            if not row:
                return {"ok": False, "error": "продукт не найден"}
            old = row["finished_qty"] or 0
            cur.execute("UPDATE products SET finished_qty=%s WHERE article=%s", (inp.qty, inp.article))
            log_op(cur, kind_label, f"{kind_label_text(kind_label)} {row['name']} ({inp.article}): {old} -> {inp.qty}", who, inp.op_id)
            if _crossed_below(old, inp.qty, row.get("min_qty")):
                low.append(f"• {row['name']} ({inp.article}): {inp.qty} (мин {row['min_qty']})")
        else:
            cur.execute("SELECT * FROM components WHERE article=%s FOR UPDATE", (inp.article,))
            row = cur.fetchone()
            if not row:
                return {"ok": False, "error": "комплектующее не найдено"}
            old = row["stock"]
            cur.execute("UPDATE components SET stock=%s WHERE article=%s", (inp.qty, inp.article))
            log_op(cur, kind_label, f"{kind_label_text(kind_label)} {row['type']} {row['name']} ({inp.article}): {old} -> {inp.qty}", who, inp.op_id)
            if _crossed_below(old, inp.qty, row.get("min_qty")):
                low.append(f"• {row['type']} {row['name']} ({inp.article}): {inp.qty} (мин {row['min_qty']})")
        c.commit()
        notify_low(low)
        return {"ok": True, "qty": inp.qty}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


@app.post("/api/inventory")
def inventory(inp: StockIn):
    return _set_stock(inp, "inv")


@app.post("/api/edit-stock")
def edit_stock(inp: StockIn):
    return _set_stock(inp, "edit")


@app.post("/api/set-min")
def set_min(inp: MinIn):
    who = actor_from(inp.initData, inp.actor)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT * FROM components WHERE article=%s FOR UPDATE", (inp.article,))
        cc = cur.fetchone()
        if not cc:
            return {"ok": False, "error": "комплектующее не найдено"}
        cur.execute("UPDATE components SET min_qty=%s WHERE article=%s", (max(0, inp.qty), inp.article))
        log_op(cur, "edit", f"{cc['type']} {cc['name']} ({inp.article}): минимум -> {max(0, inp.qty)}", who, inp.op_id)
        c.commit()
        return {"ok": True, "min_qty": max(0, inp.qty)}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


# ---------- ДОБАВЛЕНИЕ / УДАЛЕНИЕ ПРОДУКТОВ ----------
@app.post("/api/product/add")
def product_add(inp: ProductAddIn):
    who = actor_from(inp.initData, inp.actor)
    art = (inp.article or "").strip()
    name = (inp.name or "").strip()
    if not art or not name:
        return {"ok": False, "error": "нужны артикул и название"}
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT archived FROM products WHERE article=%s FOR UPDATE", (art,))
        ex = cur.fetchone()
        if ex and not ex["archived"]:
            return {"ok": False, "error": "артикул уже есть"}
        if ex and ex["archived"]:
            cur.execute("UPDATE products SET archived=FALSE, name=%s, finished_qty=%s WHERE article=%s", (name, inp.finished_qty, art))
            log_op(cur, "edit", f"Восстановлен продукт {name} ({art})", who, inp.op_id)
        else:
            cur.execute("INSERT INTO products(article, name, finished_qty) VALUES (%s,%s,%s)", (art, name, inp.finished_qty))
            log_op(cur, "edit", f"Добавлен продукт {name} ({art})", who, inp.op_id)
        c.commit()
        return {"ok": True}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


@app.post("/api/product/delete")
def product_delete(inp: ArticleIn):
    who = actor_from(inp.initData, inp.actor)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT name FROM products WHERE article=%s FOR UPDATE", (inp.article,))
        row = cur.fetchone()
        if not row:
            return {"ok": False, "error": "продукт не найден"}
        cur.execute("UPDATE products SET archived=TRUE WHERE article=%s", (inp.article,))
        log_op(cur, "edit", f"Удалён продукт {row['name']} ({inp.article})", who, inp.op_id)
        c.commit()
        return {"ok": True}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


# ---------- ДОБАВЛЕНИЕ / УДАЛЕНИЕ КОМПЛЕКТУЮЩИХ ----------
@app.post("/api/component/add")
def component_add(inp: ComponentAddIn):
    who = actor_from(inp.initData, inp.actor)
    art = (inp.article or "").strip()
    typ = (inp.type or "").strip()
    name = (inp.name or "").strip()
    if not art or not typ or not name:
        return {"ok": False, "error": "нужны артикул, тип и название"}
    parent = (inp.parent or "").strip() or None
    stock = int(inp.stock or 0)
    min_qty = int(inp.min_qty or 0)
    is_general = bool(inp.is_general)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        if parent:
            cur.execute("SELECT 1 FROM products WHERE article=%s", (parent,))
            if not cur.fetchone():
                parent = None
        cur.execute("SELECT archived FROM components WHERE article=%s FOR UPDATE", (art,))
        ex = cur.fetchone()
        if ex and not ex["archived"]:
            return {"ok": False, "error": "артикул уже есть"}
        if ex and ex["archived"]:
            cur.execute("UPDATE components SET archived=FALSE, type=%s, name=%s, stock=%s, min_qty=%s, parent=%s, is_general=%s WHERE article=%s",
                        (typ, name, stock, min_qty, parent, is_general, art))
            log_op(cur, "edit", f"Восстановлено комплектующее {typ} {name} ({art})", who, inp.op_id)
        else:
            cur.execute("INSERT INTO components(article, type, name, stock, min_qty, parent, is_general) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                        (art, typ, name, stock, min_qty, parent, is_general))
            log_op(cur, "edit", f"Добавлено комплектующее {typ} {name} ({art})", who, inp.op_id)
        c.commit()
        return {"ok": True}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()


@app.post("/api/component/delete")
def component_delete(inp: ArticleIn):
    who = actor_from(inp.initData, inp.actor)
    c = conn()
    cur = c.cursor(cursor_factory=RD)
    try:
        if already_done(cur, inp.op_id):
            return {"ok": True, "duplicate": True}
        cur.execute("SELECT type, name FROM components WHERE article=%s FOR UPDATE", (inp.article,))
        row = cur.fetchone()
        if not row:
            return {"ok": False, "error": "комплектующее не найдено"}
        cur.execute("UPDATE components SET archived=TRUE WHERE article=%s", (inp.article,))
        log_op(cur, "edit", f"Удалено комплектующее {row['type']} {row['name']} ({inp.article})", who, inp.op_id)
        c.commit()
        return {"ok": True}
    except Exception as e:
        c.rollback()
        return {"ok": False, "error": str(e)}
    finally:
        c.close()
