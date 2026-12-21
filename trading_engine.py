# =============================================================================
# trading_engine.py – Quant Terminal v11 PRO (PostgreSQL, Bots Slowed)
# Run with: uvicorn trading_engine:app --reload --port 8000
# =============================================================================

import json, heapq, random, asyncio, os, threading
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, Column, Integer, String, Float, ForeignKey, DateTime, or_
from sqlalchemy.orm import declarative_base, sessionmaker, Session, relationship
from passlib.context import CryptContext
from jose import JWTError, jwt

# ── SECURITY (env variable) ─────────────────────────────────────────────────
SECRET_KEY = os.getenv("SECRET_KEY", "super_secret_quant_engine_v11")
ALGORITHM  = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 300

pwd_context   = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")

# ── DATABASE (PostgreSQL in prod, SQLite fallback for local) ─────────────────
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql+psycopg2://", 1)
elif DATABASE_URL.startswith("postgresql://"):
    DATABASE_URL = DATABASE_URL.replace("postgresql://", "postgresql+psycopg2://", 1)

if DATABASE_URL:
    engine = create_engine(
        DATABASE_URL,
        pool_size=5,
        max_overflow=10,
        pool_pre_ping=True,
    )
else:
    DATABASE_URL = "sqlite:///./trading_live.db"
    engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False}
    )

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base         = declarative_base()

# ── MODELS ──────────────────────────────────────────────────────────────────

class DBUser(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    hashed_password = Column(String)
    wallet_balance = Column(Float, default=100_000.0)
    role = Column(String, default="user")

class DBProduct(Base):
    __tablename__ = "products"
    pid = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    base_price = Column(Float, default=100.0)

class DBOrder(Base):
    __tablename__ = "orders"
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"))
    product_id = Column(Integer, ForeignKey("products.pid"))
    price = Column(Float)
    quantity = Column(Integer)
    type = Column(String)          # BUY | SELL
    status = Column(String, default="PENDING")  # PENDING | PARTIAL | FILLED | CANCELLED

class DBTrade(Base):
    __tablename__ = "trades"
    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, ForeignKey("products.pid"))
    price = Column(Float)
    quantity = Column(Integer)
    buyer_id = Column(Integer, ForeignKey("users.id"))
    seller_id = Column(Integer, ForeignKey("users.id"))
    timestamp = Column(DateTime, default=lambda: datetime.now(timezone.utc))

# Tables create ho jayenge agar pehle se nahi hain
Base.metadata.create_all(bind=engine)

# ── WEBSOCKET MANAGER ────────────────────────────────────────────────────────

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active_connections.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active_connections:
            self.active_connections.remove(ws)

    async def broadcast(self, msg: str):
        dead = []
        for c in self.active_connections:
            try:
                await c.send_text(msg)
            except:
                dead.append(c)
        for d in dead:
            self.disconnect(d)

manager       = ConnectionManager()
order_books: dict = defaultdict(lambda: {"BUY": [], "SELL": []})
last_prices: dict[int, float] = {}
price_history: dict[int, list] = defaultdict(list)   # pid → last 200 (price, ts) snapshots
product_locks: dict[int, threading.Lock] = defaultdict(threading.Lock)
cancelled_order_ids: set[int] = set()
bot_semaphore: Optional[asyncio.Semaphore] = None

def record_price(pid: int, price: float, ts: Optional[datetime] = None, qty: int = 1):
    last_prices[pid] = price
    snap = price_history[pid]
    snap.append({
        "price": price,
        "qty": qty,
        "ts": (ts or datetime.now(timezone.utc)).isoformat()
    })
    if len(snap) > 200:
        price_history[pid] = snap[-200:]

# ── SEED DATA ────────────────────────────────────────────────────────────────

PRODUCTS = [
    {"name": "Emeralds",  "base_price": 500.0},
    {"name": "Tomatoes",  "base_price": 50.0},
    {"name": "Gold",      "base_price": 1000.0},
    {"name": "Silver",    "base_price": 300.0},
    {"name": "Coal",      "base_price": 80.0},
]

SEED_USERS = [
    {"name": "admin",   "password": "admin123",  "role": "admin", "wallet": 999_999_999.0},
    {"name": "trader1", "password": "trade123",  "role": "user",  "wallet": 1_000_000.0},
    {"name": "trader2", "password": "trade123",  "role": "user",  "wallet": 1_000_000.0},
]

BOT_PRODUCT_ASSIGNMENTS = {
    "GoldBot_Alpha": "Gold",     "GoldBot_Beta": "Gold",     "GoldBot_Gamma": "Gold",
    "SilverBot_Alpha": "Silver", "SilverBot_Beta": "Silver", "SilverBot_Gamma": "Silver",
    "EmeraldBot_Alpha": "Emeralds", "EmeraldBot_Beta": "Emeralds", "EmeraldBot_Gamma": "Emeralds",
    "TomatoBot_Alpha": "Tomatoes",  "TomatoBot_Beta": "Tomatoes",  "TomatoBot_Gamma": "Tomatoes",
    "CoalBot_Alpha": "Coal",    "CoalBot_Beta": "Coal",     "CoalBot_Gamma": "Coal",
}
BOT_IDS: dict[str, int] = {}

# ── APP SETUP ────────────────────────────────────────────────────────────────

ALLOWED_ORIGINS = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "").split(",") if o.strip()]

app = FastAPI(title="Quant Terminal v11")
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS if ALLOWED_ORIGINS else ["*"],
    allow_credentials=bool(ALLOWED_ORIGINS),
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def healthcheck():
    return {"status": "ok", "service": "quant-terminal"}

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def get_current_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> DBUser:
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        sub = payload.get("sub")
        user_id = int(sub) if sub is not None else None
    except (JWTError, ValueError, TypeError):
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    if user_id is None:
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    user = db.query(DBUser).filter(DBUser.id == user_id).first()
    if not user:
        raise HTTPException(status_code=401, detail="User not found")
    return user

def get_user_holdings(db: Session, user_id: int, product_id: int) -> int:
    bought = sum(t[0] for t in db.query(DBTrade.quantity)
                 .filter(DBTrade.buyer_id == user_id, DBTrade.product_id == product_id).all()) or 0
    sold   = sum(t[0] for t in db.query(DBTrade.quantity)
                 .filter(DBTrade.seller_id == user_id, DBTrade.product_id == product_id).all()) or 0
    return bought - sold

def get_active_sell_commitments(db: Session, user_id: int, product_id: int) -> int:
    return sum(q[0] for q in db.query(DBOrder.quantity)
               .filter(DBOrder.user_id == user_id, DBOrder.product_id == product_id,
                       DBOrder.type == "SELL",
                       DBOrder.status.in_(["PENDING", "PARTIAL"])).all()) or 0

def get_active_buy_commitments(db: Session, user_id: int) -> float:
    return sum(p * q for p, q in db.query(DBOrder.price, DBOrder.quantity)
               .filter(DBOrder.user_id == user_id,
                       DBOrder.type == "BUY",
                       DBOrder.status.in_(["PENDING", "PARTIAL"])).all()) or 0.0

# ── STARTUP ──────────────────────────────────────────────────────────────────

def startup_seed_sync():
    db = SessionLocal()
    try:
        for p in PRODUCTS:
            if not db.query(DBProduct).filter(DBProduct.name == p["name"]).first():
                db.add(DBProduct(name=p["name"], base_price=p["base_price"]))
        db.commit()

        for p in db.query(DBProduct).all():
            recent_trades = (db.query(DBTrade)
                             .filter(DBTrade.product_id == p.pid)
                             .order_by(DBTrade.id.desc())
                             .limit(200)
                             .all())
            if recent_trades:
                for t in reversed(recent_trades):
                    record_price(p.pid, t.price, t.timestamp, t.quantity)
            else:
                last_prices[p.pid] = p.base_price

        # Reload open limit orders into in-memory order books after restart
        order_books.clear()
        cancelled_order_ids.clear()
        open_orders = (db.query(DBOrder)
                       .filter(DBOrder.status.in_(["PENDING", "PARTIAL"]))
                       .order_by(DBOrder.id.asc())
                       .all())
        for o in open_orders:
            if o.type == "BUY":
                heapq.heappush(order_books[o.product_id]["BUY"], (-o.price, o.id, o.quantity, o.user_id))
            elif o.type == "SELL":
                heapq.heappush(order_books[o.product_id]["SELL"], (o.price, o.id, o.quantity, o.user_id))

        for u in SEED_USERS:
            if not db.query(DBUser).filter(DBUser.name == u["name"]).first():
                db.add(DBUser(name=u["name"], hashed_password=pwd_context.hash(u["password"]),
                               role=u["role"], wallet_balance=u["wallet"]))
        db.commit()

        admin = db.query(DBUser).filter(DBUser.name == "admin").first()
        for bot_name, product_name in BOT_PRODUCT_ASSIGNMENTS.items():
            bot = db.query(DBUser).filter(DBUser.name == bot_name).first()
            if not bot:
                bot = DBUser(name=bot_name, hashed_password=pwd_context.hash("bot_secret"),
                              role="user", wallet_balance=10_000_000.0)
                db.add(bot); db.commit(); db.refresh(bot)
            BOT_IDS[bot_name] = bot.id
            product = db.query(DBProduct).filter(DBProduct.name == product_name).first()
            if get_user_holdings(db, bot.id, product.pid) < 500:
                db.add(DBTrade(product_id=product.pid, price=product.base_price,
                               quantity=2000, buyer_id=bot.id, seller_id=admin.id))
        db.commit()
    finally:
        db.close()

@app.on_event("startup")
async def startup():
    global bot_semaphore
    bot_semaphore = asyncio.Semaphore(3)
    await asyncio.to_thread(startup_seed_sync)

    for i, (bot_name, product_name) in enumerate(BOT_PRODUCT_ASSIGNMENTS.items()):
        asyncio.create_task(single_bot_loop(bot_name, product_name, initial_delay=1 + i * 0.15))
    asyncio.create_task(cleanup_old_records_loop())

def cleanup_old_records_sync():
    db = SessionLocal()
    try:
        bot_ids = list(BOT_IDS.values())
        # 1. Keep only the latest 200 CLOSED (FILLED/CANCELLED) orders
        closed_ids = [
            oid for (oid,) in db.query(DBOrder.id)
            .filter(DBOrder.status.in_(["FILLED", "CANCELLED"]))
            .order_by(DBOrder.id.desc())
            .offset(200)
            .all()
        ]
        if closed_ids:
            db.query(DBOrder).filter(DBOrder.id.in_(closed_ids)).delete(synchronize_session=False)
            cancelled_order_ids.difference_update(closed_ids)

        # 2. Keep only the latest 500 bot-to-bot trades (preserve all user/admin trades)
        if bot_ids:
            old_bot_trade_ids = [
                tid for (tid,) in db.query(DBTrade.id)
                .filter(DBTrade.buyer_id.in_(bot_ids), DBTrade.seller_id.in_(bot_ids))
                .order_by(DBTrade.id.desc())
                .offset(500)
                .all()
            ]
            if old_bot_trade_ids:
                db.query(DBTrade).filter(DBTrade.id.in_(old_bot_trade_ids)).delete(synchronize_session=False)

        db.commit()
    except Exception as e:
        print(f"[DB CLEANUP ERROR] {e}")
        db.rollback()
    finally:
        db.close()

async def cleanup_old_records_loop():
    """Periodically prune old bot-to-bot trades and closed orders so DB stays light."""
    while True:
        await asyncio.sleep(300)  # every 5 minutes
        await asyncio.to_thread(cleanup_old_records_sync)

# ── BOT ENGINE ───────────────────────────────────────────────────────────────

async def single_bot_loop(bot_name: str, product_name: str, initial_delay: float):
    await asyncio.sleep(initial_delay)
    while True:
        try:
            await run_bot_cycle(bot_name, product_name)
        except Exception as e:
            print(f"[{bot_name} ERROR] {e}")
        await asyncio.sleep(random.uniform(1.5, 3.0))

def run_bot_cycle_sync(bot_name: str, product_name: str):
    db = SessionLocal()
    try:
        bot_id  = BOT_IDS.get(bot_name)
        product = db.query(DBProduct).filter(DBProduct.name == product_name).first()
        if not bot_id or not product:
            return [], None
        pid  = product.pid
        mid  = last_prices.get(pid, product.base_price)

        # Gentle fair-price walk + inventory skew
        drift = random.gauss(0, mid * 0.004)
        fair  = max(product.base_price * 0.50, min(product.base_price * 2.00, mid + drift))

        bot_user = db.query(DBUser).filter(DBUser.id == bot_id).first()
        holdings = get_user_holdings(db, bot_id, pid)
        if holdings > 3000:
            fair *= 0.998
        elif holdings < 500:
            fair *= 1.002

        half_spread = random.uniform(0.002, 0.008)
        bid_price   = max(0.01, round(fair * (1 - half_spread), 2))
        ask_price   = max(bid_price + 0.01, round(fair * (1 + half_spread), 2))
        bid_qty     = random.randint(2, 10)
        ask_qty     = random.randint(2, 10)

        trades = []
        last_otype = "BUY"
        last_price_quoted = bid_price
        last_qty_quoted = bid_qty

        with product_locks[pid]:
            # Remove bot's stale open quotes from both DB and in-memory heaps
            old_ids = [
                oid for (oid,) in db.query(DBOrder.id).filter(
                    DBOrder.user_id == bot_id,
                    DBOrder.product_id == pid,
                    DBOrder.status.in_(["PENDING", "PARTIAL"])
                ).all()
            ]
            if old_ids:
                db.query(DBOrder).filter(DBOrder.id.in_(old_ids)).update({"status": "CANCELLED"}, synchronize_session=False)
                cancelled_order_ids.update(old_ids)
                db.commit()
                order_books[pid]["BUY"]  = [b for b in order_books[pid]["BUY"]  if b[3] != bot_id]
                order_books[pid]["SELL"] = [s for s in order_books[pid]["SELL"] if s[3] != bot_id]
                heapq.heapify(order_books[pid]["BUY"])
                heapq.heapify(order_books[pid]["SELL"])

            avail_funds = bot_user.wallet_balance - get_active_buy_commitments(db, bot_id)
            if avail_funds >= bid_price * bid_qty:
                buy_order = DBOrder(user_id=bot_id, product_id=pid, price=bid_price, quantity=bid_qty, type="BUY")
                db.add(buy_order); db.commit(); db.refresh(buy_order)
                heapq.heappush(order_books[pid]["BUY"], (-bid_price, buy_order.id, bid_qty, bot_id))

            avail_holdings = holdings - get_active_sell_commitments(db, bot_id, pid)
            if avail_holdings >= ask_qty:
                sell_order = DBOrder(user_id=bot_id, product_id=pid, price=ask_price, quantity=ask_qty, type="SELL")
                db.add(sell_order); db.commit(); db.refresh(sell_order)
                heapq.heappush(order_books[pid]["SELL"], (ask_price, sell_order.id, ask_qty, bot_id))
                last_otype = "SELL"
                last_price_quoted = ask_price
                last_qty_quoted = ask_qty

            trades = match_orders_sync(db, pid)

        bot_event = None
        if random.random() > 0.6:
            bot_event = {
                "type": "BOT_ORDER", "bot": bot_name, "product": product_name,
                "product_id": pid, "order_type": last_otype, "price": last_price_quoted, "qty": last_qty_quoted
            }
        return trades, bot_event
    finally:
        db.close()

async def run_bot_cycle(bot_name: str, product_name: str):
    if bot_semaphore:
        async with bot_semaphore:
            trades, bot_event = await asyncio.to_thread(run_bot_cycle_sync, bot_name, product_name)
    else:
        trades, bot_event = await asyncio.to_thread(run_bot_cycle_sync, bot_name, product_name)

    for t in trades:
        await manager.broadcast(json.dumps(t))
    if bot_event:
        await manager.broadcast(json.dumps(bot_event))
    await manager.broadcast(json.dumps({"type": "UPDATE_BOOK"}))

# ── ORDER MATCHING ───────────────────────────────────────────────────────────

def match_orders_sync(db: Session, pid: int) -> list:
    executed_trades = []
    buys  = order_books[pid]["BUY"]
    sells = order_books[pid]["SELL"]

    while buys and sells:
        # Drain stale buy entries (fast in-memory check first)
        while buys:
            if buys[0][1] in cancelled_order_ids:
                heapq.heappop(buys)
                continue
            top = db.query(DBOrder).filter(DBOrder.id == buys[0][1]).first()
            if top and top.status in ("PENDING", "PARTIAL"): break
            cancelled_order_ids.add(buys[0][1])
            heapq.heappop(buys)
        # Drain stale sell entries (fast in-memory check first)
        while sells:
            if sells[0][1] in cancelled_order_ids:
                heapq.heappop(sells)
                continue
            top = db.query(DBOrder).filter(DBOrder.id == sells[0][1]).first()
            if top and top.status in ("PENDING", "PARTIAL"): break
            cancelled_order_ids.add(sells[0][1])
            heapq.heappop(sells)
        if not buys or not sells: break

        best_buy  = -buys[0][0]
        best_sell =  sells[0][0]
        if best_buy < best_sell: break

        b_neg, b_oid, b_qty, buyer_id  = heapq.heappop(buys)
        s_price, s_oid, s_qty, seller_id = heapq.heappop(sells)
        b_price = -b_neg

        # Self-Trade Prevention: cancel the older order and keep the newer one
        if buyer_id == seller_id:
            if b_oid < s_oid:
                db.query(DBOrder).filter(DBOrder.id == b_oid).update({"status": "CANCELLED"}, synchronize_session=False)
                cancelled_order_ids.add(b_oid)
                heapq.heappush(sells, (s_price, s_oid, s_qty, seller_id))
            else:
                db.query(DBOrder).filter(DBOrder.id == s_oid).update({"status": "CANCELLED"}, synchronize_session=False)
                cancelled_order_ids.add(s_oid)
                heapq.heappush(buys, (-b_price, b_oid, b_qty, buyer_id))
            db.commit()
            continue

        trade_qty   = min(b_qty, s_qty)
        # Price-time priority: execute at the resting (maker) order's price
        trade_price = round(s_price if b_oid > s_oid else b_price, 2)

        buyer  = db.query(DBUser).filter(DBUser.id == buyer_id).first()
        seller = db.query(DBUser).filter(DBUser.id == seller_id).first()

        if buyer and buyer.role != "admin" and buyer.wallet_balance < trade_qty * trade_price:
            db.query(DBOrder).filter(DBOrder.id == b_oid).update({"status": "CANCELLED"}, synchronize_session=False)
            cancelled_order_ids.add(b_oid)
            db.commit()
            heapq.heappush(sells, (s_price, s_oid, s_qty, seller_id))
            continue

        record_price(pid, trade_price, qty=trade_qty)

        if buyer:  buyer.wallet_balance  -= trade_qty * trade_price
        if seller: seller.wallet_balance += trade_qty * trade_price

        db.add(DBTrade(product_id=pid, price=trade_price, quantity=trade_qty,
                       buyer_id=buyer_id, seller_id=seller_id))
        db.query(DBOrder).filter(DBOrder.id.in_([b_oid, s_oid])).update(
            {"status": "FILLED"}, synchronize_session=False)

        if b_qty > trade_qty:
            rem = b_qty - trade_qty
            heapq.heappush(buys, (-b_price, b_oid, rem, buyer_id))
            db.query(DBOrder).filter(DBOrder.id == b_oid).update(
                {"status": "PARTIAL", "quantity": rem}, synchronize_session=False)
        if s_qty > trade_qty:
            rem = s_qty - trade_qty
            heapq.heappush(sells, (s_price, s_oid, rem, seller_id))
            db.query(DBOrder).filter(DBOrder.id == s_oid).update(
                {"status": "PARTIAL", "quantity": rem}, synchronize_session=False)
        db.commit()

        executed_trades.append({
            "type": "TRADE", "product_id": pid, "price": trade_price,
            "quantity": trade_qty,
            "buyer":  buyer.name  if buyer  else "?",
            "seller": seller.name if seller else "?",
            "timestamp": datetime.now(timezone.utc).isoformat()
        })

    return executed_trades

# ── SCHEMAS ──────────────────────────────────────────────────────────────────

class UserRequest(BaseModel):
    name: str
    password: str

class OrderRequest(BaseModel):
    product_id: int
    price: float = Field(default=0.0, ge=0)
    quantity: int = Field(..., gt=0)
    type: Literal["BUY", "SELL"]
    market: bool = False

# ── AUTH ROUTES ───────────────────────────────────────────────────────────────

@app.post("/signup")
def create_user(user: UserRequest, db: Session = Depends(get_db)):
    if db.query(DBUser).filter(DBUser.name == user.name).first():
        raise HTTPException(status_code=400, detail="Username taken")
    db.add(DBUser(name=user.name, hashed_password=pwd_context.hash(user.password),
                   role="user", wallet_balance=100_000.0))
    db.commit()
    return {"message": "Created"}

@app.post("/login")
def login(form: OAuth2PasswordRequestForm = Depends(), db: Session = Depends(get_db)):
    user = db.query(DBUser).filter(DBUser.name == form.username).first()
    if not user or not pwd_context.verify(form.password, user.hashed_password):
        raise HTTPException(status_code=400, detail="Invalid credentials")
    token = jwt.encode(
        {"sub": str(user.id), "exp": datetime.now(timezone.utc) + timedelta(minutes=300)},
        SECRET_KEY, algorithm=ALGORITHM
    )
    return {"access_token": token}

# ── MARKET DATA ROUTES ────────────────────────────────────────────────────────

@app.get("/products")
def get_products(db: Session = Depends(get_db)):
    products = []
    for p in db.query(DBProduct).all():
        lp = last_prices.get(p.pid, p.base_price)
        hist = price_history.get(p.pid, [])
        change_pct = 0.0
        if len(hist) >= 2:
            first = hist[0]["price"]
            change_pct = round((lp - first) / first * 100, 2) if first else 0
        products.append({
            "pid": p.pid, "name": p.name,
            "last_price": lp, "change_pct": change_pct
        })
    return products

@app.get("/order-book/{pid}")
def get_order_book(pid: int, db: Session = Depends(get_db)):
    active_ids = {
        oid for (oid,) in db.query(DBOrder.id)
        .filter(DBOrder.product_id == pid, DBOrder.status.in_(["PENDING", "PARTIAL"]))
        .all()
    }
    buys  = sorted([b for b in order_books[pid]["BUY"]  if b[1] in active_ids], key=lambda x: -x[0])
    sells = sorted([s for s in order_books[pid]["SELL"] if s[1] in active_ids], key=lambda x:  x[0])
    return {
        "bids": [{"price": -b[0], "qty": b[2]} for b in buys[:15]],
        "asks": [{"price":  s[0], "qty": s[2]} for s in sells[:15]],
    }

@app.get("/trade-history/{pid}")
def get_trade_history(pid: int, limit: int = 100,
                      current_user: DBUser = Depends(get_current_user),
                      db: Session = Depends(get_db)):
    trades = (db.query(DBTrade)
              .filter(DBTrade.product_id == pid,
                      or_(DBTrade.buyer_id == current_user.id,
                          DBTrade.seller_id == current_user.id))
              .order_by(DBTrade.id.desc()).limit(limit).all())
    user_ids = {t.buyer_id for t in trades} | {t.seller_id for t in trades}
    users_map = {
        u.id: u.name
        for u in db.query(DBUser).filter(DBUser.id.in_(user_ids)).all()
    } if user_ids else {}
    return [
        {
            "id": t.id, "price": t.price, "quantity": t.quantity,
            "buyer":  users_map.get(t.buyer_id, "?"),
            "seller": users_map.get(t.seller_id, "?"),
            "timestamp": t.timestamp.isoformat() if t.timestamp else None
        }
        for t in trades
    ]

@app.delete("/trades")
async def clear_trades(pid: Optional[int] = None,
                       current_user: DBUser = Depends(get_current_user),
                       db: Session = Depends(get_db)):
    if current_user.role != "admin":
        raise HTTPException(status_code=403, detail="Admin privileges required")
    if pid is not None:
        product = db.query(DBProduct).filter(DBProduct.pid == pid).first()
        if not product:
            raise HTTPException(status_code=404, detail="Product not found")
        deleted = db.query(DBTrade).filter(DBTrade.product_id == pid).delete(synchronize_session=False)
        price_history[pid] = []
        last_prices[pid] = product.base_price
    else:
        deleted = db.query(DBTrade).delete(synchronize_session=False)
        for p in db.query(DBProduct).all():
            price_history[p.pid] = []
            last_prices[p.pid] = p.base_price

    # Re-seed bot inventory so bots can keep providing two-sided liquidity
    admin = db.query(DBUser).filter(DBUser.name == "admin").first()
    if admin:
        for bot_name, product_name in BOT_PRODUCT_ASSIGNMENTS.items():
            bot_id = BOT_IDS.get(bot_name)
            p = db.query(DBProduct).filter(DBProduct.name == product_name).first()
            if bot_id and p and (pid is None or p.pid == pid):
                if get_user_holdings(db, bot_id, p.pid) < 500:
                    db.add(DBTrade(product_id=p.pid, price=p.base_price,
                                   quantity=2000, buyer_id=bot_id, seller_id=admin.id))
    db.commit()
    await manager.broadcast(json.dumps({"type": "TRADES_CLEARED", "product_id": pid}))
    return {"message": "Trades cleared from database", "deleted": deleted}

def _reset_all_sync():
    db = SessionLocal()
    try:
        products = db.query(DBProduct).all()
        locks = [product_locks[p.pid] for p in products]
        for lk in locks:
            lk.acquire()
        try:
            del_trades = db.query(DBTrade).delete(synchronize_session=False)
            del_orders = db.query(DBOrder).delete(synchronize_session=False)
            order_books.clear()
            cancelled_order_ids.clear()

            for p in products:
                price_history[p.pid] = []
                last_prices[p.pid] = p.base_price

            seed_wallets = {u["name"]: u["wallet"] for u in SEED_USERS}
            for u in db.query(DBUser).all():
                if u.name in seed_wallets:
                    u.wallet_balance = seed_wallets[u.name]
                elif u.name in BOT_PRODUCT_ASSIGNMENTS:
                    u.wallet_balance = 10_000_000.0
                else:
                    u.wallet_balance = 100_000.0

            admin = db.query(DBUser).filter(DBUser.name == "admin").first()
            if admin:
                for bot_name, product_name in BOT_PRODUCT_ASSIGNMENTS.items():
                    bot_id = BOT_IDS.get(bot_name)
                    p = next((x for x in products if x.name == product_name), None)
                    if bot_id and p:
                        db.add(DBTrade(product_id=p.pid, price=p.base_price,
                                       quantity=2000, buyer_id=bot_id, seller_id=admin.id))
            db.commit()
            return {"deleted_trades": del_trades, "deleted_orders": del_orders}
        finally:
            for lk in reversed(locks):
                lk.release()
    finally:
        db.close()

@app.post("/reset-all")
async def reset_all(current_user: DBUser = Depends(get_current_user)):
    if current_user.role != "admin":
        raise HTTPException(status_code=403, detail="Admin privileges required")
    counts = await asyncio.to_thread(_reset_all_sync)
    await manager.broadcast(json.dumps({"type": "TRADES_CLEARED", "product_id": None}))
    await manager.broadcast(json.dumps({"type": "UPDATE_BOOK"}))
    return {"message": "All trades, orders, prices, and wallets reset", **counts}

@app.get("/price-history/{pid}")
def get_price_history(pid: int):
    return price_history.get(pid, [])

# ── ORDER ROUTES ──────────────────────────────────────────────────────────────

def _place_order_sync(order: OrderRequest, user_id: int):
    db = SessionLocal()
    try:
        current_user = db.query(DBUser).filter(DBUser.id == user_id).first()
        if not current_user:
            raise HTTPException(status_code=401, detail="User not found")
        product = db.query(DBProduct).filter(DBProduct.pid == order.product_id).first()
        if not product:
            raise HTTPException(status_code=400, detail="Invalid product")

        is_admin_or_exempt = current_user.role in ("admin", "seller") or current_user.id in BOT_IDS.values()

        # ── INSTANT MARKET ORDER (Order Book Sweep) ──
        if order.market:
            if order.type == "SELL" and not is_admin_or_exempt:
                avail = (get_user_holdings(db, current_user.id, order.product_id)
                         - get_active_sell_commitments(db, current_user.id, order.product_id))
                if order.quantity > avail:
                    raise HTTPException(status_code=400, detail="Insufficient holdings for Market Sell")

            executed_trades = []
            remaining = order.quantity
            filled_qty = 0
            total_value = 0.0

            with product_locks[order.product_id]:
                book_side = order_books[order.product_id]["SELL" if order.type == "BUY" else "BUY"]
                skipped_self = []

                while remaining > 0 and book_side:
                    entry = heapq.heappop(book_side)
                    if order.type == "BUY":
                        level_price, oid, o_qty, counter_id = entry
                    else:
                        neg_price, oid, o_qty, counter_id = entry
                        level_price = -neg_price

                    if oid in cancelled_order_ids:
                        continue
                    db_order = db.query(DBOrder).filter(DBOrder.id == oid).first()
                    if not db_order or db_order.status not in ("PENDING", "PARTIAL"):
                        cancelled_order_ids.add(oid)
                        continue

                    if counter_id == current_user.id:
                        skipped_self.append(entry)
                        continue

                    counter_user = db.query(DBUser).filter(DBUser.id == counter_id).first()
                    trade_qty = min(remaining, o_qty)
                    trade_price = round(level_price, 2)

                    if order.type == "BUY":
                        if current_user.role != "admin":
                            avail_funds = current_user.wallet_balance - get_active_buy_commitments(db, current_user.id)
                            max_affordable = int(avail_funds // trade_price)
                            if max_affordable <= 0:
                                heapq.heappush(book_side, entry)
                                break
                            trade_qty = min(trade_qty, max_affordable)
                        buyer, seller = current_user, counter_user
                    else:
                        if counter_user and counter_user.role != "admin" and counter_user.wallet_balance < trade_qty * trade_price:
                            db.query(DBOrder).filter(DBOrder.id == oid).update({"status": "CANCELLED"}, synchronize_session=False)
                            cancelled_order_ids.add(oid)
                            db.commit()
                            continue
                        buyer, seller = counter_user, current_user

                    cost = trade_qty * trade_price
                    if buyer:  buyer.wallet_balance  -= cost
                    if seller: seller.wallet_balance += cost

                    db.add(DBTrade(
                        product_id=order.product_id, price=trade_price, quantity=trade_qty,
                        buyer_id=buyer.id if buyer else current_user.id,
                        seller_id=seller.id if seller else current_user.id
                    ))

                    if o_qty > trade_qty:
                        rem_counter = o_qty - trade_qty
                        db.query(DBOrder).filter(DBOrder.id == oid).update(
                            {"status": "PARTIAL", "quantity": rem_counter}, synchronize_session=False)
                        if order.type == "BUY":
                            heapq.heappush(book_side, (level_price, oid, rem_counter, counter_id))
                        else:
                            heapq.heappush(book_side, (-level_price, oid, rem_counter, counter_id))
                    else:
                        db.query(DBOrder).filter(DBOrder.id == oid).update(
                            {"status": "FILLED"}, synchronize_session=False)

                    db.commit()
                    record_price(order.product_id, trade_price, qty=trade_qty)

                    remaining -= trade_qty
                    filled_qty += trade_qty
                    total_value += cost

                    executed_trades.append({
                        "type": "TRADE", "product_id": order.product_id,
                        "price": trade_price, "quantity": trade_qty,
                        "buyer":  buyer.name  if buyer  else "?",
                        "seller": seller.name if seller else "?",
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    })

                for s_entry in skipped_self:
                    heapq.heappush(book_side, s_entry)

            if filled_qty == 0:
                raise HTTPException(status_code=400, detail="No liquidity available in order book")

            avg_price = round(total_value / filled_qty, 2)
            return executed_trades, {
                "message": "Market Order Filled" if remaining == 0 else "Market Order Partially Filled",
                "filled_qty": filled_qty,
                "avg_price": avg_price,
                "price": avg_price
            }

        # ── LIMIT ORDER ──
        if order.price <= 0:
            raise HTTPException(status_code=400, detail="Price must be greater than 0 for Limit Orders")
        if order.type == "BUY":
            if current_user.role != "admin":
                avail_funds = current_user.wallet_balance - get_active_buy_commitments(db, current_user.id)
                if avail_funds < order.price * order.quantity:
                    raise HTTPException(status_code=400, detail="Insufficient available funds (check open buy orders)")
        else:
            if not is_admin_or_exempt:
                avail = (get_user_holdings(db, current_user.id, order.product_id)
                         - get_active_sell_commitments(db, current_user.id, order.product_id))
                if order.quantity > avail:
                    raise HTTPException(status_code=400, detail="Naked shorting not allowed")

        with product_locks[order.product_id]:
            new_order = DBOrder(user_id=current_user.id, product_id=order.product_id,
                                price=round(order.price, 2), quantity=order.quantity, type=order.type)
            db.add(new_order); db.commit(); db.refresh(new_order)

            if order.type == "BUY":
                heapq.heappush(order_books[order.product_id]["BUY"],
                               (-new_order.price, new_order.id, order.quantity, current_user.id))
            else:
                heapq.heappush(order_books[order.product_id]["SELL"],
                               (new_order.price, new_order.id, order.quantity, current_user.id))

            trades = match_orders_sync(db, order.product_id)
        return trades, {"message": "Limit Order Placed", "order_id": new_order.id}
    finally:
        db.close()

@app.post("/place-order")
async def place_order(order: OrderRequest, current_user: DBUser = Depends(get_current_user)):
    trades, resp = await asyncio.to_thread(_place_order_sync, order, current_user.id)
    for t in trades:
        await manager.broadcast(json.dumps(t))
    await manager.broadcast(json.dumps({"type": "UPDATE_BOOK"}))
    return resp

@app.get("/my-orders")
def get_my_orders(current_user: DBUser = Depends(get_current_user),
                  db: Session = Depends(get_db)):
    orders = (db.query(DBOrder)
              .filter(DBOrder.user_id == current_user.id,
                      DBOrder.status.in_(["PENDING", "PARTIAL"]))
              .order_by(DBOrder.id.desc()).limit(50).all())
    result = []
    for o in orders:
        product = db.query(DBProduct).filter(DBProduct.pid == o.product_id).first()
        lp = last_prices.get(o.product_id, 0)
        result.append({
            "id": o.id,
            "product_name": product.name if product else "?",
            "product_id": o.product_id,
            "price": o.price,
            "quantity": o.quantity,
            "type": o.type,
            "status": o.status,
            "last_price": lp,
            "distance_pct": round((o.price - lp) / lp * 100, 2) if lp else 0
        })
    return result

@app.delete("/orders/{oid}")
async def cancel_order(oid: int, current_user: DBUser = Depends(get_current_user),
                       db: Session = Depends(get_db)):
    order = db.query(DBOrder).filter(DBOrder.id == oid,
                                      DBOrder.user_id == current_user.id).first()
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    if order.status not in ("PENDING", "PARTIAL"):
        raise HTTPException(status_code=400, detail="Order cannot be cancelled")
    with product_locks[order.product_id]:
        db.query(DBOrder).filter(DBOrder.id == oid).update({"status": "CANCELLED"})
        cancelled_order_ids.add(oid)
        db.commit()
    await manager.broadcast(json.dumps({"type": "UPDATE_BOOK"}))
    return {"message": "Order cancelled"}

# ── BOT TRIGGER ROUTE ─────────────────────────────────────────────────────────

@app.post("/trigger-bots/{pid}")
async def trigger_bots_endpoint(pid: int, db: Session = Depends(get_db),
                                 current_user: DBUser = Depends(get_current_user)):
    product = db.query(DBProduct).filter(DBProduct.pid == pid).first()
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")
    bot_names = [bn for bn, pn in BOT_PRODUCT_ASSIGNMENTS.items() if pn == product.name]
    await asyncio.gather(*[run_bot_cycle(bn, product.name) for bn in bot_names],
                          return_exceptions=True)
    return {"message": f"Triggered {len(bot_names)} market makers", "product": product.name}

# ── PORTFOLIO ROUTE ───────────────────────────────────────────────────────────

@app.get("/portfolio")
def get_portfolio(current_user: DBUser = Depends(get_current_user),
                  db: Session = Depends(get_db)):
    holdings = []
    total_realized = 0.0

    for p in db.query(DBProduct).all():
        net_qty = get_user_holdings(db, current_user.id, p.pid)
        lp = last_prices.get(p.pid, p.base_price)

        buys  = db.query(DBTrade).filter(DBTrade.buyer_id  == current_user.id,
                                          DBTrade.product_id == p.pid).all()
        sells = db.query(DBTrade).filter(DBTrade.seller_id == current_user.id,
                                          DBTrade.product_id == p.pid).all()

        buy_qty  = sum(t.quantity for t in buys)
        buy_cost = sum(t.price * t.quantity for t in buys)
        avg_buy  = buy_cost / buy_qty if buy_qty else 0.0

        sell_qty     = sum(t.quantity for t in sells)
        sell_revenue = sum(t.price * t.quantity for t in sells)
        avg_sell     = sell_revenue / sell_qty if sell_qty else 0.0

        # Realized P&L: (avg sell - avg buy) × units sold
        realized_pnl = (avg_sell - avg_buy) * sell_qty if avg_buy and sell_qty else 0.0
        total_realized += realized_pnl

        val = net_qty * lp
        inv = avg_buy * net_qty if avg_buy else 0.0
        unrealized_pnl = val - inv
        pnl_pct = (unrealized_pnl / inv * 100) if inv else 0.0

        holdings.append({
            "product_id":    p.pid,
            "product_name":  p.name,
            "quantity":      net_qty,
            "last_price":    lp,
            "avg_buy_price": avg_buy,
            "value":         val,
            "invested":      inv,
            "unrealized_pnl": unrealized_pnl,
            "realized_pnl":   realized_pnl,
            "pnl_pct":       pnl_pct,
            "sell_qty":      sell_qty,
            "sell_revenue":  sell_revenue,
        })

    h_val = sum(h["value"] for h in holdings)
    total_unrealized = sum(h["unrealized_pnl"] for h in holdings)

    return {
        "name":             current_user.name,
        "role":             current_user.role,
        "wallet":           current_user.wallet_balance,
        "holdings":         holdings,
        "holdings_value":   h_val,
        "total_unrealized": total_unrealized,
        "total_realized":   total_realized,
        "total_pnl":        total_unrealized + total_realized,
        "net_worth":        current_user.wallet_balance + h_val,
    }

# ── WEBSOCKET ─────────────────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            await asyncio.sleep(30)
            await ws.send_text(json.dumps({"type": "PING"}))
    except:
        manager.disconnect(ws)
