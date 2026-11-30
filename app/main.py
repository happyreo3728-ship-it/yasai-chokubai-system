from datetime import datetime
from pathlib import Path
from typing import List, Optional
import uuid

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.database import get_connection, init_db

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"
UPLOAD_DIR = STATIC_DIR / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

ALLOWED_MIME_TYPES = {"image/jpeg", "image/png", "image/webp"}
MAX_IMAGE_BYTES = 10 * 1024 * 1024  # 10MB

app = FastAPI(title="旬菜ライブ直売システム", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

@app.on_event("startup")
def on_startup():
    init_db()

# --- Pydantic Models ---
class VegetableCreate(BaseModel):
    scene_id: int
    name: str = Field(..., min_length=1, max_length=60)
    price: int = Field(..., gt=0, le=500000)
    unit: str = Field(default="1袋", max_length=30)
    stock: int = Field(default=10, ge=0, le=10000)
    is_seasonal: bool = True
    is_published: bool = True
    hotspot_x: float = Field(..., ge=0.0, le=98.0)
    hotspot_y: float = Field(..., ge=0.0, le=98.0)
    hotspot_w: float = Field(..., ge=2.0, le=100.0)
    hotspot_h: float = Field(..., ge=2.0, le=100.0)
    comment: str = Field(default="", max_length=300)

class PriceReplaceRequest(BaseModel):
    new_price: int = Field(..., gt=0, le=500000)
    reason: str = Field(default="価格改定・差し替え", max_length=100)

class VegetableUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=60)
    unit: Optional[str] = Field(default=None, max_length=30)
    stock: Optional[int] = Field(default=None, ge=0, le=10000)
    is_seasonal: Optional[bool] = None
    is_published: Optional[bool] = None
    comment: Optional[str] = Field(default=None, max_length=300)

class CartItemInput(BaseModel):
    vegetable_id: int
    quantity: int = Field(..., gt=0, le=100)
    expected_price: Optional[int] = None

class OrderCreateRequest(BaseModel):
    customer_name: str = Field(..., min_length=1, max_length=60)
    customer_phone: str = Field(..., min_length=6, max_length=25)
    customer_address: str = Field(..., min_length=3, max_length=200)
    items: List[CartItemInput] = Field(..., min_length=1)

class OrderStatusUpdate(BaseModel):
    status: str = Field(..., pattern="^(未対応|収穫・梱包中|発送完了|キャンセル)$")

class StreamCreateRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=120)
    stream_type: str = Field(..., pattern="^(live|vod)$")
    video_url: str = Field(..., min_length=3, max_length=500)
    description: str = Field(default="", max_length=300)

class CallStatusUpdate(BaseModel):
    call_status: str = Field(..., pattern="^(open|busy|closed)$")
    farmer_message: str = Field(..., min_length=1, max_length=200)

class CallRequestCreate(BaseModel):
    caller_name: str = Field(..., min_length=1, max_length=50)
    vegetable_topic: str = Field(default="", max_length=80)

# --- WebSocket Connection Manager (リアルタイム価格・在庫・通話通知) ---
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        dead = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                dead.append(connection)
        for d in dead:
            self.disconnect(d)

manager = ConnectionManager()

@app.websocket("/ws/live")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_json()
            # WebRTCシグナリングや通話呼び出し通知をブロードキャスト
            await manager.broadcast(data)
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# --- Pages ---
@app.get("/")
def serve_index():
    return FileResponse(STATIC_DIR / "index.html")

# --- Public API ---
@app.get("/api/storefront")
def get_storefront_data():
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM farm_scenes WHERE is_active = 1 ORDER BY id DESC LIMIT 1")
        scene = cur.fetchone()
        if not scene:
            raise HTTPException(status_code=404, detail="表示可能な直売シーンが設定されていません。")

        cur.execute(
            "SELECT * FROM vegetables WHERE scene_id = ? AND is_published = 1 ORDER BY id ASC",
            (scene["id"],)
        )
        vegetables = [dict(row) for row in cur.fetchall()]

        cur.execute("SELECT * FROM streams WHERE is_active = 1 ORDER BY id DESC")
        streams = [dict(row) for row in cur.fetchall()]

        cur.execute("SELECT * FROM farm_settings WHERE id = 1")
        settings = dict(cur.fetchone())

        return {
            "scene": dict(scene),
            "vegetables": vegetables,
            "streams": streams,
            "farm_settings": settings,
        }
    finally:
        conn.close()

@app.post("/api/orders")
async def create_order(payload: OrderCreateRequest):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("BEGIN IMMEDIATE")

        total_price = 0
        validated_items = []

        for item in payload.items:
            cur.execute("SELECT * FROM vegetables WHERE id = ? AND is_published = 1", (item.vegetable_id,))
            veg = cur.fetchone()
            if not veg:
                conn.rollback()
                raise HTTPException(status_code=404, detail=f"商品ID {item.vegetable_id} は現在販売されていません。")

            if item.expected_price is not None and veg["price"] != item.expected_price:
                conn.rollback()
                raise HTTPException(
                    status_code=409,
                    detail=f"「{veg['name']}」の価格が {veg['price']}円 に差し替えられました。最新の価格をご確認のうえ再度お試しください。"
                )

            if veg["stock"] < item.quantity:
                conn.rollback()
                raise HTTPException(
                    status_code=409,
                    detail=f"「{veg['name']}」の在庫が不足しています（残り {veg['stock']} 点）。"
                )

            subtotal = veg["price"] * item.quantity
            total_price += subtotal
            validated_items.append({
                "vegetable_id": veg["id"],
                "vegetable_name": veg["name"],
                "unit_price": veg["price"],
                "quantity": item.quantity,
                "subtotal": subtotal,
            })

            cur.execute(
                "UPDATE vegetables SET stock = stock - ?, updated_at = ? WHERE id = ?",
                (item.quantity, datetime.now().isoformat(), veg["id"])
            )

        now_iso = datetime.now().isoformat()
        order_code = f"YS-{datetime.now().strftime('%m%d')}-{uuid.uuid4().hex[:5].upper()}"
        cur.execute('''
            INSERT INTO orders (order_code, customer_name, customer_phone, customer_address, total_price, status, created_at)
            VALUES (?, ?, ?, ?, ?, '未対応', ?)
        ''', (order_code, payload.customer_name, payload.customer_phone, payload.customer_address, total_price, now_iso))
        order_id = cur.lastrowid

        for vi in validated_items:
            cur.execute('''
                INSERT INTO order_items (order_id, vegetable_id, vegetable_name, unit_price, quantity, subtotal)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (order_id, vi["vegetable_id"], vi["vegetable_name"], vi["unit_price"], vi["quantity"], vi["subtotal"]))

        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "new_order"})
        return {
            "message": "ご注文を受け付けました！",
            "order_code": order_code,
            "total_price": total_price,
            "items": validated_items,
        }
    except HTTPException:
        raise
    except Exception as e:
        conn.rollback()
        raise HTTPException(status_code=500, detail="注文処理中にエラーが発生しました。") from e
    finally:
        conn.close()

@app.post("/api/calls/request")
async def request_farmer_call(payload: CallRequestCreate):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT call_status FROM farm_settings WHERE id = 1")
        row = cur.fetchone()
        if not row or row["call_status"] != "open":
            raise HTTPException(status_code=409, detail="現在農家は通話受付中ではありません。ステータスをご確認ください。")

        now_iso = datetime.now().isoformat()
        cur.execute(
            "INSERT INTO call_logs (caller_name, vegetable_topic, status, created_at) VALUES (?, ?, 'requested', ?)",
            (payload.caller_name, payload.vegetable_topic, now_iso)
        )
        call_id = cur.lastrowid
        conn.commit()

        await manager.broadcast({
            "type": "incoming_call",
            "call_id": call_id,
            "caller_name": payload.caller_name,
            "vegetable_topic": payload.vegetable_topic,
        })
        return {"message": "農家へ通話リクエストを送信しました。", "call_id": call_id}
    finally:
        conn.close()

# --- Admin API ---
@app.get("/api/admin/dashboard")
def get_admin_dashboard():
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM farm_scenes ORDER BY id DESC")
        scenes = [dict(r) for r in cur.fetchall()]

        active_scene = next((s for s in scenes if s["is_active"] == 1), scenes[0] if scenes else None)
        vegetables = []
        if active_scene:
            cur.execute("SELECT * FROM vegetables WHERE scene_id = ? ORDER BY id ASC", (active_scene["id"],))
            vegetables = [dict(r) for r in cur.fetchall()]

        cur.execute('''
            SELECT ph.*, v.name AS vegetable_name
            FROM price_history ph
            JOIN vegetables v ON v.id = ph.vegetable_id
            ORDER BY ph.id DESC LIMIT 20
        ''')
        price_history = [dict(r) for r in cur.fetchall()]

        cur.execute("SELECT * FROM orders ORDER BY id DESC LIMIT 50")
        orders = [dict(r) for r in cur.fetchall()]
        for o in orders:
            cur.execute("SELECT * FROM order_items WHERE order_id = ?", (o["id"],))
            o["items"] = [dict(i) for i in cur.fetchall()]

        # 売上集計（キャンセル除外）
        cur.execute("SELECT COALESCE(SUM(total_price), 0) AS total_sales, COUNT(*) AS order_count FROM orders WHERE status != 'キャンセル'")
        sales_summary = dict(cur.fetchone())

        cur.execute('''
            SELECT vegetable_name, SUM(quantity) AS total_qty, SUM(subtotal) AS total_amount
            FROM order_items oi
            JOIN orders o ON o.id = oi.order_id
            WHERE o.status != 'キャンセル'
            GROUP BY vegetable_name
            ORDER BY total_amount DESC
        ''')
        product_sales = [dict(r) for r in cur.fetchall()]

        cur.execute("SELECT * FROM streams ORDER BY id DESC")
        streams = [dict(r) for r in cur.fetchall()]

        cur.execute("SELECT * FROM farm_settings WHERE id = 1")
        farm_settings = dict(cur.fetchone())

        cur.execute("SELECT * FROM call_logs ORDER BY id DESC LIMIT 15")
        call_logs = [dict(r) for r in cur.fetchall()]

        return {
            "active_scene": active_scene,
            "scenes": scenes,
            "vegetables": vegetables,
            "price_history": price_history,
            "orders": orders,
            "sales_summary": sales_summary,
            "product_sales": product_sales,
            "streams": streams,
            "farm_settings": farm_settings,
            "call_logs": call_logs,
        }
    finally:
        conn.close()

@app.post("/api/admin/scenes/upload")
async def upload_scene_photo(title: str = "朝採れ直売写真", file: UploadFile = File(...)):
    if file.content_type not in ALLOWED_MIME_TYPES:
        raise HTTPException(status_code=400, detail="JPG・PNG・WebP形式の画像のみアップロードできます。")

    contents = await file.read()
    if len(contents) == 0:
        raise HTTPException(status_code=400, detail="空のファイルはアップロードできません。")
    if len(contents) > MAX_IMAGE_BYTES:
        raise HTTPException(status_code=400, detail="画像サイズは10MB以下にしてください。")

    ext_map = {"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp"}
    ext = ext_map.get(file.content_type, ".jpg")
    saved_name = f"scene_{uuid.uuid4().hex[:12]}{ext}"
    saved_path = UPLOAD_DIR / saved_name

    try:
        saved_path.write_bytes(contents)
    except Exception as e:
        raise HTTPException(status_code=500, detail="画像の保存に失敗しました。") from e

    conn = get_connection()
    try:
        cur = conn.cursor()
        now_iso = datetime.now().isoformat()
        cur.execute("UPDATE farm_scenes SET is_active = 0")
        cur.execute(
            "INSERT INTO farm_scenes (title, image_url, is_active, uploaded_at) VALUES (?, ?, 1, ?)",
            (title.strip() or "朝採れ直売写真", f"/static/uploads/{saved_name}", now_iso)
        )
        scene_id = cur.lastrowid
        conn.commit()

        await manager.broadcast({"type": "store_updated", "reason": "scene_uploaded"})
        return {
            "message": "直売写真をアップロードし、トップページへ反映しました。",
            "scene_id": scene_id,
            "image_url": f"/static/uploads/{saved_name}",
        }
    finally:
        conn.close()

@app.post("/api/admin/scenes/{scene_id}/activate")
async def activate_scene(scene_id: int):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM farm_scenes WHERE id = ?", (scene_id,))
        if not cur.fetchone():
            raise HTTPException(status_code=404, detail="指定された写真シーンが見つかりません。")
        cur.execute("UPDATE farm_scenes SET is_active = 0")
        cur.execute("UPDATE farm_scenes SET is_active = 1 WHERE id = ?", (scene_id,))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "scene_activated"})
        return {"message": "表示中の写真を切り替えました。"}
    finally:
        conn.close()

@app.post("/api/admin/vegetables")
async def create_vegetable(payload: VegetableCreate):
    if payload.hotspot_x + payload.hotspot_w > 100.5 or payload.hotspot_y + payload.hotspot_h > 100.5:
        raise HTTPException(status_code=400, detail="ホットスポット座標が写真の範囲を超えています。")

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM farm_scenes WHERE id = ?", (payload.scene_id,))
        if not cur.fetchone():
            raise HTTPException(status_code=404, detail="対象の写真シーンが見つかりません。")

        now_iso = datetime.now().isoformat()
        cur.execute('''
            INSERT INTO vegetables (
                scene_id, name, price, previous_price, unit, stock,
                is_seasonal, is_published, hotspot_x, hotspot_y, hotspot_w, hotspot_h,
                comment, updated_at
            ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            payload.scene_id, payload.name, payload.price, payload.unit, payload.stock,
            1 if payload.is_seasonal else 0, 1 if payload.is_published else 0,
            round(payload.hotspot_x, 2), round(payload.hotspot_y, 2),
            round(payload.hotspot_w, 2), round(payload.hotspot_h, 2),
            payload.comment, now_iso
        ))
        veg_id = cur.lastrowid
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "vegetable_created"})
        return {"message": f"「{payload.name}」を登録しました。", "id": veg_id}
    finally:
        conn.close()

@app.patch("/api/admin/vegetables/{veg_id}/price")
async def replace_vegetable_price(veg_id: int, payload: PriceReplaceRequest):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM vegetables WHERE id = ?", (veg_id,))
        veg = cur.fetchone()
        if not veg:
            raise HTTPException(status_code=404, detail="対象の野菜が見つかりません。")

        old_price = veg["price"]
        if old_price == payload.new_price:
            return {"message": "現在と同じ価格です。"}

        now_iso = datetime.now().isoformat()
        cur.execute('''
            INSERT INTO price_history (vegetable_id, old_price, new_price, reason, changed_at)
            VALUES (?, ?, ?, ?, ?)
        ''', (veg_id, old_price, payload.new_price, payload.reason, now_iso))

        cur.execute('''
            UPDATE vegetables
            SET previous_price = ?, price = ?, updated_at = ?
            WHERE id = ?
        ''', (old_price, payload.new_price, now_iso, veg_id))
        conn.commit()

        await manager.broadcast({
            "type": "price_replaced",
            "vegetable_id": veg_id,
            "name": veg["name"],
            "old_price": old_price,
            "new_price": payload.new_price,
        })
        return {
            "message": f"「{veg['name']}」のお値段を {old_price}円 → {payload.new_price}円 に差し替えました。",
            "old_price": old_price,
            "new_price": payload.new_price,
        }
    finally:
        conn.close()

@app.patch("/api/admin/vegetables/{veg_id}")
async def update_vegetable(veg_id: int, payload: VegetableUpdateRequest):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM vegetables WHERE id = ?", (veg_id,))
        veg = cur.fetchone()
        if not veg:
            raise HTTPException(status_code=404, detail="対象の野菜が見つかりません。")

        name = payload.name if payload.name is not None else veg["name"]
        unit = payload.unit if payload.unit is not None else veg["unit"]
        stock = payload.stock if payload.stock is not None else veg["stock"]
        is_seasonal = (1 if payload.is_seasonal else 0) if payload.is_seasonal is not None else veg["is_seasonal"]
        is_published = (1 if payload.is_published else 0) if payload.is_published is not None else veg["is_published"]
        comment = payload.comment if payload.comment is not None else veg["comment"]

        cur.execute('''
            UPDATE vegetables
            SET name = ?, unit = ?, stock = ?, is_seasonal = ?, is_published = ?, comment = ?, updated_at = ?
            WHERE id = ?
        ''', (name, unit, stock, is_seasonal, is_published, comment, datetime.now().isoformat(), veg_id))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "vegetable_updated"})
        return {"message": f"「{name}」の情報を更新しました。"}
    finally:
        conn.close()

@app.delete("/api/admin/vegetables/{veg_id}")
async def delete_vegetable(veg_id: int):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM vegetables WHERE id = ?", (veg_id,))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "vegetable_deleted"})
        return {"message": "ホットスポットと野菜を削除しました。"}
    finally:
        conn.close()

@app.patch("/api/admin/orders/{order_id}/status")
async def update_order_status(order_id: int, payload: OrderStatusUpdate):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM orders WHERE id = ?", (order_id,))
        order = cur.fetchone()
        if not order:
            raise HTTPException(status_code=404, detail="対象の注文が見つかりません。")

        # キャンセルへの変更時は在庫を戻す
        if order["status"] != "キャンセル" and payload.status == "キャンセル":
            cur.execute("SELECT * FROM order_items WHERE order_id = ?", (order_id,))
            for item in cur.fetchall():
                cur.execute(
                    "UPDATE vegetables SET stock = stock + ? WHERE id = ?",
                    (item["quantity"], item["vegetable_id"])
                )

        cur.execute("UPDATE orders SET status = ? WHERE id = ?", (payload.status, order_id))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "order_status_updated"})
        return {"message": f"注文 {order['order_code']} を「{payload.status}」に更新しました。"}
    finally:
        conn.close()

@app.post("/api/admin/streams")
async def create_stream(payload: StreamCreateRequest):
    conn = get_connection()
    try:
        cur = conn.cursor()
        now_iso = datetime.now().isoformat()
        cur.execute('''
            INSERT INTO streams (title, stream_type, video_url, description, is_active, created_at)
            VALUES (?, ?, ?, ?, 1, ?)
        ''', (payload.title, payload.stream_type, payload.video_url, payload.description, now_iso))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "stream_added"})
        return {"message": "配信・録画を追加しました。"}
    finally:
        conn.close()

@app.delete("/api/admin/streams/{stream_id}")
async def delete_stream(stream_id: int):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM streams WHERE id = ?", (stream_id,))
        conn.commit()
        await manager.broadcast({"type": "store_updated", "reason": "stream_deleted"})
        return {"message": "配信・録画を削除しました。"}
    finally:
        conn.close()

@app.patch("/api/admin/call-settings")
async def update_call_settings(payload: CallStatusUpdate):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute('''
            UPDATE farm_settings SET call_status = ?, farmer_message = ?, updated_at = ? WHERE id = 1
        ''', (payload.call_status, payload.farmer_message, datetime.now().isoformat()))
        conn.commit()
        await manager.broadcast({
            "type": "call_status_changed",
            "call_status": payload.call_status,
            "farmer_message": payload.farmer_message,
        })
        return {"message": "通話受付ステータスを更新しました。"}
    finally:
        conn.close()
