import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "yasai_chokubai.db"

def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA journal_mode = WAL;")
    return conn

def init_db() -> None:
    conn = get_connection()
    try:
        cur = conn.cursor()
        # メイン直売シーン（写真）
        cur.execute('''
            CREATE TABLE IF NOT EXISTS farm_scenes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                image_url TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                uploaded_at TEXT NOT NULL
            )
        ''')
        # 野菜商品 & ホットスポット
        cur.execute('''
            CREATE TABLE IF NOT EXISTS vegetables (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                scene_id INTEGER NOT NULL,
                name TEXT NOT NULL,
                price INTEGER NOT NULL CHECK(price > 0),
                previous_price INTEGER,
                unit TEXT NOT NULL DEFAULT '1袋',
                stock INTEGER NOT NULL DEFAULT 0 CHECK(stock >= 0),
                is_seasonal INTEGER NOT NULL DEFAULT 1,
                is_published INTEGER NOT NULL DEFAULT 1,
                hotspot_x REAL NOT NULL,
                hotspot_y REAL NOT NULL,
                hotspot_w REAL NOT NULL,
                hotspot_h REAL NOT NULL,
                comment TEXT DEFAULT '',
                updated_at TEXT NOT NULL,
                FOREIGN KEY (scene_id) REFERENCES farm_scenes(id)
            )
        ''')
        # 価格差し替え履歴
        cur.execute('''
            CREATE TABLE IF NOT EXISTS price_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                vegetable_id INTEGER NOT NULL,
                old_price INTEGER NOT NULL,
                new_price INTEGER NOT NULL,
                reason TEXT DEFAULT '',
                changed_at TEXT NOT NULL,
                FOREIGN KEY (vegetable_id) REFERENCES vegetables(id)
            )
        ''')
        # 注文管理
        cur.execute('''
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_code TEXT NOT NULL UNIQUE,
                customer_name TEXT NOT NULL,
                customer_phone TEXT NOT NULL,
                customer_address TEXT NOT NULL,
                total_price INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT '未対応',
                created_at TEXT NOT NULL
            )
        ''')
        cur.execute('''
            CREATE TABLE IF NOT EXISTS order_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id INTEGER NOT NULL,
                vegetable_id INTEGER NOT NULL,
                vegetable_name TEXT NOT NULL,
                unit_price INTEGER NOT NULL,
                quantity INTEGER NOT NULL,
                subtotal INTEGER NOT NULL,
                FOREIGN KEY (order_id) REFERENCES orders(id)
            )
        ''')
        # ライブ配信・録画アーカイブ（YouTube風）
        cur.execute('''
            CREATE TABLE IF NOT EXISTS streams (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                stream_type TEXT NOT NULL CHECK(stream_type IN ('live', 'vod')),
                video_url TEXT NOT NULL,
                description TEXT DEFAULT '',
                is_active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            )
        ''')
        # 農家通話ステータス・履歴
        cur.execute('''
            CREATE TABLE IF NOT EXISTS farm_settings (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                call_status TEXT NOT NULL DEFAULT 'open',
                farmer_message TEXT NOT NULL DEFAULT 'ただいま直売所・畑から通話受付中です！旬の野菜のこと何でも聞いてください。',
                updated_at TEXT NOT NULL
            )
        ''')
        cur.execute('''
            CREATE TABLE IF NOT EXISTS call_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                caller_name TEXT NOT NULL,
                vegetable_topic TEXT DEFAULT '',
                status TEXT NOT NULL DEFAULT 'requested',
                created_at TEXT NOT NULL
            )
        ''')

        # 初期データ投入（初回起動時のみ）
        cur.execute("SELECT COUNT(*) FROM farm_scenes")
        if cur.fetchone()[0] == 0:
            now = "2026-11-30T10:00:00"
            cur.execute(
                "INSERT INTO farm_scenes (title, image_url, is_active, uploaded_at) VALUES (?, ?, 1, ?)",
                ("朝採れ直売所メインテーブル（サンプル）", "/static/sample_stand.svg", now)
            )
            scene_id = cur.lastrowid

            sample_vegs = [
                (scene_id, "朝採れ完熟トマト", 480, 550, "1袋（4個入）", 12, 1, 1, 12.0, 26.0, 22.0, 28.0, "今朝6時収穫！糖度が高くサラダに最高です。", now),
                (scene_id, "泥付き長ねぎ（千住系）", 320, None, "1束（3本）", 18, 1, 1, 40.0, 20.0, 20.0, 38.0, "鍋物・焼きねぎにするとトロッと甘くなります。", now),
                (scene_id, "採れたてほうれん草", 250, 290, "1把", 8, 1, 1, 66.0, 30.0, 22.0, 32.0, "寒締めが始まり甘みが増してきました！", now),
                (scene_id, "ほくほく紅はるか", 580, None, "1kg箱", 5, 1, 1, 22.0, 62.0, 26.0, 26.0, "焼き芋・大学芋におすすめの厳選サイズ。", now),
            ]
            cur.executemany('''
                INSERT INTO vegetables (
                    scene_id, name, price, previous_price, unit, stock,
                    is_seasonal, is_published, hotspot_x, hotspot_y, hotspot_w, hotspot_h,
                    comment, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', sample_vegs)

            cur.execute('''
                INSERT INTO farm_settings (id, call_status, farmer_message, updated_at)
                VALUES (1, 'open', 'ただいま朝採れ作業中！トマトやねぎの食べ方などお気軽に通話どうぞ。', ?)
            ''', (now,))

            sample_streams = [
                ("【LIVE】今朝の直売所リアルタイム中継＆収穫速報", "live", "https://interactive-examples.mdn.mozilla.net/media/cc0-videos/flower.mp4", "現在の直売所の並び状況と朝採れ野菜をリアルタイムでお届け中！", 1, now),
                ("【録画アーカイブ】完熟トマトの見分け方と一番美味しい保存法", "vod", "https://interactive-examples.mdn.mozilla.net/media/cc0-videos/flower.mp4", "先週のライブ配信録画です。ヘタの張り具合に注目！", 1, "2026-11-28T15:30:00"),
                ("【録画アーカイブ】寒締めほうれん草の収穫体験レポート", "vod", "https://interactive-examples.mdn.mozilla.net/media/cc0-videos/flower.mp4", "朝の霜が降りた畑での収穫風景アーカイブ。", 1, "2026-11-25T09:15:00"),
            ]
            cur.executemany('''
                INSERT INTO streams (title, stream_type, video_url, description, is_active, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', sample_streams)

        conn.commit()
    finally:
        conn.close()
