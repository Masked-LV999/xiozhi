import asyncio
import json
import os
import re
import websockets
import firebase_admin
from firebase_admin import credentials, db


def muat_konfigurasi():
    mcp_wss_url = os.environ.get("MCP_WSS_URL", "").strip()
    firebase_db_url = os.environ.get("FIREBASE_DB_URL", "").strip()
    raw_service_account = os.environ.get("FIREBASE_SERVICE_ACCOUNT", "").strip()

    if not mcp_wss_url:
        raise ValueError("Secret MCP_WSS_URL kosong atau belum diatur.")
    if not firebase_db_url:
        raise ValueError("Secret FIREBASE_DB_URL kosong atau belum diatur.")
    if not raw_service_account:
        raise ValueError("Secret FIREBASE_SERVICE_ACCOUNT kosong atau belum diatur.")

    service_account = json.loads(raw_service_account)
    return mcp_wss_url, firebase_db_url, service_account


MCP_WSS_URL, FIREBASE_DB_URL, FIREBASE_SERVICE_ACCOUNT = muat_konfigurasi()
FIREBASE_READY = False

try:
    if not firebase_admin._apps:
        cred = credentials.Certificate(FIREBASE_SERVICE_ACCOUNT)
        firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_DB_URL})
    FIREBASE_READY = True
    print("Firebase Admin berhasil diinisialisasi.", flush=True)
except Exception as e:
    print(f"Peringatan inisialisasi Firebase: {type(e).__name__}: {e}", flush=True)


def _normalisasi_key(nama: str) -> str:
    return re.sub(r"[^a-z0-9]", "", nama.lower())


def ambil_semua_sensor():
    if not FIREBASE_READY:
        raise RuntimeError(
            f"Firebase belum siap. Periksa secret FIREBASE_DB_URL (saat ini: '{FIREBASE_DB_URL}')."
        )

    data = db.reference("Live_data", url=FIREBASE_DB_URL).get()
    print(f"Isi mentah Live_data dari Firebase: {data}", flush=True)

    if not isinstance(data, dict):
        return {}

    # Jika di dalam Live_data ada 1 sub-node dict (misalnya ID perangkat), masuk ke dalamnya
    if len(data) == 1:
        nilai_tunggal = next(iter(data.values()))
        if isinstance(nilai_tunggal, dict):
            data = nilai_tunggal

    peta_data = {_normalisasi_key(str(k)): v for k, v in data.items()}

    target_keys = [
        "detak_jantung",
        "kadar_oksigen",
        "kelembaban_udara",
        "kualitas_udara",
        "suhu_ruangan",
        "suhu_tubuh",
    ]

    hasil = {}
    for key in target_keys:
        val = peta_data.get(_normalisasi_key(key))
        hasil[key] = "tidak ada data" if val is None else val

    return hasil


def buat_respon_mcp(msg_id, result):
    return json.dumps({
        "jsonrpc": "2.0",
        "id": msg_id,
        "result": result,
    })


def buat_error_mcp(msg_id, kode, pesan_error):
    return json.dumps({
        "jsonrpc": "2.0",
        "id": msg_id,
        "error": {
            "code": kode,
            "message": pesan_error,
        },
    })


async def tangani_pesan(ws, raw_msg):
    try:
        pesan = json.loads(raw_msg)
    except json.JSONDecodeError as e:
        print(f"Pesan bukan JSON valid: {e} | raw={raw_msg[:200]}", flush=True)
        return

    if not isinstance(pesan, dict):
        return

    method = pesan.get("method")
    msg_id = pesan.get("id")

    if method == "initialize" and msg_id is not None:
        await ws.send(buat_respon_mcp(msg_id, {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "firebase-sensor-bridge", "version": "1.0.0"},
        }))
        print("Balasan initialize dikirim.", flush=True)

    elif method == "tools/list" and msg_id is not None:
        await ws.send(buat_respon_mcp(msg_id, {
            "tools": [
                {
                    "name": "baca_semua_sensor",
                    "description": (
                        "Membaca data detak jantung, kadar oksigen, kelembaban udara, "
                        "kualitas udara, suhu ruangan, dan suhu tubuh dari Firebase."
                    ),
                    "inputSchema": {"type": "object", "properties": {}},
                }
            ]
        }))
        print("Daftar tool dikirim ke Xiaozhi.", flush=True)

    elif method == "tools/call" and msg_id is not None:
        params = pesan.get("params") or {}
        nama_tool = params.get("name")
        if nama_tool == "baca_semua_sensor":
            try:
                data_sensor = ambil_semua_sensor()
                teks = (
                    f"Detak jantung: {data_sensor['detak_jantung']}, "
                    f"Kadar oksigen: {data_sensor['kadar_oksigen']}, "
                    f"Kelembaban udara: {data_sensor['kelembaban_udara']}, "
                    f"Kualitas udara: {data_sensor['kualitas_udara']}, "
                    f"Suhu ruangan: {data_sensor['suhu_ruangan']}, "
                    f"Suhu tubuh: {data_sensor['suhu_tubuh']}."
                )
                await ws.send(buat_respon_mcp(msg_id, {
                    "content": [{"type": "text", "text": teks}]
                }))
                print(f"Data sensor terkirim: {teks}", flush=True)
            except Exception as e:
                print(f"Gagal membaca sensor Firebase: {type(e).__name__}: {e}", flush=True)
                await ws.send(buat_error_mcp(msg_id, -32000, f"Gagal baca Firebase: {e}"))


async def jalankan_bridge():
    while True:
        try:
            print("Menghubungkan ke MCP WebSocket Xiaozhi...", flush=True)
            async with websockets.connect(
                MCP_WSS_URL,
                ping_interval=30,
                ping_timeout=30,
                close_timeout=10,
            ) as ws:
                print("Terhubung ke MCP WebSocket Xiaozhi", flush=True)
                async for raw_msg in ws:
                    await tangani_pesan(ws, raw_msg)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"Koneksi WebSocket terputus: {type(e).__name__}: {e}", flush=True)
            print("Mencoba sambung ulang dalam 3 detik...", flush=True)
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(jalankan_bridge())
