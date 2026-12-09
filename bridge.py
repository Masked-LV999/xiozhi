import asyncio
import json
import os
import re
import websockets
import firebase_admin
from firebase_admin import credentials, db


SENSOR_KEYS = [
    "detak_jantung",
    "kadar_oksigen",
    "kelembaban_udara",
    "kualitas_udara",
    "suhu_ruangan",
    "suhu_tubuh",
]


def _normalisasi_key(nama: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(nama).lower())


def muat_konfigurasi():
    mcp_wss_url = os.environ.get("MCP_WSS_URL", "").strip()
    firebase_db_url = os.environ.get("FIREBASE_DB_URL", "").strip()
    raw_service_account = os.environ.get("FIREBASE_SERVICE_ACCOUNT", "").strip()

    if not mcp_wss_url:
        raise ValueError("Secret MCP_WSS_URL kosong atau belum diatur.")
    if not (mcp_wss_url.startswith("wss://") or mcp_wss_url.startswith("ws://")):
        raise ValueError("Secret MCP_WSS_URL harus diawali wss:// atau ws://.")

    if not firebase_db_url:
        raise ValueError("Secret FIREBASE_DB_URL kosong atau belum diatur.")
    if not (firebase_db_url.startswith("https://") or firebase_db_url.startswith("http://")):
        raise ValueError(
            "Secret FIREBASE_DB_URL tidak valid (harus diawali https://). "
            "Periksa isi Secret FIREBASE_DB_URL tanpa tanda kutip atau spasi."
        )

    if not raw_service_account:
        raise ValueError("Secret FIREBASE_SERVICE_ACCOUNT kosong atau belum diatur.")

    service_account = json.loads(raw_service_account)
    if not isinstance(service_account, dict):
        raise ValueError("Secret FIREBASE_SERVICE_ACCOUNT harus berupa objek JSON valid.")

    return mcp_wss_url, firebase_db_url.rstrip("/"), service_account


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


def _ekstrak_dict_sensor(raw_data):
    if not isinstance(raw_data, dict):
        return {}

    # Jika di dalam node hanya ada 1 child dict (misalnya ID perangkat), masuk ke dalamnya
    if len(raw_data) == 1:
        nilai_tunggal = next(iter(raw_data.values()))
        if isinstance(nilai_tunggal, dict):
            return nilai_tunggal

    return raw_data


def ambil_semua_sensor():
    if not FIREBASE_READY:
        raise RuntimeError(
            "Firebase belum siap. Periksa Secret FIREBASE_DB_URL dan FIREBASE_SERVICE_ACCOUNT."
        )

    data = db.reference("Live_data", url=FIREBASE_DB_URL).get()
    print(f"Isi mentah Live_data dari Firebase: {data}", flush=True)

    if data is None:
        root_data = db.reference("/", url=FIREBASE_DB_URL).get()
        print(f"Isi root database Firebase: {root_data}", flush=True)
        if isinstance(root_data, dict):
            for k, v in root_data.items():
                if _normalisasi_key(k) == "livedata" and isinstance(v, dict):
                    data = v
                    break

    dict_sensor = _ekstrak_dict_sensor(data)
    peta_data = {_normalisasi_key(k): v for k, v in dict_sensor.items()}

    hasil = {}
    for key in SENSOR_KEYS:
        val = peta_data.get(_normalisasi_key(key))
        hasil[key] = "tidak ada data" if val is None or val == "" else val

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

    # Notifikasi JSON-RPC tidak memiliki "id"
    if msg_id is None:
        return

    if method == "initialize":
        await ws.send(buat_respon_mcp(msg_id, {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "firebase-sensor-bridge", "version": "1.0.0"},
        }))
        print("Balasan initialize dikirim.", flush=True)

    elif method == "tools/list":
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

    elif method == "tools/call":
        params = pesan.get("params")
        if not isinstance(params, dict):
            params = {}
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
        else:
            await ws.send(buat_error_mcp(msg_id, -32601, f"Tool tidak dikenal: {nama_tool}"))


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
