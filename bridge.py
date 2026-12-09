import asyncio
import json
import os
import websockets
import firebase_admin
from firebase_admin import credentials, db

MCP_WSS_URL = os.environ["MCP_WSS_URL"]
FIREBASE_DB_URL = os.environ["FIREBASE_DB_URL"]
FIREBASE_SERVICE_ACCOUNT = json.loads(os.environ["FIREBASE_SERVICE_ACCOUNT"])

cred = credentials.Certificate(FIREBASE_SERVICE_ACCOUNT)
firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_DB_URL})


def ambil_semua_sensor():
    data = db.reference("Live_data").get() or {}
    return {
        "detak_jantung": data.get("detak_jantung", 0),
        "kadar_oksigen": data.get("kadar_oksigen", 0),
        "kelembaban_udara": data.get("kelembaban_udara", 0),
        "kualitas_udara": data.get("kualitas_udara", 0),
        "suhu_ruangan": data.get("suhu_ruangan", 0),
        "suhu_tubuh": data.get("suhu_tubuh", 0),
    }


def buat_respon_mcp(msg_id, result):
    return json.dumps({
        "jsonrpc": "2.0",
        "id": msg_id,
        "result": result,
    })


async def jalankan_bridge():
    async with websockets.connect(MCP_WSS_URL) as ws:
        print("Terhubung ke MCP WebSocket Xiaozhi")
        async for raw_msg in ws:
            pesan = json.loads(raw_msg)
            method = pesan.get("method")
            msg_id = pesan.get("id")

            if method == "initialize" and msg_id is not None:
                await ws.send(buat_respon_mcp(msg_id, {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "firebase-sensor-bridge", "version": "1.0.0"},
                }))

            elif method == "tools/list" and msg_id is not None:
                await ws.send(buat_respon_mcp(msg_id, {
                    "tools": [
                        {
                            "name": "baca_semua_sensor",
                            "description": "Membaca data detak jantung, kadar oksigen, kelembaban udara, kualitas udara, suhu ruangan, dan suhu tubuh dari Firebase.",
                            "inputSchema": {"type": "object", "properties": {}},
                        }
                    ]
                }))

            elif method == "tools/call" and msg_id is not None:
                nama_tool = pesan.get("params", {}).get("name")
                if nama_tool == "baca_semua_sensor":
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


if __name__ == "__main__":
    asyncio.run(jalankan_bridge())
