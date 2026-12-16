import hashlib
import json
import os
import time
from datetime import datetime, timedelta
import numpy as np

# Definir directorio de ingesta para Spark Structured Streaming
DIRECTORIO_STREAM = "data/stream_input"
INTERVALO_SEGUNDOS = 2.0
SEED = 101

SECTORES = [
    "Simón Bolívar",
    "Ruta Viva",
    "Mariscal Sucre",
    "Guayasamín",
    "10 de Agosto",
    "Maldonado",
]


def generar_evento_radar(rng: np.random.Generator, id_evento: int) -> dict:
    """Construye un evento JSON individual de telemetría de fotorradar."""
    ahora = datetime.now()

    # 15% de probabilidad de simular un evento retrasado (hasta 15s) para probar Watermark
    if rng.random() < 0.15:
        retraso = int(rng.integers(5, 16))
        marca_tiempo = ahora - timedelta(seconds=retraso)
    else:
        marca_tiempo = ahora

    # 30% de probabilidad de infracción crítica (> 110 km/h)
    if rng.random() < 0.30:
        velocidad = round(float(rng.uniform(111.0, 165.0)), 2)
    else:
        velocidad = round(float(rng.uniform(45.0, 108.0)), 2)

    placa_raw = f"P{rng.choice(list('BCGHKLMPRST'))}{rng.choice(list('AEIOU'))}-{rng.integers(1000, 9999)}"
    placa_hash = hashlib.sha256(placa_raw.encode("utf-8")).hexdigest()[:8]

    return {
        "id_multa": id_evento,
        "placa_hash": placa_hash,
        "fecha_hora": marca_tiempo.strftime("%Y-%m-%d %H:%M:%S"),
        "sector_vial": str(rng.choice(SECTORES)),
        "tipo_infraccion": "Exceso Velocidad",
        "velocidad_kmh": velocidad,
        "valor_multa_usd": 138.00 if velocidad > 110.0 else 46.00,
        "estado_pago": "Pendiente",
    }


def main() -> None:
    os.makedirs(DIRECTORIO_STREAM, exist_ok=True)
    rng = np.random.default_rng(SEED)
    id_evento = 9_000_000

    print(f"Iniciando productor de fotorradares en {DIRECTORIO_STREAM} (cada {INTERVALO_SEGUNDOS}s)...")
    try:
        while True:
            lote_eventos = [
                generar_evento_radar(rng, id_evento + i)
                for i in range(int(rng.integers(3, 8)))
            ]
            id_evento += len(lote_eventos)

            nombre_archivo = f"radar_{int(time.time() * 1000)}.json"
            ruta_temporal = os.path.join(DIRECTORIO_STREAM, f".tmp_{nombre_archivo}")
            ruta_final = os.path.join(DIRECTORIO_STREAM, nombre_archivo)

            # Escritura atómica para evitar lecturas parciales en Spark
            with open(ruta_temporal, "w", encoding="utf-8") as archivo:
                for evento in lote_eventos:
                    archivo.write(json.dumps(evento, ensure_ascii=False) + "\n")
            os.replace(ruta_temporal, ruta_final)

            criticos = sum(1 for e in lote_eventos if e["velocidad_kmh"] > 110.0)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Enviados {len(lote_eventos)} eventos ({criticos} alertas > 110 km/h)")
            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("\nProductor detenido manualmente.")


if __name__ == "__main__":
    main()