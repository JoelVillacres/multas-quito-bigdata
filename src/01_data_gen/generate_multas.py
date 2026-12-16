import hashlib
import os
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Configurar semilla fija para reproducibilidad
SEED = 42
TOTAL_REGISTROS = 5_050_000
TAMANO_LOTE = 500_000
RUTA_SALIDA = "data/raw/multas_quito_raw.parquet"

SECTORES_VIALES = [
    "Simón Bolívar",
    "Ruta Viva",
    "Mariscal Sucre",
    "Guayasamín",
    "10 de Agosto",
    "Maldonado",
]
PESOS_SECTORES = [0.28, 0.18, 0.20, 0.14, 0.12, 0.08]

TIPOS_INFRACCION = [
    "Exceso Velocidad",
    "Pico y Placa",
    "Semáforo Rojo",
    "Estacionamiento",
]
PESOS_INFRACCION = [0.52, 0.22, 0.16, 0.10]

ESTADOS_PAGO = ["Pagada", "Pendiente", "Impugnada", "Anulada"]
PESOS_ESTADOS = [0.55, 0.28, 0.10, 0.07]


def generar_pool_placas(rng: np.random.Generator, cantidad: int = 150_000) -> np.ndarray:
    """Genera un pool de placas ecuatorianas anonimizadas con SHA-256 truncado."""
    letras = np.array(list("ABCGHIKLMOPRSTUVWXYZ"))
    pool_hashes = []
    for _ in range(cantidad):
        prefijo = "".join(rng.choice(letras, size=3))
        numeros = rng.integers(1000, 9999)
        placa_cruda = f"P{prefijo[1:]}-{numeros}"
        digest = hashlib.sha256(placa_cruda.encode("utf-8")).hexdigest()[:8]
        pool_hashes.append(digest)
    return np.array(pool_hashes, dtype=object)


def construir_lote(
    rng: np.random.Generator,
    id_inicio: int,
    n_filas: int,
    pool_placas: np.ndarray,
) -> pd.DataFrame:
    """Construye un DataFrame de n_filas con ruido controlado (nulos, outliers y duplicados)."""
    ids = np.arange(id_inicio, id_inicio + n_filas, dtype=np.int64)
    placas = rng.choice(pool_placas, size=n_filas, replace=True)

    # Fechas distribuidas en el año 2026 con mayor concentración en horas pico
    inicio_ts = pd.Timestamp("2026-01-01 00:00:00").value // 10**9
    fin_ts = pd.Timestamp("2026-12-15 23:59:59").value // 10**9
    segundos_aleatorios = rng.integers(inicio_ts, fin_ts, size=n_filas)
    fechas = pd.to_datetime(segundos_aleatorios, unit="s")

    sectores = rng.choice(SECTORES_VIALES, size=n_filas, p=PESOS_SECTORES)
    infracciones = rng.choice(TIPOS_INFRACCION, size=n_filas, p=PESOS_INFRACCION)
    estados = rng.choice(ESTADOS_PAGO, size=n_filas, p=PESOS_ESTADOS)

    # Velocidades normales (30 - 140 km/h) + 1.5% de lecturas absurdas (> 250 km/h)
    velocidades = np.round(rng.uniform(30.0, 140.0, size=n_filas), 2)
    mascara_outliers = rng.random(size=n_filas) < 0.015
    velocidades[mascara_outliers] = np.round(
        rng.uniform(251.0, 340.0, size=mascara_outliers.sum()), 2
    )

    # Valores monetarios ($46.00 - $460.00) + 5% de valores nulos inyectados
    valores = np.round(rng.uniform(46.0, 460.0, size=n_filas), 2)
    mascara_nulos = rng.random(size=n_filas) < 0.05
    valores[mascara_nulos] = np.nan

    df = pd.DataFrame(
        {
            "id_multa": ids,
            "placa_hash": placas,
            "fecha_hora": fechas,
            "sector_vial": sectores,
            "tipo_infraccion": infracciones,
            "velocidad_kmh": velocidades,
            "valor_multa_usd": valores,
            "estado_pago": estados,
        }
    )

    # Inyectar 0.5% de registros duplicados exactos para validar deduplicación en Batch
    n_duplicados = int(n_filas * 0.005)
    indices_dup = rng.choice(df.index, size=n_duplicados, replace=False)
    df = pd.concat([df, df.loc[indices_dup]], ignore_index=True)

    return df


def main() -> None:
    os.makedirs(os.path.dirname(RUTA_SALIDA), exist_ok=True)
    rng = np.random.default_rng(SEED)

    print("Generando pool de placas anonimizadas (SHA-256)...")
    pool_placas = generar_pool_placas(rng)

    writer = None
    id_actual = 1
    total_escrito = 0

    while total_escrito < TOTAL_REGISTROS:
        filas_lote = min(TAMANO_LOTE, TOTAL_REGISTROS - total_escrito)
        df_lote = construir_lote(rng, id_actual, filas_lote, pool_placas)
        tabla_arrow = pa.Table.from_pandas(df_lote, preserve_index=False)

        if writer is None:
            writer = pq.ParquetWriter(RUTA_SALIDA, tabla_arrow.schema, compression="snappy")

        writer.write_table(tabla_arrow)
        id_actual += filas_lote
        total_escrito += len(df_lote)
        print(f"Progreso: {total_escrito:,} registros escritos en Parquet...")

    if writer is not None:
        writer.close()

    print(f"Dataset listo en: {RUTA_SALIDA} (Total filas: {total_escrito:,})")


if __name__ == "__main__":
    main()