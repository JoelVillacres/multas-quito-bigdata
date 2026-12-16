import glob
import os
import pandas as pd
from pymongo import ASCENDING, DESCENDING, MongoClient

# Configurar URI de MongoDB (contenedor Docker local)
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "dmq_transito"
RUTA_CURATED = "data/curated"
RUTA_ALERTAS_PARQUET = "data/streaming_alerts"


def inicializar_indices(db) -> None:
    """Crea índices compuestos para acelerar las consultas del dashboard."""
    db.historico.create_index([("sector_vial", ASCENDING), ("hora_dia", ASCENDING)])
    db.alertas.create_index([("fecha_hora", DESCENDING)])
    db.alertas.create_index([("sector_vial", ASCENDING), ("velocidad_kmh", DESCENDING)])


def cargar_resumen_historico(db) -> None:
    """Agrega los datos limpios de la capa curated y los inserta en MongoDB."""
    if not os.path.exists(RUTA_CURATED):
        print(f"Advertencia: No existe {RUTA_CURATED}. Ejecuta primero el ETL Batch.")
        return

    df_curated = pd.read_parquet(RUTA_CURATED)
    df_curated["hora_dia"] = pd.to_datetime(df_curated["fecha_hora"]).dt.hour

    resumen = (
        df_curated.groupby(["sector_vial", "tipo_infraccion", "estado_pago", "hora_dia"], observed=True)
        .agg(
            total_multas=("id_multa", "count"),
            recaudacion_usd=("valor_multa_usd", "sum"),
            velocidad_promedio=("velocidad_kmh", "mean"),
        )
        .reset_index()
    )

    resumen["recaudacion_usd"] = resumen["recaudacion_usd"].round(2)
    resumen["velocidad_promedio"] = resumen["velocidad_promedio"].round(2)

    db.historico.delete_many({})
    registros = resumen.to_dict(orient="records")
    if registros:
        db.historico.insert_many(registros)
    print(f"Colección 'historico' actualizada con {len(registros)} documentos agregados.")


def sincronizar_alertas_streaming(db) -> None:
    """Lee los archivos Parquet escritos por Spark Streaming y los carga en 'alertas'."""
    archivos = glob.glob(os.path.join(RUTA_ALERTAS_PARQUET, "*.parquet"))
    if not archivos:
        print("No hay nuevos archivos Parquet de alertas streaming para sincronizar.")
        return

    df_alertas = pd.read_parquet(archivos)
    if df_alertas.empty:
        return

    registros = df_alertas.to_dict(orient="records")
    db.alertas.insert_many(registros)
    print(f"Insertadas {len(registros)} alertas en tiempo real en MongoDB.")


def main() -> None:
    cliente = MongoClient(MONGO_URI)
    db = cliente[DB_NAME]

    inicializar_indices(db)
    cargar_resumen_historico(db)
    sincronizar_alertas_streaming(db)
    cliente.close()


if __name__ == "__main__":
    main()