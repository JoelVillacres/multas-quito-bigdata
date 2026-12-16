import time
import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import DESCENDING, MongoClient

st.set_page_config(
    page_title="Monitor de Tránsito DMQ - Big Data",
    layout="wide",
)

MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "dmq_transito"


@st.cache_resource
def obtener_conexion():
    return MongoClient(MONGO_URI)[DB_NAME]


def cargar_datos(db):
    docs_historico = list(db.historico.find({}, {"_id": 0}))
    docs_alertas = list(db.alertas.find({}, {"_id": 0}).sort("fecha_hora", DESCENDING).limit(200))
    return pd.DataFrame(docs_historico), pd.DataFrame(docs_alertas)


def main() -> None:
    st.title("Centro de Control Vial - Distrito Metropolitano de Quito (DMQ)")
    st.caption("Arquitectura Lambda/Kappa: Capa Batch (PySpark) + Capa Speed (Streaming) + MongoDB")

    auto_refresh = st.sidebar.checkbox("Auto-refresco en vivo (cada 3s)", value=True)
    db = obtener_conexion()
    df_hist, df_alertas = cargar_datos(db)

    if df_hist.empty and df_alertas.empty:
        st.warning("Base de datos MongoDB vacía. Ejecuta mongo_loader.py para poblar las colecciones.")
        return

    # KPIs principales
    col1, col2, col3, col4 = st.columns(4)
    total_multas = int(df_hist["total_multas"].sum()) if not df_hist.empty else 0
    recaudacion = float(df_hist["recaudacion_usd"].sum()) if not df_hist.empty else 0.0
    total_alertas = len(df_alertas)
    vel_max = float(df_alertas["velocidad_kmh"].max()) if not df_alertas.empty else 0.0

    col1.metric("Multas Históricas (Batch)", f"{total_multas:,}")
    col2.metric("Recaudación Proyectada", f"${recaudacion:,.2f}")
    col3.metric("Alertas Recientes (>110 km/h)", f"{total_alertas}")
    col4.metric("Velocidad Máxima Detectada", f"{vel_max:.1f} km/h")

    st.divider()

    # Gráficos analíticos (Descriptivo y Diagnóstico)
    graf1, graf2 = st.columns(2)
    if not df_hist.empty:
        with graf1:
            st.subheader("Ranking de Corredores Viales Críticos")
            por_sector = (
                df_hist.groupby("sector_vial", as_index=False)["total_multas"]
                .sum()
                .sort_values("total_multas", ascending=False)
            )
            fig_sector = px.bar(
                por_sector,
                x="sector_vial",
                y="total_multas",
                color="total_multas",
                color_continuous_scale="Reds",
            )
            st.plotly_chart(fig_sector, use_container_width=True)

        with graf2:
            st.subheader("Distribución Horaria de Infracciones (Horas Pico)")
            por_hora = df_hist.groupby("hora_dia", as_index=False)["total_multas"].sum()
            fig_hora = px.line(por_hora, x="hora_dia", y="total_multas", markers=True)
            st.plotly_chart(fig_hora, use_container_width=True)

    # Tabla en vivo de Streaming + Recomendación Prescriptiva
    st.subheader("Alertas de Fotorradar en Tiempo Real (Capa Speed)")
    if not df_alertas.empty:
        st.dataframe(df_alertas.head(15), use_container_width=True)

        corredor_top = df_alertas["sector_vial"].value_counts().idxmax()
        st.info(
            f"**Recomendación Operativa (Prescriptiva):** Desplegar patrullaje preventivo en "
            f"**{corredor_top}** debido al pico actual de infracciones críticas (>110 km/h)."
        )

    if auto_refresh:
        time.sleep(3)
        st.rerun()


if __name__ == "__main__":
    main()