\# Procesamiento Big Data de Multas Vehiculares en el DMQ (`multas-quito-bigdata`)



Proyecto grupal de \*\*Fundamentos de Big Data (EPN)\*\* enfocado en la ingesta, limpieza, procesamiento Batch/Streaming, almacenamiento NoSQL, recomendación mediante Machine Learning y visualización interactiva de infracciones de tránsito en el Distrito Metropolitano de Quito.



\---



\##  Arquitectura y Estructura del Repositorio



\* `data/raw/`: Datos crudos generados o ingestados (ignorados en Git).

\* `data/quarantine/`: Registros anómalos o corruptos aislados en el ETL.

\* `data/curated/`: Datos limpios en formato Apache Parquet.

\* `src/01\_data\_gen/`: Generación sintética de multas (`generate\_multas.py`).

\* `src/02\_batch\_etl/`: Limpieza, transformaciones y planes de ejecución PySpark.

\* `src/03\_streaming/`: Simulador de radares y procesamiento Spark Streaming.

\* `src/04\_nosql\_serving/`: Carga en MongoDB y análisis exploratorio (EDA).

\* `src/05\_ml\_recommender/`: Entrenamiento y motor de recomendación ML.

\* `src/06\_dashboard/`: Aplicación interactiva en Streamlit (`app.py`).

\* `docs/springer\_latex/`: Artículo técnico en formato Springer LaTeX.

\* `Dockerfile`: Imagen base con Python 3.11 + OpenJDK 17 + PySpark.

\* `docker-compose.yml`: Orquestación de contenedores (Spark App + MongoDB 7.0).

\* `requirements.txt`: Dependencias de Python del proyecto.



\---

\##  Cómo levantar el entorno



\### Opción 1: Con Docker (Recomendado)

1\. Clonar el repositorio:

&#x20;  `git clone https://github.com/JoelVillacres/multas-quito-bigdata.git`

&#x20;  `cd multas-quito-bigdata`

2\. Construir y levantar los servicios (PySpark + MongoDB):

&#x20;  `docker-compose up -d --build`

3\. Entrar al contenedor de la aplicación:

&#x20;  `docker exec -it multas-quito-spark bash`



\### Opción 2: Entorno local en Python

1\. Crear y activar entorno virtual:

&#x20;  `python -m venv venv`

&#x20;  `venv\\Scripts\\activate` (en Windows)

2\. Instalar dependencias:

&#x20;  `pip install -r requirements.txt`



\---



\##  Flujo de trabajo en Git

1\. Actualizar `main` antes de empezar: `git checkout main \&\& git pull origin main`

2\. Trabajar siempre en la rama asignada: `git checkout -b feat/tu-rama`

3\. Subir cambios y abrir un \*\*Pull Request\*\* hacia `main` para revisión del equipo.

