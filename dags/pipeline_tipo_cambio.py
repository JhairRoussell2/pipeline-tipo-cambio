from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2
import logging

logger = logging.getLogger(__name__)

# --- CONFIGURACIÓN DE REINTENTOS ---
default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# --- TAREA 1: Extraer datos de la API ---
def extraer_datos():
    url = "https://open.er-api.com/v6/latest/USD"
    
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()

        if data.get("result") != "success":
            raise ValueError(f"La API respondió con error: {data}")

        tasas = {
            "PEN": data["rates"]["PEN"],
            "EUR": data["rates"]["EUR"],
            "BRL": data["rates"]["BRL"],
            "CLP": data["rates"]["CLP"],
            "COP": data["rates"]["COP"],
        }
        logger.info(f"✅ Datos extraídos correctamente: {tasas}")
        return tasas

    except requests.exceptions.Timeout:
        raise Exception("❌ La API tardó demasiado en responder (timeout)")
    except requests.exceptions.ConnectionError:
        raise Exception("❌ No se pudo conectar a la API. Verifica tu conexión.")
    except requests.exceptions.HTTPError as e:
        raise Exception(f"❌ Error HTTP de la API: {e}")

# --- TAREA 2: Transformar datos ---
def transformar_datos(**context):
    tasas = context["ti"].xcom_pull(task_ids="extraer")

    if not tasas:
        raise ValueError("❌ No hay datos para transformar. La tarea extraer falló.")

    fecha = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    registros = []

    for moneda, valor in tasas.items():
        if not isinstance(valor, (int, float)) or valor <= 0:
            logger.warning(f"⚠️ Valor inválido para {moneda}: {valor}, se omite.")
            continue
        registros.append({
            "fecha": fecha,
            "moneda": moneda,
            "valor_vs_usd": round(valor, 6),
            "usd_equivale_a": f"1 USD = {round(valor, 4)} {moneda}"
        })

    if not registros:
        raise ValueError("❌ No se generaron registros válidos después de transformar.")

    logger.info(f"✅ {len(registros)} registros transformados correctamente.")
    return registros

# --- TAREA 3: Cargar datos a PostgreSQL ---
def cargar_datos(**context):
    registros = context["ti"].xcom_pull(task_ids="transformar")

    if not registros:
        raise ValueError("❌ No hay registros para cargar.")

    try:
        conn = psycopg2.connect(
            host="postgres",
            database="airflow",
            user="airflow",
            password="airflow",
            connect_timeout=10
        )
        cursor = conn.cursor()

        for r in registros:
            cursor.execute("""
                INSERT INTO tipo_cambio (fecha, moneda, valor_vs_usd, usd_equivale_a)
                VALUES (%s, %s, %s, %s)
            """, (r["fecha"], r["moneda"], r["valor_vs_usd"], r["usd_equivale_a"]))

        conn.commit()
        logger.info(f"✅ {len(registros)} registros insertados en PostgreSQL correctamente.")

    except psycopg2.OperationalError as e:
        raise Exception(f"❌ No se pudo conectar a PostgreSQL: {e}")
    except psycopg2.Error as e:
        conn.rollback()
        raise Exception(f"❌ Error al insertar datos en PostgreSQL: {e}")
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

# --- DEFINICIÓN DEL DAG ---
with DAG(
    dag_id="pipeline_tipo_cambio",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["proyecto", "tipo-cambio"],
    description="Pipeline ETL que extrae tipos de cambio de una API y los carga en PostgreSQL"
) as dag:

    tarea_extraer = PythonOperator(
        task_id="extraer",
        python_callable=extraer_datos
    )

    tarea_transformar = PythonOperator(
        task_id="transformar",
        python_callable=transformar_datos,
        provide_context=True
    )

    tarea_cargar = PythonOperator(
        task_id="cargar",
        python_callable=cargar_datos,
        provide_context=True
    )

    tarea_extraer >> tarea_transformar >> tarea_cargar