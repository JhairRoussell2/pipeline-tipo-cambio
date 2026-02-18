# 💱 Pipeline ETL - Tipo de Cambio USD

Pipeline de datos automatizado que extrae tipos de cambio en tiempo real desde una API pública, los transforma y los carga en una base de datos PostgreSQL. Orquestado con Apache Airflow y visualizado en Power BI.

---

## 📸 Vista General

> 📌 **[img1]** — Captura del DAG corriendo en la interfaz de Airflow (vista Graph con las 3 tareas en verde)

![Pipeline en Airflow](img/img1.png)

---

## 🏗️ Arquitectura del Proyecto

```
API Pública (open.er-api.com)
        ↓
   [ Extraer ]  →  Obtiene tipos de cambio en tiempo real
        ↓
  [ Transformar ] →  Limpia, valida y estructura los datos
        ↓
   [ Cargar ]   →  Inserta los registros en PostgreSQL
        ↓
   Power BI     →  Visualización del historial de datos
```

> 📌 **[img2]** — Captura del dashboard completo en Power BI con las visualizaciones

![Dashboard Power BI](img/img2.png)

---

## 🛠️ Tecnologías Utilizadas

| Herramienta | Uso |
|---|---|
| **Apache Airflow 2.9.1** | Orquestación del pipeline (DAG) |
| **Python 3.12** | Lógica de extracción, transformación y carga |
| **PostgreSQL 13** | Base de datos de destino |
| **Docker / Docker Compose** | Contenedorización del entorno |
| **Power BI Desktop** | Visualización y dashboard |
| **open.er-api.com** | API pública de tipos de cambio |

---

## 📁 Estructura del Repositorio

```
airflow-project/
│
├── dags/
│   ├── pipeline_tipo_cambio.py   # DAG principal del pipeline ETL
│   └── tipo_cambio.csv           # Datos de ejemplo exportados
│
├── dashboard/
│   └── dashboard_tipo_cambio.pbix # Dashboard de Power BI
│
├── img/
│   ├── img1.png                  # Captura del DAG en Airflow
│   ├── img2.png                  # Captura del dashboard Power BI
│   └── img3.png                  # Captura de los datos en PostgreSQL
│
├── docker-compose.yaml           # Configuración de servicios Docker
├── .env                          # Variables de entorno
└── README.md                     # Este archivo
```

---

## ⚙️ ¿Cómo funciona el pipeline?

El pipeline está compuesto por **3 tareas** que se ejecutan en secuencia:

### 1. 🔵 Extraer
Consume la API pública `open.er-api.com` para obtener los tipos de cambio actuales del dólar americano (USD) frente a las principales monedas de Latinoamérica y Europa: **PEN, EUR, BRL, CLP y COP**.

Incluye manejo de errores para timeouts, errores HTTP y respuestas inválidas de la API.

### 2. 🟡 Transformar
Valida y estructura los datos recibidos: filtra valores inválidos, redondea cifras, agrega la fecha y hora de extracción, y genera una descripción legible de cada tipo de cambio.

### 3. 🟢 Cargar
Inserta los registros transformados en la tabla `tipo_cambio` de PostgreSQL usando `psycopg2`. Incluye manejo de errores de conexión y rollback automático ante fallos.

> 📌 **[img3]** — Captura de los datos en PostgreSQL con el resultado del SELECT

![Datos en PostgreSQL](img/img3.png)

---

## 🔁 Configuración del DAG

| Parámetro | Valor |
|---|---|
| **Frecuencia** | Diaria (`@daily`) |
| **Reintentos** | 3 intentos automáticos |
| **Espera entre reintentos** | 5 minutos |
| **Monedas monitoreadas** | PEN, EUR, BRL, CLP, COP |

---

## 🚀 Cómo ejecutar el proyecto localmente

### Pre-requisitos
- Docker Desktop instalado y corriendo
- Git

### Pasos

```bash
# 1. Clonar el repositorio
git clone https://github.com/TU_USUARIO/airflow-project.git
cd airflow-project

# 2. Crear el archivo de entorno
echo AIRFLOW_UID=50000 > .env

# 3. Inicializar Airflow
docker compose up airflow-init

# 4. Levantar todos los servicios
docker compose up -d

# 5. Abrir la interfaz web
# Ir a http://localhost:8080
# Usuario: airflow | Contraseña: airflow

# 6. Activar y ejecutar el DAG: pipeline_tipo_cambio
```

---

## 📊 Tabla de datos en PostgreSQL

```sql
CREATE TABLE tipo_cambio (
    id SERIAL PRIMARY KEY,
    fecha TIMESTAMP,
    moneda VARCHAR(10),
    valor_vs_usd NUMERIC(15, 6),
    usd_equivale_a VARCHAR(50)
);
```

---

## 👨‍💻 Autor

**[Tu nombre]**  
Ingeniero de Sistemas — UNMSM  
Especialización en Data Analytics  

[![LinkedIn](https://img.shields.io/badge/LinkedIn-blue?style=flat&logo=linkedin)](https://linkedin.com/in/TU_PERFIL)
[![GitHub](https://img.shields.io/badge/GitHub-black?style=flat&logo=github)](https://github.com/TU_USUARIO)
