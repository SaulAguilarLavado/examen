"""
=======================================================
  MIDDLEWARE - AUDITORÍA DE PLANTA GLOBALMOTORS
  Pipeline ETL: CSV → Limpieza → MySQL → Análisis
  -------------------------------------------------------
  Laboratorio Calificado 3 — Proyecto Integrador Grupal
  Universidad Tecnológica del Perú (UTP)
  Curso: Programación de Computadoras (100000I42M)
  Profesor: Daniel Pantoja Diaz
=======================================================
"""

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import mysql.connector
from mysql.connector import Error
import os
import random
from datetime import datetime, timedelta


# ============================================================
# CONFIGURACIÓN DE BASE DE DATOS MYSQL
# ============================================================

DB_CONFIG = {
    "host":     "localhost",
    "port":     3306,
    "user":     "root",
    "password": "admin123",
    "database": "globalmotors_db",
}


# ============================================================
# 0A. SETUP DE BASE DE DATOS — Crear esquema y tablas
# ============================================================

SQL_CREAR_BD = "CREATE DATABASE IF NOT EXISTS globalmotors_db CHARACTER SET utf8mb4;"

SQL_TABLA_TELEMETRIA = """
CREATE TABLE IF NOT EXISTS telemetria_limpia (
    id                  INT AUTO_INCREMENT PRIMARY KEY,
    timestamp_sensor    DATETIME        NOT NULL,
    estacion            VARCHAR(20)     NOT NULL,
    sensor_id           VARCHAR(20)     NOT NULL,
    temperatura_motor   FLOAT           NOT NULL,
    fecha_procesamiento DATETIME        DEFAULT NOW(),
    INDEX idx_estacion (estacion),
    INDEX idx_timestamp (timestamp_sensor)
);
"""

SQL_TABLA_REPORTE = """
CREATE TABLE IF NOT EXISTS reporte_calidad (
    id                          INT AUTO_INCREMENT PRIMARY KEY,
    fecha_proceso               DATETIME    DEFAULT NOW(),
    total_registros             INT         NOT NULL,
    datos_validos               INT         NOT NULL,
    descartados_nulo            INT         DEFAULT 0,
    descartados_formato_inv     INT         DEFAULT 0,
    descartados_codigo_hw       INT         DEFAULT 0,
    descartados_temp_imposible  INT         DEFAULT 0
);
"""

def setup_base_de_datos() -> mysql.connector.MySQLConnection:
    """
    Conecta a MySQL, crea la base de datos y las tablas si no existen.
    Retorna la conexión activa.
    """
    try:
        # Primero conectar sin especificar base de datos para crearla
        conn_init = mysql.connector.connect(
            host=DB_CONFIG["host"],
            port=DB_CONFIG["port"],
            user=DB_CONFIG["user"],
            password=DB_CONFIG["password"],
        )
        cursor = conn_init.cursor()
        cursor.execute(SQL_CREAR_BD)
        conn_init.commit()
        cursor.close()
        conn_init.close()
        print("[DB] Base de datos 'globalmotors_db' lista.")

        # Conectar ahora a la base de datos
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor()
        cursor.execute(SQL_TABLA_TELEMETRIA)
        cursor.execute(SQL_TABLA_REPORTE)
        conn.commit()
        cursor.close()
        print("[DB] Tablas 'telemetria_limpia' y 'reporte_calidad' listas.\n")
        return conn

    except Error as e:
        print(f"[ERROR] No se pudo conectar a MySQL: {e}")
        print("  Verifica que MySQL esté corriendo y que DB_CONFIG sea correcto.")
        raise


# ============================================================
# 0B. GENERADOR DE CSV DE PRUEBA
#     (Solo si no tienes el archivo real de la planta)
# ============================================================

def generar_csv_prueba(filepath: str, n: int = 500) -> None:
    """
    Simula el archivo telemetria_planta.csv con los 4 tipos de
    datos sucios descritos en el briefing del proyecto.
    """
    random.seed(42)
    np.random.seed(42)

    estaciones = [f"EST-{i:02d}" for i in range(1, 11)]
    fecha_base = datetime(2025, 1, 13)
    filas = []

    for _ in range(n):
        ts       = fecha_base + timedelta(hours=random.randint(0, 167))
        est      = random.choice(estaciones)
        sensor   = f"TEMP-{random.randint(1, 5):03d}"
        tipo     = random.choices(
            ["valido", "europeo", "nulo", "error_hw", "imposible"],
            weights=[0.60, 0.15, 0.10, 0.10, 0.05]
        )[0]

        if tipo == "valido":
            temp = round(random.uniform(60, 160), 2)
        elif tipo == "europeo":
            temp = str(round(random.uniform(60, 160), 2)).replace(".", ",")
        elif tipo == "nulo":
            temp = ""
        elif tipo == "error_hw":
            temp = -999
        else:
            temp = round(random.uniform(-600, -274), 2)

        filas.append({
            "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
            "estacion":         est,
            "sensor_id":        sensor,
            "temperatura_motor": temp,
        })

    pd.DataFrame(filas).to_csv(filepath, index=False, encoding="utf-8")
    print(f"[INFO] CSV de prueba generado: {filepath} ({n} registros)\n")


# ============================================================
# 1. LECTURA, LIMPIEZA E INSERCIÓN EN MYSQL
# ============================================================

UMBRAL_SEGURIDAD = 120.0   # °C

def limpiar_e_insertar(filepath: str,
                        conn: mysql.connector.MySQLConnection) -> dict:
    """
    Lee telemetria_planta.csv, aplica las 4 reglas de limpieza
    e inserta los registros válidos en MySQL.
    Guarda también el reporte de calidad en la BD.
    """
    df    = pd.read_csv(filepath, dtype=str, encoding="utf-8")
    total = len(df)
    print(f"[ETL] Registros leídos del CSV: {total}")

    reporte = {
        "total":                       total,
        "descartados_nulo":            0,
        "descartados_formato_invalido":0,
        "descartados_codigo_error_hw": 0,
        "descartados_temp_imposible":  0,
        "validos":                     0,
    }

    col         = "temperatura_motor"
    filas_mysql = []   # buffer para INSERT masivo

    for _, fila in df.iterrows():
        ts_raw  = str(fila.get("timestamp",  "")).strip()
        est_raw = str(fila.get("estacion",   "")).strip()
        sen_raw = str(fila.get("sensor_id",  "")).strip()
        val_raw = str(fila[col]).strip()

        # ── Regla 1: Nulo / vacío ─────────────────────────────────
        if val_raw in ("", "nan", "NaN", "None", "null"):
            reporte["descartados_nulo"] += 1
            continue

        # ── Regla 2: Formato europeo ──────────────────────────────
        if "," in val_raw and "." not in val_raw:
            val_raw = val_raw.replace(",", ".")

        # ── Conversión a float ────────────────────────────────────
        try:
            temperatura = float(val_raw)
        except ValueError:
            reporte["descartados_formato_invalido"] += 1
            continue

        # ── Regla 3: Código de error de hardware ──────────────────
        if temperatura == -999:
            reporte["descartados_codigo_error_hw"] += 1
            continue

        # ── Regla 4: Filtro termodinámico ─────────────────────────
        if temperatura < -273.15:
            reporte["descartados_temp_imposible"] += 1
            continue

        # ── Dato válido → agregar al buffer ───────────────────────
        try:
            ts_dt = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            ts_dt = datetime.now()

        filas_mysql.append((ts_dt, est_raw, sen_raw, temperatura))
        reporte["validos"] += 1

    # ── INSERT masivo en MySQL ─────────────────────────────────────
    cursor = conn.cursor()
    sql_insert = """
        INSERT INTO telemetria_limpia
            (timestamp_sensor, estacion, sensor_id, temperatura_motor)
        VALUES (%s, %s, %s, %s)
    """
    cursor.executemany(sql_insert, filas_mysql)

    # ── Guardar reporte de calidad ────────────────────────────────
    sql_reporte = """
        INSERT INTO reporte_calidad
            (total_registros, datos_validos, descartados_nulo,
             descartados_formato_inv, descartados_codigo_hw, descartados_temp_imposible)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    cursor.execute(sql_reporte, (
        reporte["total"],
        reporte["validos"],
        reporte["descartados_nulo"],
        reporte["descartados_formato_invalido"],
        reporte["descartados_codigo_error_hw"],
        reporte["descartados_temp_imposible"],
    ))
    conn.commit()
    cursor.close()

    # ── Resumen en consola ────────────────────────────────────────
    basura = total - reporte["validos"]
    print(f"\n{'='*48}")
    print(f"  REPORTE DE CALIDAD — guardado en MySQL")
    print(f"{'='*48}")
    print(f"  Total registros           : {total}")
    print(f"  Datos VALIDOS insertados  : {reporte['validos']}")
    print(f"  Descartados (nulo/vacío)  : {reporte['descartados_nulo']}")
    print(f"  Descartados (formato inv.): {reporte['descartados_formato_invalido']}")
    print(f"  Descartados (error HW-999): {reporte['descartados_codigo_error_hw']}")
    print(f"  Descartados (imposible)   : {reporte['descartados_temp_imposible']}")
    print(f"  Basura electronica total  : {basura} ({basura/total*100:.1f}%)")
    print(f"{'='*48}\n")

    return reporte


# ============================================================
# 2. ANÁLISIS ESTADÍSTICO — CONSULTA MySQL + NumPy
# ============================================================

def analisis_estadistico(conn: mysql.connector.MySQLConnection) -> tuple[np.ndarray, dict]:
    """
    Consulta los datos limpios desde MySQL y aplica NumPy
    para el análisis estadístico.
    """
    cursor = conn.cursor()
    cursor.execute("SELECT temperatura_motor FROM telemetria_limpia;")
    filas  = cursor.fetchall()
    cursor.close()

    # Convertir resultado MySQL → np.array
    arr = np.array([f[0] for f in filas], dtype=np.float64)

    stats = {
        "promedio": float(np.mean(arr)),
        "maxima":   float(np.max(arr)),
        "minima":   float(np.min(arr)),
        "std_dev":  float(np.std(arr)),
        "mediana":  float(np.median(arr)),
        "n":        len(arr),
    }

    print(f"{'='*48}")
    print(f"  ANÁLISIS ESTADÍSTICO (NumPy desde MySQL)")
    print(f"{'='*48}")
    print(f"  Temperatura promedio      : {stats['promedio']:.2f} °C")
    print(f"  Temperatura maxima hist.  : {stats['maxima']:.2f} °C")
    print(f"  Temperatura minima        : {stats['minima']:.2f} °C")
    print(f"  Desviacion estandar       : {stats['std_dev']:.2f} °C")
    print(f"  Mediana                   : {stats['mediana']:.2f} °C")
    print(f"  Muestras validas en BD    : {stats['n']}")
    print(f"{'='*48}\n")

    return arr, stats


# ============================================================
# 3. VISUALIZACIONES
# ============================================================

def grafico_1_histograma(arr: np.ndarray, stats: dict,
                          out: str = "grafico1_distribucion_termica.png") -> None:
    """
    Histograma de distribución térmica.
    Barras rojas = zona crítica (>= 120 °C).
    """
    fig, ax = plt.subplots(figsize=(11, 6))
    fig.patch.set_facecolor("#0f1117")
    ax.set_facecolor("#1a1d27")

    n_vals, bins, patches = ax.hist(arr, bins=30,
                                    edgecolor="#ffffff22", linewidth=0.5)
    for patch, left, right in zip(patches, bins[:-1], bins[1:]):
        patch.set_facecolor("#e74c3c" if (left+right)/2 >= UMBRAL_SEGURIDAD
                            else "#3498db")

    ax.axvline(UMBRAL_SEGURIDAD, color="#e74c3c",
               linestyle="--", linewidth=2.0, alpha=0.85)
    ax.axvline(stats["promedio"], color="#2ecc71",
               linestyle="-.", linewidth=2.0, alpha=0.85)

    pct_critico = (arr >= UMBRAL_SEGURIDAD).mean() * 100
    ax.set_title(
        f"Distribucion Termica de Motores — Planta GlobalMotors\n"
        f"ALERTA: {pct_critico:.1f}% de lecturas superan el umbral de seguridad ({UMBRAL_SEGURIDAD}°C)",
        fontsize=13, fontweight="bold", color="white", pad=14
    )
    ax.set_xlabel("Temperatura (°C)", fontsize=12, color="#aaaaaa")
    ax.set_ylabel("Frecuencia de lecturas", fontsize=12, color="#aaaaaa")
    ax.tick_params(colors="#aaaaaa")
    for spine in ax.spines.values():
        spine.set_edgecolor("#333344")

    leyenda = [
        mpatches.Patch(color="#3498db", label="Zona segura (< 120°C)"),
        mpatches.Patch(color="#e74c3c", label="Zona critica (>= 120°C)"),
        plt.Line2D([0],[0], color="#e74c3c", linestyle="--",
                   label=f"Umbral ({UMBRAL_SEGURIDAD}°C)"),
        plt.Line2D([0],[0], color="#2ecc71", linestyle="-.",
                   label=f"Promedio ({stats['promedio']:.1f}°C)"),
    ]
    ax.legend(handles=leyenda, fontsize=10, facecolor="#1a1d27",
              labelcolor="white", edgecolor="#444455")

    plt.tight_layout()
    plt.savefig(out, dpi=150, facecolor=fig.get_facecolor())
    plt.close()
    print(f"[GRAFICO 1] Guardado: {out}")


def grafico_2_calidad_datos(reporte: dict,
                             out: str = "grafico2_calidad_datos.png") -> None:
    """
    Barras: datos válidos vs cada categoría de basura electrónica.
    """
    categorias = [
        "Datos\nValidos",
        "Nulos /\nVacios",
        "Codigo Error\nHW (-999)",
        "Temp. Imposible\n(< -273.15C)",
    ]
    valores = [
        reporte["validos"],
        reporte["descartados_nulo"],
        reporte["descartados_codigo_error_hw"],
        reporte["descartados_temp_imposible"],
    ]
    colores = ["#2ecc71", "#e67e22", "#e74c3c", "#9b59b6"]

    fig, ax = plt.subplots(figsize=(11, 6))
    fig.patch.set_facecolor("#0f1117")
    ax.set_facecolor("#1a1d27")

    bars = ax.bar(categorias, valores, color=colores,
                  edgecolor="#ffffff22", linewidth=0.6, width=0.55)
    for bar, val in zip(bars, valores):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(valores) * 0.015,
            str(val), ha="center", va="bottom",
            fontsize=12, fontweight="bold", color="white"
        )

    total   = reporte["total"]
    basura  = total - reporte["validos"]
    pct     = basura / total * 100
    ax.set_title(
        f"Calidad de Datos — Telemetria Semanal (n={total})\n"
        f"{pct:.1f}% de los registros son basura electronica",
        fontsize=13, fontweight="bold", color="white", pad=14
    )
    ax.set_ylabel("Cantidad de registros", fontsize=12, color="#aaaaaa")
    ax.set_ylim(0, max(valores) * 1.18)
    ax.tick_params(colors="#aaaaaa")
    for spine in ax.spines.values():
        spine.set_edgecolor("#333344")
    ax.set_xticks(range(len(categorias)))
    ax.set_xticklabels(categorias, fontsize=11, color="white")

    plt.tight_layout()
    plt.savefig(out, dpi=150, facecolor=fig.get_facecolor())
    plt.close()
    print(f"[GRAFICO 2] Guardado: {out}")


# ============================================================
# MAIN — PIPELINE COMPLETO ETL
# ============================================================

if __name__ == "__main__":
    CSV_PATH = "telemetria_planta.csv"

    # 0. Generar CSV de prueba si no existe
    if not os.path.exists(CSV_PATH):
        print("[WARN] CSV no encontrado. Generando datos de prueba...")
        generar_csv_prueba(CSV_PATH, n=500)

    # 1. Conectar a MySQL y preparar esquema
    conexion = setup_base_de_datos()

    # 2. ETL: limpiar CSV e insertar en MySQL
    reporte = limpiar_e_insertar(CSV_PATH, conexion)

    # 3. Análisis estadístico desde MySQL con NumPy
    datos_limpios, estadisticas = analisis_estadistico(conexion)

    # 4. Generar gráficos
    grafico_1_histograma(datos_limpios, estadisticas)
    grafico_2_calidad_datos(reporte)

    # 5. Cerrar conexión
    conexion.close()
    print("\n[DB] Conexion MySQL cerrada.")
    print("\nMiddleware completado. Archivos para la presentacion:")
    print("   grafico1_distribucion_termica.png")
    print("   grafico2_calidad_datos.png")
