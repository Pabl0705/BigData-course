"""
Práctica Tema 1: ETL + Batch + Streaming (simulado) + Mini-pipeline
-------------------------------------------------------------------
Instrucciones rápidas:
1) Asegúrate de tener 'Chinook_Sqlite.sqlite' en esta misma carpeta.
2) Instala dependencias:  pip install pandas
3) Ejecuta:  python pipeline.py

Entregables que genera este código:
- data/ventas_limpias.csv             (resultado ETL)
- data/batch_resultados.csv           (resultado batch)
- logs/stream_alerts.log              (alertas streaming)
- warehouse/analytics.db              (tablas analíticas)
"""

from pathlib import Path
import sqlite3
import time
from datetime import datetime, timezone
from typing import Dict, Tuple
from collections import deque, defaultdict
from datetime import timedelta

import pandas as pd

# -----------------------------
# Rutas de salida (se crean solas)
# -----------------------------
DATA_DIR = Path("data"); DATA_DIR.mkdir(exist_ok=True)
LOGS_DIR = Path("logs"); LOGS_DIR.mkdir(exist_ok=True)
WH_DIR   = Path("warehouse"); WH_DIR.mkdir(exist_ok=True)

SRC_DB = "Chinook_Sqlite.sqlite"                     # origen
CSV_ETL = DATA_DIR / "ventas_limpias.csv"            # salida ETL
CSV_BATCH = DATA_DIR / "batch_resultados.csv"        # salida batch
WH_DB = WH_DIR / "analytics.db"                      # “data warehouse” local
STREAM_LOG = LOGS_DIR / "stream_alerts.log"          # log alertas streaming

# -----------------------------
# 1) ETL
# -----------------------------
def extract_data(db_path: str) -> Dict[str, pd.DataFrame]:
    """
    EXTRAER tablas necesarias desde Chinook.
    Debe devolver un dict con: 'Invoice', 'InvoiceLine', 'Customer'
    """
    assert Path(db_path).exists(), f"No encuentro {db_path}"
    with sqlite3.connect(db_path) as conn:
######################################################################################
#ACTIVIDAD 1 - 20%
#COMPLETA LAS CONSULTAS SELECT * FROM <>
######################################################################################

# Utilizamos SELECT * para seleccionar todos los campos de cada tabla (Invoice, InvoiceLine y Customer)

        df_invoice     = pd.read_sql_query("SELECT * FROM Invoice", conn)
        df_invoiceline = pd.read_sql_query("SELECT * FROM InvoiceLine", conn)
        df_customer    = pd.read_sql_query("SELECT * FROM Customer", conn)
    return {
        "Invoice": df_invoice,
        "InvoiceLine": df_invoiceline,
        "Customer": df_customer,
    }

def transform_data(dfs: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    """
    TRANSFORMAR:
      - Unir InvoiceLine -> Invoice (por InvoiceId)
      - Calcular total_linea = UnitPrice * Quantity
      - Normalizar fecha a year, month, year_month (YYYY-MM)
      - Unir Customer (por CustomerId) para obtener Country
    Debe devolver un DataFrame limpio a nivel de línea de factura.
    """
    inv  = dfs["Invoice"].copy()
    il   = dfs["InvoiceLine"].copy()
    cust = dfs["Customer"].copy()

    # Join básico líneas + cabecera
    df = il.merge(inv[["InvoiceId", "CustomerId", "InvoiceDate", "BillingCountry"]],
                  on="InvoiceId", how="left")

    # total línea
    df["total_linea"] = df["UnitPrice"] * df["Quantity"]

    # fechas
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"])
    df["year"] = df["InvoiceDate"].dt.year
    df["month"] = df["InvoiceDate"].dt.month
    df["year_month"] = df["InvoiceDate"].dt.to_period("M").astype(str)

    # Join con cliente para tener país (usaremos Country del cliente)
    df = df.merge(cust[["CustomerId", "Country", "FirstName", "LastName"]],
                  on="CustomerId", how="left")

    # Orden de columnas amigable
    cols = [
        "InvoiceId", "CustomerId", "FirstName", "LastName",
        "Country", "BillingCountry",
        "InvoiceDate", "year", "month", "year_month",
        "TrackId", "UnitPrice", "Quantity", "total_linea"
    ]
    df = df[cols]

######################################################################################
#ACTIVIDAD 2 - 25%
#Limpieza e integridad de datos 
#2.1 Elimina nulos y duplicados 
#2.2 Asegurate de que las columnas criticas (IDs) no son nulas 
#2.3 Asegura una consistencia en los datos (fechas en formato válido, importes no negativos...)
######################################################################################

    # Eliminar nulos y duplicados de df

    df = df.drop_duplicates()

    df = df.dropna()

    # Con df.dropna() ya se ha asegurado que no es nulo ninguna columna, pero podemos hacer incapie en ID sin problema:

    df = df.dropna(subset=["InvoiceId", "CustomerId", "TrackId"])

    # Asegurar la correcta conversión de las fechas, en caso de no poner transformarlas en nulos y eliminarlas

    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], format="%Y-%m", errors="coerce")
    df = df.dropna(subset=["InvoiceDate"]) 

    # Asegurar que las fechas no son imposibles (fechas más allá de la actual)

    hoy = pd.Timestamp.today().normalize()
    df = df[df["InvoiceDate"] <= hoy]

    df = df[df["InvoiceDate"] <= hoy]

    # Asegurar y precio por unidad y cantidades compradas y importes no negativos, ya que estos deberian ser imposibles

    df = df[(df["UnitPrice"] >= 0) & (df["Quantity"] >= 0) & (df["total_linea"] >= 0)]

    return df

def load_data_clean(df_clean: pd.DataFrame, csv_path: Path, wh_db: Path) -> None:
    """
    CARGAR:
      - Guardar CSV limpio (ventas_limpias.csv)
      - Guardar tabla 'ventas_limpias' en warehouse/analytics.db
    """
    df_clean.to_csv(csv_path, index=False)
    with sqlite3.connect(wh_db) as conn:
        df_clean.to_sql("ventas_limpias", conn, if_exists="replace", index=False)

# -----------------------------
# 2) Batch processing
# -----------------------------
def batch_processing(df_clean: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    A partir de df_clean, calcular:
      - facturación por año y país -> df_year_country
      - top 5 clientes por facturación -> df_top_customers
    Guardar batch_resultados.csv con un pequeño resumen KPI.
    """
######################################################################################
#ACTIVIDAD 3 - 35%
#Rellena las funciones  3.1 y 3.2
######################################################################################

    # Agrupar los campos por año y pais y sumar los importes. Por otra parte, el reset_index es muy necesario ya que
    # al agrupar los campos (he usado el pais, en vez de el pais de facturación, no se si mi interpretación pueda ser incorrecta)

    df_year_country = df_clean.groupby(["year", "Country"])["total_linea"].sum().round(2).reset_index()
                   
    # Top 5 clientes por facturación, agrupamos por CostumerId (el cual es único para cada cliente, pero no para cada factura)
    # Sumamos la facturación de los clientes, ordenamos por orden descendente (ascending false) y seleccionamos los 5 primeros
    
    df_top_customers = (df_clean.groupby(["CustomerId", "FirstName", "LastName"])["total_linea"].sum().reset_index()
                        .sort_values("total_linea", ascending=False).head(5))  # top 5

    # Pequeño resumen CSV con 3 KPIs
    kpi_total = df_clean["total_linea"].sum()
    last_year = int(df_clean["year"].max())
    top_country_last = (df_year_country[df_year_country["year"] == last_year]
                        .sort_values("total_linea", ascending=False).head(1))

    summary = pd.DataFrame([{
        "revenue_total": round(kpi_total, 2),
        "ultimo_anio": last_year,
        "pais_top_ultimo_anio": top_country_last.iloc[0]["Country"] if not top_country_last.empty else "",
        "revenue_pais_top_ultimo_anio": round(float(top_country_last.iloc[0]["total_linea"]), 2) if not top_country_last.empty else 0.0
    }])
    summary.to_csv(CSV_BATCH, index=False)

    # Guardar tablas analíticas en el DW
    with sqlite3.connect(WH_DB) as conn:
        df_year_country.to_sql("batch_year_country", conn, if_exists="replace", index=False)
        df_top_customers.to_sql("batch_top5_customers", conn, if_exists="replace", index=False)

    return df_year_country, df_top_customers

# -----------------------------
# 3) Streaming simulado
# -----------------------------
######################################################################################
#ACTIVIDAD 4 - 20%
#Sustituye el cuerpo de este proceso streaming (este funciona perfectamente ya) por uno que simule una ventana deslizante de ls ultimos 10 minutos con revenue por pais
#Este streaming procesa cada evento de manera independiente (lee una fila, muestra la informacion y lanza una alera), pero en la vida real los streamings analizan ventanas de tiempo, no eventos aislados
#En la nueva versión:
#Se añade a una ventana temporal con (timestamp, country, amount)
#Se eliminan eventos antiguos cuya fecha sea más de 10 minutos anterior al timestamp actual.
#Con los eventos de la ventana activa se calcula la facturación total por pais en los ultimos minutos y se muesra por pantalla el pais con mayor revenue de esa ventana
#Mantenemos la alerta existente
######################################################################################
def stream_processing(csv_clean_path: Path, threshold: float = 20.0, window_minutes=10, sleep_secs: float = 0.1) -> None:
    """
    Lee ventas_limpias.csv 'evento a evento' (fila a fila) simulando tiempo real.
    Lanza ALERTA si total_linea > threshold. Registra en logs/stream_alerts.log
    """
    assert csv_clean_path.exists(), f"No existe {csv_clean_path}"

    window = deque()  # deque() permite una buena manipulación de los datos dentro suyo, actuando casi como un mini database

    country_total = {}  # Diccionario vacio que contendra country:amount_final

    country_alerted = set()  # Países actualmente con alerta ya enviada (para evitar enviar)

    stream_csv = pd.read_csv(csv_clean_path, chunksize=1, parse_dates=["InvoiceDate"])

    with open(STREAM_LOG, "w", encoding="utf-8") as alert_log:
        alert_log.write(f"# Stream run {datetime.now(timezone.utc).isoformat()}\n")
        count = 0
        for chunk in stream_csv:
            # Seleccionar la primera del dataframe y seleccionar timestamp, country y facturación
            row = chunk.iloc[0]  
            ts = row["InvoiceDate"]
            country = row.get('Country','')
            amount = float(row["total_linea"])
            actual_ts = ts   # Utilizamos el timestamp del ultimo evento como tiempo actual (creando una variable para generar menor confusión)

            window.append((ts, country, amount))  # Añadimos tupla a la ventana
            country_total[country] = country_total.get(country, 0.0) + amount # Añadimos al diccionario el pais con valor por defecto 0 y sumamos la nueva cantidad

            limit = actual_ts - timedelta(minutes=window_minutes) # Calculamos la ventana de tiempo (tenemos 10 minutos, si son las 12:10 solo se quedaran eventos desde la 12:00)
            while window and window[0][0] < limit:
                old_ts, old_country, old_amount = window.popleft() # Eliminamos los eventos fuera de la ventana deslizante
                country_total[old_country] -= old_amount  # Restamos tambien la facturación en el diccionario
                if country_total[old_country] <= 1e-9:  # Si al restar el revenue de un pais se queda a 0, se elimina del dicc
                    country_total.pop(old_country, None)

            if country_total:
                top_country, top_revenue = max(country_total.items(), key=lambda country_and_revenue: country_and_revenue[1])
                msg = f"[{actual_ts}] Top pais={top_country:<20} Revenue ventana={top_revenue:.2f}"
            else:
                msg = f"[{actual_ts}] Ventana vacía"

            print(msg)

            # Condición para creación de alerta

            win_rev = country_total.get(country, 0.0)   # Crear una variable con el revenue en la ventana de tiempo

            if win_rev > threshold and country not in country_alerted:
                alert = f"ALERTA: Factura grande (> {threshold}) -> {win_rev:.2f} Country={country}"
                print("  -->", alert)
                alert_log.write(alert + "\n")
                country_alerted.add(country)

            elif win_rev <= threshold and country in country_alerted:
                country_alerted.remove(country)

            count += 1
            time.sleep(sleep_secs)

    print(f"Streaming finalizado. Eventos procesados: {count}")
    print(f"Alertas en: {STREAM_LOG}")

def main():
    print("== ETL: extract ==")
    dfs = extract_data(SRC_DB)

    print("== ETL: transform ==")
    df_clean = transform_data(dfs)

    print("== ETL: load ==")
    load_data_clean(df_clean, CSV_ETL, WH_DB)
    print(f"CSV limpio: {CSV_ETL}")
    print(f"DW local:   {WH_DB} (tabla ventas_limpias)")

    print("== BATCH processing ==")
    df_year_country, df_top_customers = batch_processing(df_clean)
    print(f"Batch resumen: {CSV_BATCH}")
    print("Top 5 clientes:\n", df_top_customers)

    print("== STREAMING simulado ==")
    stream_processing(CSV_ETL, threshold=20.0, sleep_secs=0.1)

if __name__ == "__main__":
    main()
