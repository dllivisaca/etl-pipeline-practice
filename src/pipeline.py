from pathlib import Path
import sqlite3

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "seguros.db"

TABLA_ORIGEN = "reclamaciones_origen"
TABLA_DESTINO = "reclamaciones_destino"

def conectar_base_datos() -> sqlite3.Connection:
    """
    Crea y devuelve una conexión a la base de datos SQLite.
    """

    if not DB_PATH.exists():
        raise FileNotFoundError(
            f"No se encontró la base de datos en: {DB_PATH}"
        )

    return sqlite3.connect(DB_PATH)

def obtener_datos_origen(
    connection: sqlite3.Connection,
) -> pd.DataFrame:
    """
    Consulta los datos disponibles en la tabla de origen.
    """

    query = f"""
    SELECT *
    FROM {TABLA_ORIGEN}
    ORDER BY id_reclamacion;
    """

    return pd.read_sql_query(query, connection)

def transformar_datos(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convierte las columnas de fecha al tipo datetime.
    """

    df_transformado = df.copy()

    columnas_fecha = [
        "fecha_reclamacion",
        "fecha_actualizacion",
    ]

    for columna in columnas_fecha:
        df_transformado[columna] = pd.to_datetime(
            df_transformado[columna],
            format="mixed",
            dayfirst=True,
            errors="coerce",
        )

    return df_transformado

def determinar_periodo_proceso(
    fecha_ejecucion: pd.Timestamp,
) -> tuple[pd.Timestamp, pd.Period]:
    """
    Determina la última fecha disponible y el mes que debe actualizarse.
    """

    fecha_datos = (
        fecha_ejecucion.normalize()
        - pd.Timedelta(days=1)
    )

    mes_proceso = fecha_datos.to_period("M")

    return fecha_datos, mes_proceso

def filtrar_periodo(
    df: pd.DataFrame,
    fecha_datos: pd.Timestamp,
    mes_proceso: pd.Period,
) -> pd.DataFrame:
    """
    Selecciona los registros del mes que debe reconstruirse.
    """

    mascara_mes = (
        df["fecha_reclamacion"].dt.to_period("M")
        == mes_proceso
    )

    mascara_fecha = (
        df["fecha_reclamacion"].dt.normalize()
        <= fecha_datos
    )

    return df[mascara_mes & mascara_fecha].copy()

def validar_datos(
    df: pd.DataFrame,
    mes_proceso: pd.Period,
) -> None:
    """
    Valida que los datos estén listos para cargarse.
    """

    if df.empty:
        raise ValueError(
            f"No se encontraron datos para el periodo {mes_proceso}."
        )

    duplicados = df["id_reclamacion"].duplicated().sum()

    if duplicados > 0:
        raise ValueError(
            f"Se encontraron {duplicados} IDs duplicados."
        )

    columnas_obligatorias = [
        "id_reclamacion",
        "id_cliente",
        "numero_poliza",
        "fecha_reclamacion",
        "fecha_actualizacion",
        "tipo_reclamacion",
        "estado",
    ]

    nulos = df[columnas_obligatorias].isna().sum()
    nulos_con_error = nulos[nulos > 0]

    if not nulos_con_error.empty:
        raise ValueError(
            "Existen nulos en columnas obligatorias:\n"
            f"{nulos_con_error}"
        )

    periodos = (
        df["fecha_reclamacion"]
        .dt.to_period("M")
        .unique()
    )

    if len(periodos) != 1 or periodos[0] != mes_proceso:
        raise ValueError(
            "Los datos no corresponden únicamente al periodo esperado."
        )

def preparar_carga(
    df: pd.DataFrame,
    fecha_ejecucion: pd.Timestamp,
    mes_proceso: pd.Period,
) -> pd.DataFrame:
    """
    Agrega columnas de control y ordena las columnas del destino.
    """

    df_carga = df.copy()

    df_carga["mes_proceso"] = str(mes_proceso)
    df_carga["fecha_carga"] = fecha_ejecucion

    columnas_destino = [
        "id_reclamacion",
        "id_cliente",
        "numero_poliza",
        "fecha_reclamacion",
        "fecha_actualizacion",
        "tipo_reclamacion",
        "monto_solicitado",
        "monto_aprobado",
        "estado",
        "mes_proceso",
        "fecha_carga",
    ]

    return df_carga[columnas_destino].copy()

def preparar_registros_sql(
    df: pd.DataFrame,
) -> list[tuple]:
    """
    Convierte las fechas a texto y transforma el DataFrame
    en una lista de tuplas apta para executemany().
    """

    df_sql = df.copy()

    df_sql["fecha_reclamacion"] = (
        df_sql["fecha_reclamacion"]
        .dt.strftime("%Y-%m-%d")
    )

    df_sql["fecha_actualizacion"] = (
        df_sql["fecha_actualizacion"]
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    df_sql["fecha_carga"] = (
        df_sql["fecha_carga"]
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    return list(
        df_sql.itertuples(index=False, name=None)
    )

def cargar_periodo(
    connection: sqlite3.Connection,
    df_carga: pd.DataFrame,
    mes_proceso: pd.Period,
) -> tuple[int, int]:
    """
    Reemplaza dentro de una transacción los registros
    correspondientes al periodo indicado.
    """

    delete_sql = f"""
    DELETE FROM {TABLA_DESTINO}
    WHERE mes_proceso = ?;
    """

    insert_sql = f"""
    INSERT INTO {TABLA_DESTINO} (
        id_reclamacion,
        id_cliente,
        numero_poliza,
        fecha_reclamacion,
        fecha_actualizacion,
        tipo_reclamacion,
        monto_solicitado,
        monto_aprobado,
        estado,
        mes_proceso,
        fecha_carga
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
    """

    registros = preparar_registros_sql(df_carga)

    try:
        connection.execute("BEGIN")

        cursor_delete = connection.execute(
            delete_sql,
            (str(mes_proceso),),
        )

        registros_eliminados = cursor_delete.rowcount

        connection.executemany(
            insert_sql,
            registros,
        )

        connection.commit()

        return registros_eliminados, len(registros)

    except Exception:
        connection.rollback()
        raise

def obtener_conteo_destino(
    connection: sqlite3.Connection,
) -> pd.DataFrame:
    """
    Devuelve la cantidad de registros almacenados por mes.
    """

    query = f"""
    SELECT
        mes_proceso,
        COUNT(*) AS cantidad_registros
    FROM {TABLA_DESTINO}
    GROUP BY mes_proceso
    ORDER BY mes_proceso;
    """

    return pd.read_sql_query(query, connection)

def main() -> None:
    """
    Ejecuta el pipeline completo.
    """

    # fecha_ejecucion = pd.Timestamp.now()
    fecha_ejecucion = pd.Timestamp("2026-08-01 05:00:00")

    print("Iniciando pipeline...")
    print("Fecha de ejecución:", fecha_ejecucion)

    connection = conectar_base_datos()

    try:
        df_origen = obtener_datos_origen(connection)

        print("Registros recibidos:", len(df_origen))

        df_transformado = transformar_datos(df_origen)

        fecha_datos, mes_proceso = determinar_periodo_proceso(
            fecha_ejecucion
        )

        print("Datos disponibles hasta:", fecha_datos.date())
        print("Periodo a actualizar:", mes_proceso)

        df_periodo = filtrar_periodo(
            df_transformado,
            fecha_datos,
            mes_proceso,
        )

        validar_datos(
            df_periodo,
            mes_proceso,
        )

        df_carga = preparar_carga(
            df_periodo,
            fecha_ejecucion,
            mes_proceso,
        )

        eliminados, insertados = cargar_periodo(
            connection,
            df_carga,
            mes_proceso,
        )

        print("Pipeline completado correctamente.")
        print("Registros eliminados:", eliminados)
        print("Registros insertados:", insertados)

        conteo = obtener_conteo_destino(connection)
        print("\nConteo por mes:")
        print(conteo.to_string(index=False))

    finally:
        connection.close()
        print("Conexión cerrada.")

if __name__ == "__main__":
    main()