"""Descarga datos de MeteoGalicia e súbeos a Databricks e/ou Snowflake.

Uso normal (últimas 12 horas):      python extractor.py
Recarga histórica (bloque concreto): INICIO=2026-12-01T00:00 python extractor.py
"""
import datetime as dt
import json
import os
import pathlib
import urllib.parse
import urllib.request

ESTACIONS = "10124,10045,14003,10144,19001,10147"
BASE = "https://servizos.meteogalicia.gal/mgrss/observacion"
HORAS = 12  # máximo que admite o servizo por petición


def descargar(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=60) as resposta:
        return json.load(resposta)


def subir_databricks(ficheiros: dict) -> None:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()  # le DATABRICKS_HOST e DATABRICKS_TOKEN
    for carpeta, ruta in ficheiros.items():
        destino = f"/Volumes/workspace/meteo_bronze/landing/{carpeta}/{ruta.name}"
        with open(ruta, "rb") as f:
            w.files.upload(destino, f, overwrite=False)


def subir_snowflake(ficheiros: dict) -> None:
    import snowflake.connector
    con = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        authenticator="PROGRAMMATIC_ACCESS_TOKEN",
        token=os.environ["SNOWFLAKE_TOKEN"],
        database="METEO_DB", schema="BRONZE",
    )
    try:
        for carpeta, ruta in ficheiros.items():
            con.cursor().execute(
                f"PUT 'file://{ruta.resolve().as_posix()}' @landing/{carpeta}/ AUTO_COMPRESS=FALSE"
            )
    finally:
        con.close()


def main() -> None:
    agora = dt.datetime.now(dt.timezone.utc).replace(minute=0, second=0, microsecond=0)
    if os.getenv("INICIO"):  # recarga histórica
        inicio = dt.datetime.fromisoformat(os.environ["INICIO"]).replace(tzinfo=dt.timezone.utc)
    else:                    # funcionamento normal: últimas 12 horas
        inicio = agora - dt.timedelta(hours=HORAS)

    params = urllib.parse.urlencode({
        "dataIni": inicio.strftime("%d/%m/%Y %H:%M"),
        "numHoras": HORAS,
        "idEst": ESTACIONS,
    })
    horario = descargar(f"{BASE}/datosHorariosEstacions.action?{params}")
    estacions = descargar(f"{BASE}/estadoEstacionsMeteo.action?idEst={ESTACIONS}")

    selo = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    saida = pathlib.Path("saida")
    saida.mkdir(exist_ok=True)
    ficheiros = {
        "horario": saida / f"horario_{selo}_{inicio:%Y%m%d%H}.json",
        "estacions": saida / f"estacions_{selo}_{inicio:%Y%m%d%H}.json",
    }
    ficheiros["horario"].write_text(json.dumps(horario, ensure_ascii=False), encoding="utf-8")
    ficheiros["estacions"].write_text(json.dumps(estacions, ensure_ascii=False), encoding="utf-8")

    if os.getenv("DATABRICKS_HOST"):
        subir_databricks(ficheiros)
    if os.getenv("SNOWFLAKE_ACCOUNT"):
        subir_snowflake(ficheiros)
    print(f"Subidos {len(ficheiros)} ficheiros co selo {selo} (inicio {inicio:%Y-%m-%d %H:%M} UTC)")


if __name__ == "__main__":
    main()