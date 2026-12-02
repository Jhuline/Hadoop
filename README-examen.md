# Conectividad de sondas RIPE Atlas por país

Proyecto final de Big Data de Jhuline Silva. El proyecto consulta RIPE Atlas para comparar el estado de las sondas públicas en Argentina, Brasil, Chile, Colombia y Perú.

[Ver el dashboard de Looker Studio](https://datastudio.google.com/reporting/b23e8ad1-3c0c-48a5-9bb5-a790f9c1c80a)

[Informe técnico (PDF)](docs/informe-tecnico.pdf)

[Video de la demostración](https://youtu.be/jvebS4k-ih0)

## Flujo de datos

El productor consulta la API de RIPE Atlas y publica un mensaje por sonda con `kafka-console-producer`. Cada captura usa un tópico independiente con una partición. Spark lee el tópico por lotes, agrupa los registros por país y guarda los indicadores como JSON en una carpeta compartida entre Docker y la instancia EC2. Los resultados se transfieren a Google Sheets para visualizarlos en Looker Studio.

- **Sondas conectadas (%)**. Sondas conectadas divididas por el total de sondas públicas incluidas con estado conectado o desconectado.
- **IPv6 funcional (%)**. Sondas conectadas con IPv6 funcional divididas por las sondas conectadas con una evaluación IPv6 disponible.

La consulta del video se ejecutó el **2 de diciembre de 2026 a las 02:25:36 UTC (1 de diciembre a las 23:25:36 en Chile)** e incluyó 505 sondas. Para Chile, el primer indicador fue **63,24 % (86 de 136)** y el segundo fue **85,71 % (30 de 35)**. Esta es la consulta que documentan el informe y los archivos de ejemplo.

## Reproducir la prueba en EC2

Con Docker, Docker Compose v2 con soporte de `!reset` y Python 3 instalados, ejecuta estos comandos desde la raíz del fork, donde están `docker-compose.yml` y `compose.exam.yml`. La prueba usó Docker Compose **2.40.3**.

```bash
mkdir -p netmonitor/results
sudo docker compose -f docker-compose.yml -f compose.exam.yml up -d kafka spark-master spark-worker
sudo docker compose -f docker-compose.yml -f compose.exam.yml ps
```

Una vez que Kafka termine de iniciar, crea un tópico para la consulta y publica los registros.

```bash
topic=netmonitor-$(date -u +%Y%m%d-%H%M%S)
python3 netmonitor/produce.py "$topic"
sudo docker exec kafka kafka-get-offsets --bootstrap-server kafka:9092 --topic "$topic"
```

Ejecuta el trabajo en Spark y consulta el JSON resultante.

```bash
sudo docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-master \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=2 \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.jars.ivySettings=/exam/ivy.xml \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0,org.apache.kafka:kafka-clients:3.9.1 \
  /exam/indicators.py "$topic" "/exam/results/$topic"

cat "netmonitor/results/$topic"/part-*.json
```

Dentro del contenedor, el resultado queda en `/exam/results/`. Desde la EC2 se accede a los mismos archivos en `netmonitor/results/`. La consulta del video dejó la [parte JSON original](netmonitor/results/netmonitor-20261202-022536/part-00000-1f6e27ba-90e5-4396-9ead-9f137951dcf3-c000.json) y el marcador [`_SUCCESS`](netmonitor/results/netmonitor-20261202-022536/_SUCCESS). La misma captura está disponible como [JSONL](resultados-netmonitor.jsonl) y [CSV](resultados-netmonitor.csv). La primera carga de Sheets se hizo con una importación manual. La consulta del video se publicó con el proceso automatizado.

## Actualizar Google Sheets desde la EC2

La pestaña **Resultados** también puede actualizarse desde el JSON de una ejecución nueva. [publicar_sheets.py](netmonitor/publicar_sheets.py) lee los archivos de Spark y envía las cinco filas a [un receptor de Apps Script](netmonitor/recibir_resultados.gs). El receptor comprueba el código privado y los datos antes de actualizar las filas debajo de los encabezados.

Para configurar el receptor, abre **Extensiones → Apps Script** desde la hoja, copia el código del receptor y define las propiedades `NETMONITOR_SHEET_ID` y `NETMONITOR_TOKEN`. Implementa el proyecto como aplicación web ejecutada por la persona propietaria y accesible para que la EC2 pueda enviar los datos. Guarda la URL de la aplicación y el código privado fuera del repositorio. Desde Ubuntu, con los contenedores activos, ejecuta:

```bash
read -rp 'URL de Apps Script: ' NETMONITOR_SHEETS_URL
read -rsp 'Código privado: ' NETMONITOR_TOKEN; echo
export NETMONITOR_SHEETS_URL NETMONITOR_TOKEN
bash netmonitor/actualizar.sh
```

La automatización de la consulta del video confirmó la actualización de cinco filas en Sheets. Verifica la hora de consulta en la hoja y usa **Actualizar datos** en Looker Studio si el informe todavía muestra los valores anteriores.

## Validación de la consulta del video

El tópico `netmonitor-20261202-022536` tiene una partición, con offset inicial **0** y offset final exclusivo **505**. La suma de `probes` en el JSON dio **505** (103 + 179 + 136 + 55 + 32). Se recalcularon los diez porcentajes desde los conteos y se comprobó que las cinco filas coincidían con Google Sheets. Para Chile, **86 ÷ 136 × 100 = 63,24 %** y **30 ÷ 35 × 100 = 85,71 %**.

Desde la raíz del proyecto, puedes repetir el cálculo independiente:

```bash
python3 - <<'PY'
import json
from pathlib import Path

rows = [json.loads(line) for line in Path("resultados-netmonitor.jsonl").read_text().splitlines()]
assert len(rows) == 5
assert sum(row["probes"] for row in rows) == 505
for row in sorted(rows, key=lambda row: row["country"]):
    connected = round(100 * row["connected_probes"] / row["probes"], 2)
    ipv6 = round(100 * row["ipv6_working"] / row["ipv6_evaluated"], 2)
    assert connected == row["connected_pct"]
    assert ipv6 == row["ipv6_working_pct"]
    print(row["country"], connected, ipv6)
PY
```

## Fuentes

- [Repositorio de infraestructura del curso](https://github.com/juliopez/Hadoop)
- [API de sondas de RIPE Atlas](https://atlas.ripe.net/docs/apis/rest-api-reference/probes/probes_list/)
- [Etiquetas de conectividad de RIPE Atlas](https://atlas.ripe.net/docs/getting-started/probe-tags/)
