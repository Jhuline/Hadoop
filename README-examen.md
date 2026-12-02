# Conectividad de sondas RIPE Atlas por país

Proyecto final de Big Data de Jhuline Silva. El proyecto consulta RIPE Atlas para comparar el estado de las sondas públicas en Argentina, Brasil, Chile, Colombia y Perú.

[Ver el dashboard de Data Studio](https://datastudio.google.com/reporting/b23e8ad1-3c0c-48a5-9bb5-a790f9c1c80a)

[Informe técnico (PDF)](docs/informe-tecnico.pdf)

[Video de la demostración](https://youtu.be/jvebS4k-ih0)

## Flujo de datos

El productor consulta la API de RIPE Atlas y publica un mensaje por sonda en Kafka. Spark lee el tópico por lotes, agrupa los registros por país y guarda los indicadores como JSON en una carpeta compartida entre Docker y la instancia EC2. Los resultados se transfieren a Google Sheets para visualizarlos en Data Studio.

- **Sondas conectadas (%)**. Sondas conectadas divididas por el total de sondas públicas incluidas con estado conectado o desconectado.
- **IPv6 funcional (%)**. Sondas conectadas con IPv6 funcional divididas por las sondas conectadas con una evaluación IPv6 disponible.

La prueba del 1 de diciembre de 2026 incluyó 505 sondas. Para Chile, el primer indicador fue 61,76 % (84 de 136) y el segundo fue 86,11 % (31 de 36). Los resultados describen las sondas observadas y su estado en la consulta.

## Reproducir la prueba en EC2

Con Docker, Docker Compose y Python 3 instalados, ejecuta estos comandos desde la raíz del fork, donde están `docker-compose.yml` y `compose.exam.yml`.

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

Dentro del contenedor, el resultado queda en `/exam/results/`. Desde la EC2 se accede a los mismos archivos en `netmonitor/results/`. La muestra de esta ejecución está en [JSON](resultados-netmonitor.jsonl) y [CSV](resultados-netmonitor.csv). Para la visualización se importó el CSV a la pestaña **Resultados** de Google Sheets y se conectó esa pestaña a Data Studio.

## Actualizar Google Sheets desde la EC2

La pestaña **Resultados** también puede actualizarse desde el JSON de una ejecución nueva. [publicar_sheets.py](netmonitor/publicar_sheets.py) lee los archivos de Spark y envía las cinco filas a [un receptor de Apps Script](netmonitor/recibir_resultados.gs). El receptor comprueba el código privado y los datos antes de actualizar las filas debajo de los encabezados.

Para configurar el receptor, abre **Extensiones → Apps Script** desde la hoja, copia el código del receptor y define las propiedades `NETMONITOR_SHEET_ID` y `NETMONITOR_TOKEN`. Implementa el proyecto como aplicación web ejecutada por la persona propietaria y accesible para que la EC2 pueda enviar los datos. Guarda la URL de la aplicación y el código privado fuera del repositorio. Desde Ubuntu, con los contenedores activos, ejecuta:

```bash
read -rp 'URL de Apps Script: ' NETMONITOR_SHEETS_URL
read -rsp 'Código privado: ' NETMONITOR_TOKEN; echo
export NETMONITOR_SHEETS_URL NETMONITOR_TOKEN
bash netmonitor/actualizar.sh
```

La prueba del 1 de diciembre a las 21:43 de Chile (2 de diciembre a las 00:43 UTC) publicó 505 mensajes en Kafka y confirmó la escritura de cinco filas en Sheets. Para comprobar la consulta nueva en la demostración, revisa la fecha en la hoja y usa **Actualizar datos** en Data Studio si el informe todavía muestra los valores anteriores.

## Fuentes

- [Repositorio de infraestructura del curso](https://github.com/juliopez/Hadoop)
- [API de sondas de RIPE Atlas](https://atlas.ripe.net/docs/apis/rest-api-reference/probes/probes_list/)
- [Etiquetas de conectividad de RIPE Atlas](https://atlas.ripe.net/docs/getting-started/probe-tags/)
