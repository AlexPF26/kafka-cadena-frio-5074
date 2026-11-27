# Fase 4. Análisis arquitectónico

### 1. HDFS frente a Kafka: ¿Cómo soluciona esta arquitectura el Small Files Problem?

En la arquitectura anterior, cada camión enviaba un pequeño archivo CSV cada minuto a HDFS. Esto provocaba que se acumularan miles de archivos pequeños y que el NameNode tuviera que gestionar demasiados metadatos, afectando a su rendimiento.

Con Kafka, en lugar de crear un archivo por cada lectura, los datos se envían como mensajes a un Topic llamado `telemetria-frio`. Estos mensajes se almacenan de forma organizada en particiones.

De esta manera, Kafka evita la creación continua de pequeños archivos y permite que los datos se procesen en tiempo real. Posteriormente, los consumidores pueden agrupar esos datos y almacenarlos en HDFS en archivos más grandes, por ejemplo, en formato Parquet.

### 2. Claves y paralelismo: ¿Qué ocurriría si elimináramos el parámetro key? ¿Y si conectáramos una cuarta instancia?

**Si elimináramos el parámetro `key`:**

Actualmente, utilizamos el identificador del vehículo como clave para que todos sus mensajes lleguen siempre a la misma partición.

Esto permite mantener el orden de las lecturas de cada camión.

Si elimináramos la clave, los mensajes podrían repartirse entre distintas particiones. Como consecuencia, perderíamos la garantía de mantener el orden cronológico de los mensajes de cada vehículo.

**Si conectáramos una cuarta instancia:**

Actualmente tenemos 3 particiones y 2 consumidores. Si añadimos un cuarto consumidor, una de las instancias se quedaría sin recibir mensajes.

Esto ocurre porque una partición solo puede estar asignada a un consumidor dentro del mismo grupo.

Por tanto, para aprovechar los cuatro consumidores simultáneamente, necesitaríamos tener al menos 4 particiones.

### 3. Puente hacia Apache Spark: ¿Qué cambio habría que aplicar en KAFKA_ADVERTISED_LISTENERS?

Actualmente, Kafka utiliza `localhost:9092` para permitir las conexiones desde nuestra máquina.

Sin embargo, si queremos conectar otro contenedor, como Apache Spark, este deberá utilizar el nombre del servicio de Kafka dentro de Docker, en lugar de `localhost`.

Para permitir ambos accesos, necesitamos configurar dos direcciones:

- `localhost:9092`: para conectarnos desde nuestra máquina.
- `kafka:9092`: para conectarnos desde otros contenedores de Docker.

La configuración de las direcciones anunciadas sería:

```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka:9092
```

Así, tanto nuestra máquina como otros contenedores podrán acceder a Kafka utilizando la dirección correspondiente.

**Nota:** Los nombres de los listeners y sus puertos deben coincidir con la configuración de escucha y el mapeo de protocolos de Kafka.

### Referencias bibliográficas

[1] Apache Software Foundation, "Apache Kafka Documentation". Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, "HDFS Architecture Guide". Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html