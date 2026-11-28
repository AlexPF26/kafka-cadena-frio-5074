## Análisis arquitectónico

### 1. HDFS frente a Kafka: ¿Cómo soluciona esta arquitectura el Small Files Problem?

El problema del Small Files se produce porque cada camión genera pequeños ficheros CSV cada minuto con información sobre su temperatura y posición GPS. Al acumularse miles de ficheros de peuqeño tamaño, el NameNode de HDFS se sobrecarga al procesar tal cantidad de metadatos lo que provoca un consumo elevado de memoria y recursos, degradando el rendimiento del sistema. [1]

Para solucionar este problema, se utiliza Apache Kafka como sistema de ingestión de datos en tiempo real. En lugar de generar continuamente pequeños ficheros, los camiones envían sus lecturas como mensajes a un Topic de Kafka (telemetria-frio), donde se almacenan de forma continua y se distribuyen en particiones. Kafka agrupa los mensajes en segmentos de registros (log segments), evitando tener que gestionar un fichero independiente por cada lectura. De esta manera, se reduce la presión sobre el NameNode y se faclita el procesamiento de los datos en tiempo real, permitiendo detectar rápidamente temperaturas anómalas y actuar ante posibles roturas de la cadena de frío.


### 2. Claves y paralelismo: ¿Qué ocurriría si elimináramos el parámetro key? ¿Y si conectáramos una cuarta instancia?

Si se elimina el parámetro key del productor, Kafka dejaría de utilizar el identificador del `vehiculo` como criterio de particionado. En consecuencia, los mensajes podrían distribuirse entre distintas particiones, perdiendo la garantía de que todos los eventos de un mismo camión se almacenen en una única partición. Esto afectaría al orden cronológico de las lecturas, ya que Kafka garantiza el orden de los mensajes únicamente dentro de cada partición, pero no entre particiones diferentes. Al utilizar vehiculo como clave, Kafka aplica un particionado determinista mediante una función hash, de forma que todos los mensajes de un mismo camión se dirigen siempre a la misma partición, conservando su orden de llegada. [2]

Si conectáramos una cuarta instancia a grupo-alertas-frio manteniendo las tres particiones del Topic, Kafka realizaría un proceso de rebalance para redistribuir las particiones entre los consumidores. Sin embargo, como cada partición solamente puede estar asignada a un consumidor dentro del mismo grupo, la cuarta instancia permanecería inactiva (idle), sin recibir mensajes. Para aprovechar los cuatro consumidores sería necseario aumentar el número de particiones del Topic, permitiendo que cada instancia tuviera asignada al menos una partición. [3]



### 3. Puente hacia Apache Spark: ¿Qué cambio habría que aplicar en KAFKA_ADVERTISED_LISTENERS?

Para permitir que Kafka reciba conexiones tanto desde el equipo anfitrión como desde otros contenedores Docker, habría que configurar dos listeners en la variable KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092 para las aplicaciones ejecutadas desde el equipo local e INTERNAL://kafka:9092 para las aplicaciones que se ejecuten dentro de la misma red Docker, como Apache Spark Structured Streaming. La configuración sería:

`KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka:9092`


### Referencias bibliográficas

[1] K. V. Shvachko, H. Kuang, S. Radia, and R. Chansler, “The Hadoop Distributed File System,” in Proc. 2010 IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST), 2010. Disponible en:

[2] Apache Software Foundation, “Introduction,” Apache Kafka Documentation, versión 4.4. [En línea]. Disponible en: https://kafka.apache.org/44/getting-started/introduction/.

[3] Apache Software Foundation, “Consumer Rebalance Protocol,” Apache Kafka Documentation, versión 4.4. [En línea]. Disponible en: https://kafka.apache.org/44/operations/consumer-rebalance-protocol/. [Accedido: 28-nov-2026].
