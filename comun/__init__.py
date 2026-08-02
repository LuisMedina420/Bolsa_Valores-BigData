# Paquete compartido entre la API, el consumer y el job de Spark.
#
# Vive fuera de api/ a propósito: la limpieza de una orden debe ser LA MISMA
# función en los tres sitios. Si el consumer y Spark limpiaran cada uno por su
# cuenta, sus balances divergirían y la reconciliación del Día 2 mediría mi bug
# en vez de medir la pérdida de eventos.
