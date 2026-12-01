# Proyecto 6: Bizum en Tiempo Real

Sistema de procesamiento de transacciones en flujo (*Structured Streaming* con PySpark) que ingesta transferencias Bizum en formato CSV desde la carpeta `recibidos/`, clasifica operaciones de importe elevado (`> 100 €`), agrega montos en ventanas de 30 segundos para detectar envíos repetidos (`repetido` vs. `unico`) y persiste el estado mediante checkpointing (`./chk_bizums`).

## Integrantes del Equipo

| Integrante | Usuario GitHub | Contribución Principal |
| :--- | :--- | :--- |
| [Chávez Aguilera Josué] | `@Chavez-Josue` | Configuración de Spark, descarga de dataset, simulador y consolidación final |
| [Cuellar Ponce Angel Fernando] | `@Angel232234` | Lectura streaming CSV (`readStream`) y clasificación de importe alto |
| [Jacobo Galindo Saul] | `@Jacobo717` | Agregación por ventanas de 30s, detección de repetidos y checkpointing |
| [Gonzalez Garcia Luis Donaldo] | `@luiss165` | Análisis teórico (`exactly-once` vs. socket), autoevaluación y Spark UI |

## Arquitectura del Flujo

1. **Ingesta (`readStream`):** Lectura incremental de ficheros CSV (`Nombre;Cantidad;Concepto`) con esquema explícito y marca temporal `current_timestamp()`.
2. **Clasificación:** Etiquetado de transacciones superiores a 100 € como `"Importe alto (revisar)"`.
3. **Ventanas y Detección de Fraude:** Agrupación cada 30 segundos por remitente para calcular `Total_Enviado` y `Num_Bizums`, marcando como `"repetido"` cualquier usuario con más de un envío en la ventana.
4. **Salida y Tolerancia a Fallos:** Escritura en modo `update` cada 15 segundos con respaldo de estado en `./chk_bizums` para garantizar semántica *exactly-once*.

## Ejecución

Abre `Proyecto6_Bizum_Streaming.ipynb` directamente desde el botón **Open in Colab** en la parte superior del cuaderno y ejecuta todas las celdas en orden (**Entorno de ejecución → Ejecutar todas**).
