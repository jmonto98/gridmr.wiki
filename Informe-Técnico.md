# Informe Técnico – Proyecto GridMR

## 1. Descripción del servicio y problema abordado

El proyecto **GridMR** implementa un sistema de **procesamiento distribuido tipo MapReduce** utilizando **FastAPI** y **Docker Compose**.  
Su objetivo es permitir la ejecución de operaciones de análisis de texto de gran tamaño (ejemplo: *word count*, conteo de vocales, promedio de palabras por línea, etc.) de forma **paralela y escalable**, distribuyendo la carga entre varios nodos de cómputo (*workers*).

El problema abordado es el procesamiento eficiente de grandes volúmenes de datos textuales, donde:

* Un único servidor no es suficiente para procesar los datos en tiempo razonable.
* Se requiere **dividir los datos en fragmentos** (chunks) y procesarlos en paralelo.
* Se necesita un **componente central (master)** que orqueste las tareas, recoja los resultados y devuelva un informe unificado al cliente.

---

## 2. Arquitectura del sistema y diagramas

### Descripción general

* **Cliente:** envía solicitudes HTTP REST (`POST /job`) especificando el archivo a analizar, la operación, la categoría y un objetivo opcional.
* **Nodo Master:** recibe la petición, consulta un *manifest* que indica qué fragmentos de datos posee cada worker y envía las tareas a los nodos.
* **Workers:** procesan localmente sus propios fragmentos de texto (fase *Map*), devolviendo resultados parciales al master.
* **Master (fase Reduce):** agrega los resultados y responde al cliente con el resultado consolidado.

### Diagrama arquitectónico (Mermaid)

```mermaid
graph LR
    subgraph GridNet [Docker Network: gridnet]
        Client[Cliente HTTP/REST]
        Master[Master<br/>FastAPI:8000]
        W1[Worker1<br/>FastAPI:8001]
        W2[Worker2<br/>FastAPI:8002]
        W3[Worker3<br/>FastAPI:8003]
        W4[Worker4<br/>FastAPI:8004]
    end

    Client -->|POST /job| Master

    Master -->|/run, /info| W1
    Master -->|/run, /info| W2
    Master -->|/run, /info| W3
    Master -->|/run, /info| W4

    W1 -->|chunks locales<br/>/data| W1Chunks[(./chunks/worker1)]
    W2 -->|chunks locales<br/>/data| W2Chunks[(./chunks/worker2)]
    W3 -->|chunks locales<br/>/data| W3Chunks[(./chunks/worker3)]
    W4 -->|chunks locales<br/>/data| W4Chunks[(./chunks/worker4)]

    Master -->|GridFS simulado<br/>/app/gridfs| GridFS[(./master/gridfs)]
