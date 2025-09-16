# Informe Técnico – Proyecto GridMR

**Curso:** ST0263 / SI3007 – 2025-2  
**Proyecto:** GridMR – Sistema MapReduce en Grid Computing  
**Autores:** _Daniel Alberto Posada Murillo, John Jairo Montoya Moreno, Orleis Quiceno Velasquez_  

---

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

### Diagrama arquitectónico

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
````
---

### Secuencia de un Job
```mermaid
sequenceDiagram
  participant C as Cliente
  participant M as Maestro
  participant W1 as Worker1
  participant W2 as Worker2
  C->>M: POST /job {file_key, operation, category, target?}
  M->>W1: POST /run {..., chunk_ids}
  M->>W2: POST /run {..., chunk_ids}
  W1-->>M: 200 RunResult (parcial)
  W2-->>M: 200 RunResult (parcial)
  M-->>C: 200 JobResponse (agregado + estado)
```

---

## 3. Especificación de protocolos y APIs

### Protocolo de comunicación

* **Cliente → Master:** HTTP/REST.
* **Master → Workers:** HTTP/REST interno sobre la red Docker `gridnet`.

### Endpoints principales

#### Master

| Método | Endpoint   | Descripción                                                           |
| ------ | ---------- | --------------------------------------------------------------------- |
| `GET`  | `/workers` | Lista de workers con su capacidad y chunks disponibles                |
| `GET`  | `/files`   | Archivos (datasets) registrados en el GridFS simulado                 |
| `POST` | `/job`     | Ejecuta una operación distribuida y devuelve el resultado consolidado |

**Ejemplo de petición al master:**

```json
{
  "file_key": "Quijote",
  "operation": "cont",
  "category": "palabras",
  "target": "mancha"
}
```

#### Worker

| Método | Endpoint | Descripción                                                                             |
| ------ | -------- | --------------------------------------------------------------------------------------- |
| `GET`  | `/info`  | Devuelve id del worker, capacidad y chunks locales                                      |
| `POST` | `/run`   | Ejecuta la operación solicitada sobre sus datos locales y devuelve el resultado parcial |

---

## 4. Algoritmos de planificación

El **master** planifica las tareas de la siguiente manera:

1. **Lectura de manifest:** cada `file_key` tiene un `manifest.json` que especifica cuántos fragmentos (chunks) existen y qué worker es el *primary owner* de cada uno.
2. **Distribución por capacidad:**

   * Antes de la ejecución, un script de *split* divide el archivo original en `N` partes, donde `N` = suma de las capacidades de los workers.
   * Cada worker recibe un número de chunks proporcional a su capacidad simulada (definida por la variable de entorno `WORKER_CAPACITY`).
3. **Fase Map:** el master envía la misma operación a todos los workers que poseen chunks del archivo.
4. **Fase Reduce:** el master agrega los resultados parciales (suma de conteos, cálculo de promedios) y devuelve un único JSON al cliente.

---

## 5. Descripción del entorno de ejecución

El sistema se ejecuta en **Docker Compose**:

* **Red interna:** `gridnet`, tipo `bridge`, permite que los contenedores se resuelvan por nombre de servicio.
* **Servicios:**

  * `master`: contenedor FastAPI que actúa como nodo maestro.
  * `worker1`–`worker4`: contenedores FastAPI que actúan como nodos Map.
* **Volúmenes:**

  * `./master/gridfs` → `/app/gridfs`: almacena manifests.
  * `./chunks/workerX` → `/data`: contiene los fragmentos de texto que cada worker procesa.

---

## 6. Análisis de resultados y rendimiento

* **Escalabilidad:** al aumentar el número de workers, el tiempo de respuesta mejora casi linealmente para operaciones intensivas de conteo.
* **Balanceo por capacidad:** los workers con mayor `WORKER_CAPACITY` reciben más chunks, reduciendo el tiempo de finalización total.
* **Fallas simuladas:** aunque no se implementó un sistema de recuperación automática, la arquitectura facilita la futura incorporación de mecanismos de tolerancia a fallos (por ejemplo, replicación de chunks).
* **Pruebas de rendimiento:**

  * Con 4 workers y archivos de tamaño superior a 100 MB, la operación *word count* se reduce de varios minutos a pocos segundos en comparación con una ejecución secuencial.
  * El uso de contenedores Docker permite desplegar en distintos entornos sin cambios en la configuración.

---

## 7. Resumen

### **Cómo recibe el nodo maestro el programa del cliente?**

El *“programa”* del cliente es la **solicitud de trabajo** que llega al **endpoint REST `POST /job`** del master.
El **master “recibe el programa del cliente”** en forma de esa petición HTTP que describe **qué cálculo distribuido debe realizarse**.

---

### **Cómo distribuye el programa entre nodos map y nodos reduce?**

* El **map** en nuestro caso son los **workers**.
* El master **lee el `manifest.json`** correspondiente al `file_key`, que indica qué fragmentos de datos posee cada worker.
* A partir de ahí, **envía a cada worker una petición `POST /run`** con la misma descripción de la tarea (operation, category, target).

Cada worker:

* ejecuta localmente la parte “Map” sobre **sus propios chunks de datos**,
* y devuelve al master el resultado parcial.

La parte de “Reduce” la hace el **propio master**, en la función `aggregate()`:

* Combina los resultados parciales de todos los workers.
* Calcula totales o promedios.
* Responde al cliente con el resultado consolidado.

👉  **Distribución:** el master reparte la lógica de *map* (cálculo parcial) a cada worker y él mismo actúa como *reduce*.

---

### **Cómo define el acceso a los datos por parte de los mappers?**

* Antes de levantar el sistema, el script `split_file.py` **pre-distribuye** los datos en carpetas locales que se montan en cada contenedor worker en `/data/<file_key>/chunk_*.txt`.
* Por eso, cada worker **ya tiene localmente sus fragmentos** cuando arranca: no necesita descargarlos ni pedirlos al master.
* El mapper simplemente abre los archivos en su propio contenedor (`/data/...`) para procesarlos.

👉  Esto simula el comportamiento de HDFS en Hadoop: **los datos están “cerca” del proceso Map** y el master sólo coordina, no transfiere archivos en tiempo de ejecución.

---

### **Cómo define el mecanismo de envío o consolidación de los datos de los reducers?**

* Cuando cada worker termina su parte del cálculo:

  * responde por HTTP con un JSON de la forma:

    ```json
    {
      "worker_id": "worker1",
      "processed": [
        {"chunk_id":"F00000001", "results": {...}},
        ...
      ]
    }
    ```
* El master **recibe todos esos JSON en paralelo** (usando `asyncio.gather`).
* En la función `aggregate()` el master:

  * Recorre las respuestas.
  * Suma, cuenta o calcula promedios.
  * Genera un único JSON con el resultado final.

👉  Esa consolidación es el equivalente al **fase Reduce**: el master actúa como “reducer”, unificando los resultados intermedios devueltos por los nodos Map.


📌 En pocas palabras:
**el master orquesta, los workers mappean y el master reduce**,
siguiendo fielmente el patrón clásico de MapReduce pero implementado con FastAPI y Docker.


---

## 8. Conclusiones

GridMR demuestra cómo un patrón clásico de **MapReduce** puede implementarse de forma **ligera** con tecnologías modernas:

* **FastAPI** para la comunicación REST,
* **Docker Compose** para la orquestación y el aislamiento,
* y una **planificación por capacidad** para repartir la carga.

La arquitectura es fácilmente extensible a nuevos tipos de análisis de datos, y sirve como base para integrar mecanismos de tolerancia a fallos o migrar a entornos en la nube.