
# Informe técnico – GridMR

**Curso:** ST0263 / SI3007 – 2025-2  
**Proyecto:** GridMR – Sistema MapReduce en Grid Computing  
**Autores:** _John Jairo Montoya Moreno, John Jairo Montoya Moreno,Orleis Quiceno Velasquez_  

---

## Tabla de contenidos
- [0. Resumen ejecutivo](#0-resumen-ejecutivo)
- [1. Definición del servicio](#1-definición-del-servicio)
- [2. Arquitectura del sistema](#2-arquitectura-del-sistema)
- [3. Protocolos de comunicación](#3-protocolos-de-comunicación)
- [4. Planificación y asignación de tareas](#4-planificación-y-asignación-de-tareas)
- [5. Gestión de datos en GridMR](#5-gestión-de-datos-en-gridmr)
- [6. Infraestructura y despliegue](#6-infraestructura-y-despliegue)
- [7. Programa MapReduce del cliente (diseño)](#7-programa-mapreduce-del-cliente-diseño)
- [8. Metodología experimental y análisis de resultados](#8-metodología-experimental-y-análisis-de-resultados)
- [9. Riesgos, fallos y mitigaciones](#9-riesgos-fallos-y-mitigaciones)
- [10. Cumplimiento con requisitos y criterios de evaluación](#10-cumplimiento-con-requisitos-y-criterios-de-evaluación)
- [11. Trabajo futuro](#11-trabajo-futuro)
- [12. Referencias](#12-referencias)
- [13. Justificación de tecnologías y protocolos](#13-justificación-de-tecnologías-y-protocolos)
- [Apéndices](#apéndices)

---

## 0. Resumen ejecutivo
GridMR es un sistema distribuido **Maestro–Workers** que implementa el paradigma **MapReduce** para procesar datos textuales en paralelo sobre una red de nodos dockerizados que se comunican vía HTTP. El **Maestro** coordina la planificación y agregación (reduce centralizado en esta versión), mientras que los **Workers** ejecutan cómputo local (*map*) sobre fragmentos (*chunks*) de archivos. La versión actual se centra en cómputo de conteos y promedios simples (palabras, vocales, letras) y sienta las bases para extenderse a programas MapReduce genéricos enviados por un cliente externo.

**Contribuciones clave:** (i) diseño y prototipo Maestro–Workers; (ii) especificación de APIs; (iii) pipeline de partición y asignación; (iv) guía de despliegue multi-host; (v) plan experimental con métricas de rendimiento; (vi) justificación de decisiones de arquitectura y trade-offs.

---

## 1. Definición del servicio
**Problema:** ejecutar tareas de análisis de texto a gran escala de forma paralela y distribuida, maximizando throughput y escalabilidad en una malla de nodos heterogéneos.  
**Objetivo general:** permitir que un cliente solicite trabajos de cómputo intensivo sobre archivos grandes, recibiendo resultados agregados de manera confiable.  
**Alcance (v1):**
- Operaciones soportadas: `cont` y `prom` sobre categorías `palabras`, `vocales`, `letras`.
- Datos de entrada: archivos `.txt` particionados en *chunks*.
- Interfaz: REST (Swagger en `/docs`).
- Entorno: Docker Compose local y multi-host (Internet) con 1 Maestro y N Workers.

**Requerimientos funcionales (RF):**
- RF1. Registrar workers y su capacidad.
- RF2. Aceptar **jobs** desde el cliente y orquestar ejecución distribuida.
- RF3. Leer *chunks* locales por worker y procesarlos.
- RF4. Agregar resultados y responder al cliente con estado y advertencias.

**Requerimientos no funcionales (RNF):**
- RNF1. Escalabilidad horizontal aumentando número de workers.
- RNF2. Tolerancia parcial a fallos (reintentos/omisión controlada). 
- RNF3. Observabilidad básica (logs, conteo de workers respondientes y ausentes).
- RNF4. Despliegue reproducible con contenedores.

**Casos de uso ejemplo:** wordcount, conteo de vocales, promedio de palabras por línea.  
**No cubierto (mejora):** programa MR genérico enviado por cliente; reducers dedicados y *shuffle*.

---

## 2. Arquitectura del sistema

### 2.0 Diagrama arquitectónico (alto nivel)
> Compatible con GitHub (Mermaid). También puedes subir la imagen `gridmr_arquitectura.png`.

```mermaid
graph TD
  %% Nodos principales
  C[Cliente REST\n(cURL / Postman / App)]
  subgraph MZ[Maestro]
    M[FastAPI Maestro\n:8000]
    MF[(Manifests\nmaster/gridfs/manifests)]
  end

  subgraph WK[Cluster de Workers]
    direction TB
    subgraph W1Z[Worker1]
      W1[FastAPI Worker1\n:8001]
      D1[/Volumen /data\n./chunks/worker1/]
    end
    subgraph W2Z[Worker2]
      W2[FastAPI Worker2\n:8002]
      D2[/Volumen /data\n./chunks/worker2/]
    end
    subgraph W3Z[Worker3]
      W3[FastAPI Worker3\n:8003]
      D3[/Volumen /data\n./chunks/worker3/]
    end
    subgraph W4Z[Worker4]
      W4[FastAPI Worker4\n:8004]
      D4[/Volumen /data\n./chunks/worker4/]
    end
  end

  subgraph ST[Preparación de datos]
    B[(books/*.txt)]
    SP[split_pile.py\n(particionado)]
  end

  %% Flujos de control (HTTP JSON)
  C -->|POST /job\nGET /files\nGET /workers| M
  M -->|GET /info| W1
  M -->|GET /info| W2
  M -->|GET /info| W3
  M -->|GET /info| W4
  M -->|POST /run| W1
  M -->|POST /run| W2
  M -->|POST /run| W3
  M -->|POST /run| W4

  %% Flujos de datos (archivos / volúmenes)
  B --> SP
  SP -->|genera chunks| D1
  SP -->|genera chunks| D2
  SP -->|genera chunks| D3
  SP -->|genera chunks| D4
  SP -->|genera manifest| MF
  MF -.lectura/.-> M

  %% Montajes
  D1 --- W1
  D2 --- W2
  D3 --- W3
  D4 --- W4
```

**Vista de componentes (flujo general)**
```mermaid
flowchart LR
  C[Cliente REST] -->|POST /job| M[Maestro]
  M -->|GET /info, POST /run| W1[Worker 1]
  M -->|GET /info, POST /run| W2[Worker 2]
  M -->|Respuesta agregada| C
```

**Despliegue multi-host (Internet)**
```mermaid
graph TB
  subgraph Host_A [VM A]
    M[Maestro:8000]
  end
  subgraph Host_B [VM B]
    W1[Worker1:8001]
  end
  subgraph Host_C [VM C]
    W2[Worker2:8002]
  end
  Internet((Internet))
  C[(Cliente)]
  C <--> Internet <--> M
  M <--> W1
  M <--> W2
```

**Secuencia de un job**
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

## 3. Protocolos de comunicación
- **Cliente ⇄ Maestro:** REST JSON. Endpoints principales: `GET /files`, `GET /workers`, `POST /job`.
- **Maestro ⇄ Workers:** REST JSON. Endpoints: `GET /info`, `POST /run`.
- **Workers ⇄ Workers:** no requerido en v1 (se evalúa para *shuffle*).  
**Errores y timeouts:** el Maestro aplica timeouts y agrega `warnings` si algún worker no responde.  
**CORS/Seguridad:** habilitar CORS si el Maestro es público; API key opcional (`x-api-key`).

---

## 4. Planificación y asignación de tareas

### 4.1 Modelo de capacidad
Cada worker declara `capacity` (entero ≥1). El Maestro usa esta pista para repartir *chunks* y balancear carga.

### 4.2 Algoritmo de scheduling (pseudocódigo)
```text
INPUT: file_key, op, category, target?, manifest, workers[]
OUTPUT: AggregatedResult

1  alive := ping_all(workers)               # GET /info con timeout corto
2  P := plan(manifest, alive, by=capacity)  # asignación chunks→workers
3  R := {}                                  # resultados parciales
4  for each (w, chunks) in P parallel do
5      try
6          r := POST w/run {file_key, op, category, target, chunk_ids=chunks}
7          R[w] := r
8      catch Timeout or 5xx
9          requeue(chunks) to backup worker(s)
10 end
11 A := aggregate(R)                         # suma/avg según op/category
12 return JobResponse{status, result=A, warnings}
```

**Estrategias:** reintentos a otro nodo; *stragglers* → ejecución especulativa en nodo secundario.

### 4.3 Agregación (reduce central)
- `cont`: sumatoria de conteos por *chunk*.
- `prom`: promedio ponderado (evitar sesgos por tamaño).

---

## 5. Gestión de datos en GridMR

### 5.1 Partición y manifests
`split_pile.py` divide archivos en `chunk_XXX.txt` y genera `*.manifest.json` que mapean *chunk_id → worker primario*.

### 5.2 Modos de acceso a datos (diseño)
- **Map‑modo1:** el worker **recibe** el *chunk* (upload/HTTP).
- **Map‑modo2 (actual):** el worker **lee localmente** `/data` (volumen montado). 
- **Reduce‑modo1:** el worker **envía** resultado al Maestro/objeto remoto.
- **Reduce‑modo2 (propuesto):** Maestro/Reducers **persisten** en almacenamiento compartido (S3/NFS/GridFS).

### 5.3 Formato de resultados
- Respuesta JSON inmediata (v1) y, opcionalmente, persistencia en `/results/<job_id>/...` o bucket externo.

---

## 6. Infraestructura y despliegue

**¿En qué se despliega?**  
Contenedores **Docker**. Para laboratorio: **Docker Compose** en un **solo host**. Para Internet/multi‑host (p. ej., **AWS Academy**): **2+ VMs** con Docker; una para el **Maestro** y una o más para los **Workers**.

### 6.1 Topologías soportadas
- **Local (single‑host, Docker Compose):** Maestro+Workers en la misma máquina; puertos 8000 (Maestro) y 8001..N (Workers); volúmenes `./chunks/workerX → /data`.
- **Multi‑host (Internet):** 1 VM Maestro (8000 público) + N VMs Workers (8001..). El Maestro usa **HTTP** a las URLs públicas de cada Worker.

### 6.2 Requisitos de VMs
Ubuntu 22.04+, vCPU ≥2, RAM ≥2–4 GB, disco ≥20 GB; Docker Engine + Compose v2; puertos abiertos: Maestro 8000/TCP, Workers 800i/TCP, opcional 80/443 para proxy TLS.

### 6.3 Variables y red
`WORKERS` (Maestro) con URLs externas de workers; `WORKER_ID`, `WORKER_CAPACITY`, `WORKER_PORT` (Workers). CORS si hay cliente web.

### 6.4 Despliegue (resumen)
**Local:** generar *chunks* → `docker compose up -d` → probar `/workers`.  
**Multi-host:** levantar workers en VMs (con `/data` y puertos), copiar *chunks*, levantar Maestro con `WORKERS=http://IP_W1:8001,...`, probar `GET /workers` y `POST /job`.

### 6.5 Seguridad y operación
Healthchecks y `restart`; proxy TLS (Caddy/Traefik/Nginx) opcional; logs a stdout, métricas si se requieren benchmarks; backups de manifests/resultados.

---

## 7. Programa MapReduce del cliente (diseño)
**Job package**: `job_id`, `map()`, `reduce()`, `split_size`, `n_reducers`, `input_uri`, `deps`.  
**Endpoint propuesto:** `POST /job-package` para subir y distribuir a nodos.  
**Seguridad:** validación del paquete, límites de recursos, sandbox (contenedores).

---

## 8. Metodología experimental y análisis de resultados

### 8.1 Métricas
**Makespan T**, **speedup S = T₁/Tₙ**, **eficiencia E = S/n**, **throughput** (MB/s), **fallos/reintentos**.

### 8.2 Diseño de experimentos
Dataset: `Quijote.txt` y `Odisea.txt` (o ≥100MB); `n ∈ {1,2,4,8}` workers; `split_size ∈ {0.5, 1, 2} MB`; 3 repeticiones por punto.

### 8.3 Tablas y figuras (plantillas)
**Tabla – Tiempos (s)**

| Workers | split_size | T_total | T_map | T_reduce | reintentos |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 MB | 120 | 118 | 2 | 0 |
| 2 | 1 MB | 70 | 68 | 2 | 0 |

**Figuras**: Speedup (S vs. n), Eficiencia (E vs. n), Throughput (MB/s vs. n y split_size).

### 8.4 Análisis esperado
Speedup cercano a lineal con *chunks* balanceados; eficiencia decrece con n por coordinación; *split_size* óptimo equilibra overhead vs. balanceo y stragglers.

---

## 9. Riesgos, fallos y mitigaciones
Fallo de worker → reintentos/rehacer asignación; **stragglers** → duplicación especulativa; datos corruptos → validación tamaño/hash por *chunk*; exposición pública → CORS restringido, API key, HTTPS.

---

## 10. Cumplimiento con requisitos y criterios de evaluación
Diseño arquitectónico (diagramas), implementación MapReduce (map en Workers, reduce central), planificación por capacidad y reintentos, protocolos REST, metodología de resultados, guía Docker local/multi‑host, informe y documentación.

---

## 11. Trabajo futuro
gRPC para menor latencia/streaming; reducers dedicados y *shuffle*; persistencia de resultados en S3/MinIO y catálogo; scheduler con prioridades/SLA; métricas Prometheus y dashboard; pruebas con `pytest`.

---

## 12. Referencias
- Dean & Ghemawat, “MapReduce: Simplified Data Processing on Large Clusters”.
- Zaharia et al., “Spark: Cluster Computing with Working Sets”.
- Documentación oficial Hadoop/Spark.

---

## 13. Justificación de tecnologías y protocolos

### Lenguaje: Python ≥ 3.11
Velocidad de desarrollo, ecosistema para texto, `asyncio`. Alternativas: Go/Java/Node. Migrar si CPU-bound fuerte o SLA de latencia estricto.

### Framework web: FastAPI + Uvicorn
Tipado/Pydantic, OpenAPI/Swagger automático, asincronía. Alternativas: Flask/Django/gRPC. Migrar a gRPC con alto QPS/streaming.

### Protocolo: REST/HTTP + JSON
Ubicuo, fácil de probar, multi-lenguaje. Alternativas: gRPC/Protobuf, WebSockets, AMQP/Kafka. Migrar con QPS alto o pipeline desacoplado.

### Cliente HTTP: httpx (async)
Concurrencia, timeouts y pooling. Alternativa: `requests` (bloqueante).

### Contenerización: Docker + Compose
Reproducible, simple para laboratorio. Alternativas: Kubernetes/Nomad (cuando se requiera HA/autoscaling).

### Datos: Volúmenes locales + Manifests JSON
Simplicidad y localidad. Alternativas: S3/MinIO, GridFS real, NFS/CEPH, cuando se requiera multi‑región y persistencia externa.

### Observabilidad y salud
Healthchecks + logs; migrar a Prometheus/Otel para benchmarks y SLOs.

### Documentación: Mermaid + OpenAPI
Integración con Markdown y `/docs` automático.

**Tabla resumen**

| Componente | Elección | Por qué | Alternativas | Señal de migración |
|---|---|---|---|---|
| Lenguaje | Python 3.11 | Velocidad, ecosistema texto, asyncio | Go/Java/Node | CPU-bound fuerte |
| Web/API | FastAPI+Uvicorn | OpenAPI, tipos, async | Flask/Django/gRPC | SLA estricto, streaming |
| Protocolo | REST+JSON | Ubicuo, simple | gRPC/WebSockets/AMQP | Alto QPS, back-pressure |
| Cliente HTTP | httpx (async) | Concurrencia/timeouts | requests | gRPC necesario |
| Orquestación | Docker Compose | Sencillez | Kubernetes/Nomad | Autoscaling, HA |
| Datos | Volúmenes+JSON | Localidad, simple | S3/MinIO/GridFS | Persistencia externa |
| Observabilidad | Health+logs | Bajo costo | Prometheus/Otel | Benchmarks, SLOs |

---

## Apéndices

### A. Algoritmos (pseudocódigo)

**A1. Normalización y tokenización**
```text
normalize(text): lowercase(remove_diacritics(text))
tokens_palabras(line): regex_split(normalize(line), /[^a-zñáéíóúü]+/)
```

**A2. Map (conteo de palabras)**
```text
for each line in chunk:
  for each w in tokens_palabras(line):
    emit("wcount", 1)
```

**A3. Reduce (conteo de palabras, centralizado)**
```text
input: parciales {count_total}
return sum(count_total)
```

**A4. Scheduling con reintentos**
```text
queue := priority_queue(by=remaining_capacity)
for chunk in manifest:
  push(queue, best_worker_for(chunk))

while queue not empty:
  (w, chunk) := pop(queue)
  try run_async(w, chunk)
  on_timeout_or_error:
    w.penalize()
    push(queue, (backup_worker, chunk))
```

### B. Endpoints (resumen)
- Maestro: `GET /workers`, `GET /files`, `POST /job`.
- Workers: `GET /info`, `POST /run`.

### C. Plantillas
- Checklist de despliegue multi‑host.
- Tabla de resultados.
- Guía de video demo (10–15 min).
