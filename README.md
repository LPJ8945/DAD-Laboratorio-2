# Módulo 6: Mempool (Sala de Espera)

## Descripción
Este módulo implementa la Mempool (Memory Pool) para nuestra red P2P simulada basada en Bitcoin. Actúa como una sala de espera temporal donde las transacciones no confirmadas (TXs) residen hasta que un minero las selecciona para incluirlas en un nuevo bloque. 

Se ha diseñado siguiendo el Principio de Responsabilidad Única (SRP), separando la lógica de la Mempool del proceso de minado (`MinerVerticle`).

## Estructuras de Datos Principales
Para garantizar un rendimiento óptimo bajo alta carga, la Mempool utiliza una combinación de estructuras de datos en memoria:

* **Búsqueda O(1) y Anti-duplicados:** Se utiliza un `ConcurrentHashMap` para indexar las transacciones por su ID. Esto permite rechazar transacciones duplicadas de forma instantánea sin iterar listas.
* **Cola de Prioridad (PriorityQueue):** Ordena las transacciones pendientes basándose en la comisión (Fee). Los mineros siempre extraerán primero las transacciones más rentables.
* **Política de Expulsión (FIFO):** Mediante una `ConcurrentLinkedQueue`, registramos el orden cronológico de llegada. Si la Mempool alcanza su límite máximo de capacidad, se expulsan las transacciones más antiguas.

## Arquitectura de Eventos (EventBus Vert.x)
El módulo se comunica de forma asíncrona con el resto del sistema a través del `EventBus`.

### Escucha (Consumers)
* `INCOMING_TRANSACTION` / `NEW_TRANSACTION`: Recibe nuevas transacciones, valida su firma, comprueba duplicados y las encola.
* `mempool.pull`: Recibe peticiones de los mineros indicando un límite (ej. 3 TXs) y devuelve las transacciones con mayor prioridad sin borrarlas.
* `mempool.purge`: Recibe una lista de transacciones que acaban de ser confirmadas en un bloque minado y las elimina definitivamente de la memoria.
* `mempool.status`: Devuelve el tamaño actual de la Mempool en formato JSON.

### Emite (Publishers)
* `START_MINING`: Dispara un evento dirigido al Módulo 7 (Minero) cuando el tamaño de la Mempool alcanza el `BLOCK_SIZE` pactado, indicando que hay suficiente trabajo para intentar minar un bloque.

## Características adicionales implementadas
* **Límite de memoria:** Capacidad máxima definida (5000 TXs) para evitar desbordamientos de memoria (Out Of Memory).
* **Caducidad (TTL):** Tarea programada (Timer) que revisa periódicamente la cola y purga las transacciones que lleven esperando demasiado tiempo (ej. 24 horas) sin ser incluidas en un bloque.
* **Seguridad (Idempotencia):** La Mempool es resistente a retransmisiones masivas de la misma transacción.

## Autores
* José Miguel Domínguez Puntas
* Jesús Ricardo Conejo Benítez
