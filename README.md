# ⛏️ Bituscoin - Módulo 7: Miner CPU (Obrero)

Proyecto desarrollado para la asignatura de DAD.

## 👥 Equipo
* Manuel Calderón Castaño
* Pablo Beltrán Díaz-Obregón

## 🎯 Misión Principal
Resolver el puzzle matemático (Proof of Work).
* Coger transacciones de la Mempool (Módulo 6) y el hash del último bloque (Módulo 3).
* Construir un "Bloque Candidato".
* Bucle infinito variando el `nonce` hasta encontrar el Hash dorado.
* **Interrumpible**: Si llega un bloque de la red, debe parar y reiniciar.
* **Relación**: Cuando tiene éxito, grita “¡EUREKA!” al Módulo 2 (Red) y Módulo 4 (Validador).

## 📋 Guión de Tareas
*Clase afectada: `MinerVerticle.java` y `PoWMiner.java`*

- [X] **1. Aislar el bucle:** Limpiar el Verticle aislando el bucle matemático en una clase worker independiente `PoWMiner.java`.
- [X] **2. Concurrencia segura:** Sustituir la variable boolean `isMining` por un `AtomicBoolean` para garantizar acceso concurrente seguro (Thread-Safe) desde múltiples hilos.
- [X] **3. Salida de emergencia:** Modificar el bucle `while (!hash.startsWith(target))` para incluir una condición de salida de emergencia basada en el `AtomicBoolean`.
- [X] **4. Suscripción a la red:** Suscribirse a `INCOMING_BLOCK`: si un nuevo bloque válido es añadido a la cadena (vía Módulo 4), disparar el `AtomicBoolean` a falso para cancelar el trabajo inútil.
- [X] **5. Recompensa del minero:** Implementar la generación programática de la `CoinbaseTransaction` garantizando que sea la TX con índice 0 del nuevo bloque.
- [X] **6. Datos dinámicos:** Eliminar la recolección de variables estáticas. El minero debe solicitar dinámicamente el `previousHash` y `difficulty` al Módulo 3 antes de arrancar.
- [X] **7. Refresco temporal:** Introducir actualización temporal: dentro del bucle de minado, actualizar el timestamp del Header periódicamente para refrescar el hash a intentar.
- [X] **8. Nonce Overflow:** Si el nonce alcanza `Long.MAX_VALUE`, atraparlo, resetear a 0 y forzar la actualización del timestamp.
- [X] **9. Protección contra fallos:** Aislar la invocación a `vertx.executeBlocking` controlando los errores del callback de manera que el hilo no muera si la red se desincroniza.
- [X] **10. Devolución a la Mempool:** Exigir al Módulo 6 que reintegre las transacciones a la cola si el minado es interrumpido antes de completarse.