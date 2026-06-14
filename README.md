# Módulo 3 – Blockchain Storage (Nodo Bibliotecario)

## Descripción

Este módulo implementa el componente de **almacenamiento de la blockchain** dentro del sistema.
El nodo desarrollado actúa como un **Nodo Bibliotecario**, cuya función principal es **gestionar, almacenar y proporcionar acceso a los bloques de la cadena**.

La lógica se centra en la **persistencia de la blockchain**, permitiendo que el nodo conserve el estado de la cadena incluso después de reiniciarse.

La clase principal afectada en este módulo es:

```
BlockChain.java
```

---

# Objetivos del módulo

## 1. Aislar la clase `BlockChain`

La clase `BlockChain` se refactoriza para que **deje de contener lógica de validación de minería**, como:

* validación de **Proof of Work**
* verificación de **hashes al añadir bloques**

Su responsabilidad pasa a ser **exclusivamente la gestión y almacenamiento de bloques**.

---

## 2. Integrar el FileSystem de Vert.x

Se integra el sistema de archivos de **Vert.x** para almacenar el estado de la blockchain en disco.

Se define una ruta estática para el almacenamiento:

```
data/blockchain.json
```

Las operaciones de entrada/salida deben utilizar **la API asíncrona de Vert.x**, por ejemplo:

```
vertx.fileSystem().writeFile(...)
```

Esto evita bloquear el **EventLoop** del nodo, algo fundamental en aplicaciones basadas en Vert.x.

No deben utilizarse las clases síncronas tradicionales de Java como:

```
java.io.File
```

---

## 3. Persistencia de bloques al añadirlos

El método `addBlock()` se modifica para que:

1. Añada el bloque a la estructura en memoria.
2. Serialice el bloque.
3. Realice un **append seguro al archivo en disco**.

De esta forma, la blockchain queda almacenada de forma persistente.

---

## 4. Carga de la blockchain al iniciar el nodo

Se implementa el método:

```
loadChainFromDisk()
```

Este método se ejecuta en el **constructor de ****`BlockChain`** y permite reconstruir la lista de bloques (`List<Block>`) en memoria si el nodo ha sido reiniciado.

---

## 5. Gestión del bloque Génesis

El método `createGenesisBlock()` se refactoriza para ejecutarse **solo si el archivo de blockchain no existe o está vacío**.

Esto evita que el bloque génesis se cree múltiples veces.

---

## 6. Uso de índices para búsquedas eficientes

Se sustituyen las búsquedas secuenciales por **estructuras indexadas**.

Se mantiene en memoria un:

```
HashMap<String, Block>
```

Este índice permite realizar búsquedas por **hash en tiempo O(1)**.

---

## 7. Búsqueda de bloques por índice

Se implementa el método:

```
getBlockByIndex(long index)
```

Este método permitirá en módulos posteriores realizar **sincronización entre nodos**.

---

## 8. Validación de integridad al cargar desde disco

Durante la carga de bloques desde el archivo, se realiza una **verificación de integridad**.

Si algún bloque tiene un **hash corrupto o inconsistente**, el nodo **detiene su arranque** para evitar operar con una blockchain inválida.

---

## 9. Obtención de subcadenas de bloques

Se implementa el método:

```
getBlocksFromIndex(long startIndex)
```

Este método devuelve una **sublista de bloques** a partir de un índice determinado.

Esta funcionalidad permitirá responder a **peticiones de sincronización de nodos atrasados** en módulos posteriores.

---

# Autores

* INGRID EVANGELISTA ORTA
* ÁLVARO GONZÁLEZ LIMÓN
