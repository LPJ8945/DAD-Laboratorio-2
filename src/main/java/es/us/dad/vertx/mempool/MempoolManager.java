package es.us.dad.vertx.mempool;

import es.us.dad.vertx.entities.Transaction;
import es.us.dad.vertx.network.BusAddresses;
import es.us.dad.vertx.validator.TransactionValidator;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;

public class MempoolManager extends AbstractVerticle {

    private static final int BLOCK_SIZE = 3;
    private static final int MAX_MEMPOOL_SIZE = 5000;
    private static final long EXPIRATION_TIME_MS = 24 * 60 * 60 * 1000; // 24 horas

    private final PriorityQueue<Transaction> priorityQueue = new PriorityQueue<>(
            (t1, t2) -> Double.compare(t2.getFee(), t1.getFee())
    );

    private final ConcurrentHashMap<String, Transaction> txMap = new ConcurrentHashMap<>();
    private final Queue<String> insertionOrder = new ConcurrentLinkedQueue<>();

    // Instancia COMPARTIDA de la clase Validador -> Debe ser compartida para que se usen los mismos datos
    private final TransactionValidator validator;

    // Constructor para inyectar el validador compartido con el Módulo 4
    public MempoolManager(TransactionValidator sharedValidator) {
        this.validator = sharedValidator;
    }

    @Override
    public void start() {
        vertx.eventBus().consumer(BusAddresses.INCOMING_TRANSACTION, msg -> processTransaction((JsonObject) msg.body()));
        vertx.eventBus().consumer(BusAddresses.NEW_TRANSACTION, msg -> processTransaction((JsonObject) msg.body()));

        // Endpoint de estado
        vertx.eventBus().consumer("mempool.status", msg -> {
            msg.reply(new JsonObject().put("size", txMap.size()));
        });

        // Purga de transacciones tras bloque minado correctamente
        vertx.eventBus().consumer("mempool.purge", msg -> {
            JsonArray minedTxsJson = (JsonArray) msg.body();
            List<Transaction> minedTxs = new ArrayList<>();
            for (int i = 0; i < minedTxsJson.size(); i++) {
                minedTxs.add(new Transaction(minedTxsJson.getJsonObject(i)));
            }
            purgeConfirmed(minedTxs);
        });

        // =====================================================================
        // Escuchar al minero si cancela el trabajo
        // =====================================================================
        vertx.eventBus().consumer("MEMPOOL_REINTEGRATE", msg -> {
            JsonObject payload = (JsonObject) msg.body();
            JsonArray txArray = payload.getJsonArray("transactions");

            if (txArray != null) {
                for (int i = 0; i < txArray.size(); i++) {
                    Transaction tx = new Transaction(txArray.getJsonObject(i));
                    reintegrateTransaction(tx);
                }
                System.out.println("♻️ [MEMPOOL] Reintegradas " + txArray.size() + " transacciones del minero cancelado. Total: " + txMap.size());
            }
        });

        // Revisión periódica de caducidad
        vertx.setPeriodic(60 * 60 * 1000, id -> evictExpiredTransactions());
    }

    private void processTransaction(JsonObject txJson) {
        Transaction tx = new Transaction(txJson);

        // TODO 7: Validación Síncrona Directa (Sin EventBus)
        // El método devuelve un String si hay error, o null si todo está OK
        String validationError = validator.validateForMempool(tx);

        if (validationError != null) {
            System.err.println("❌ TX rechazada por el validador: " + validationError);
            return;
        }

        // TODO 3: Evitar duplicados O(1)
        if (txMap.containsKey(tx.getTransactionId())) {
            return;
        }

        // TODO 6: Política FIFO si se llena la memoria
        if (txMap.size() >= MAX_MEMPOOL_SIZE) {
            String oldestTxId = insertionOrder.poll();
            if (oldestTxId != null) {
                Transaction removedTx = txMap.remove(oldestTxId);
                if (removedTx != null) {
                    priorityQueue.remove(removedTx);
                    System.out.println("🗑️ TX antigua expulsada por límite de memoria.");
                }
            }
        }

        // Registrar transacción
        txMap.put(tx.getTransactionId(), tx);
        priorityQueue.add(tx);
        insertionOrder.add(tx.getTransactionId());
        System.out.println("📥 TX añadida a Mempool. Total: " + txMap.size());

        // TODO 10: Disparo al Minero si alcanzamos el tamaño de bloque
        if (txMap.size() >= BLOCK_SIZE) {
            JsonObject transacciones = new JsonObject();
            List<Transaction> listTrans = pullTransactions(BLOCK_SIZE);
            transacciones.put("transactions", new JsonArray(listTrans));
            vertx.eventBus().publish("START_MINING", transacciones);
        }
    }

    private synchronized void reintegrateTransaction(Transaction tx) {
        if (!txMap.containsKey(tx.getTransactionId())) {
            txMap.put(tx.getTransactionId(), tx);
            priorityQueue.add(tx);
            insertionOrder.add(tx.getTransactionId());
        }
    }

    private synchronized List<Transaction> pullTransactions(int limit) {
        return priorityQueue.stream()
                .sorted((t1, t2) -> Double.compare(t2.getFee(), t1.getFee()))
                .limit(limit)
                .collect(Collectors.toList());
    }

    private synchronized void purgeConfirmed(List<Transaction> minedTxs) {
        for (Transaction tx : minedTxs) {
            if (txMap.containsKey(tx.getTransactionId())) {
                Transaction txToRemove = txMap.remove(tx.getTransactionId());
                priorityQueue.remove(txToRemove);
                insertionOrder.remove(tx.getTransactionId());
            }
        }
        System.out.println("🧹 Mempool limpiada tras bloque confirmado. Quedan: " + txMap.size());
    }

    private synchronized void evictExpiredTransactions() {
        long currentTime = System.currentTimeMillis();

        txMap.values().removeIf(tx -> {
            boolean expired = (currentTime - tx.getTimestamp()) > EXPIRATION_TIME_MS;
            if (expired) {
                priorityQueue.remove(tx);
                insertionOrder.remove(tx.getTransactionId());
                System.out.println("⏰ TX caducada eliminada: " + tx.getTransactionId());
            }
            return expired;
        });
    }
}