package es.us.dad.vertx.validator;

import es.us.dad.vertx.entities.*;
import es.us.dad.vertx.network.BusAddresses;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.json.JsonObject;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Módulo 4: Block Validator — "El Agente de Aduanas"
 *
 * Responsabilidad: Validar bloques entrantes antes de añadirlos a la cadena.
 * Se suscribe a INCOMING_BLOCK, ejecuta 8 controles en orden y,
 * solo si todos pasan, delega la escritura al Módulo 3 (BlockChain).
 *
 * Coordina con el Módulo 5 (TransactionValidator) para validar
 * cada transacción individual dentro del bloque.
 */
public class BlockValidator extends AbstractVerticle {

    // Referencia a la cadena (Módulo 3) - solo para LEER estado, no para validar
    private BlockChain blockchain;

    // Referencia al validador de transacciones (Módulo 5)
    private TransactionValidator transactionValidator;

    /**
     * Bloques huérfanos: válidos en sí mismos, pero cuyo padre aún no existe localmente.
     * Clave: hash del bloque padre que necesitan. Valor: el bloque huérfano.
     */
    private Map<String, Block> orphanBlocks = new HashMap<>();

    public BlockValidator(BlockChain blockchain, TransactionValidator transactionValidator) {
        this.blockchain = blockchain;
        this.transactionValidator = transactionValidator;
    }

    @Override
    public void start() {
        // Nos suscribimos al canal de bloques entrantes (de la red P2P)
        vertx.eventBus().consumer(BusAddresses.INCOMING_BLOCK, msg -> {
            try {
                JsonObject blockJson = (JsonObject) msg.body();
                Block receivedBlock = new Block(blockJson);

                System.out.println("📦 [Validator] Bloque recibido para validación: " + receivedBlock.getHash());

                validateAndProcess(receivedBlock);

            } catch (Exception e) {
                System.err.println("❌ [Validator] Error al parsear bloque entrante: " + e.getMessage());
            }
        });

        System.out.println("🛃 BlockValidator activo y escuchando en " + BusAddresses.INCOMING_BLOCK);
    }

    /**
     * Punto de entrada principal. Ejecuta los 8 pasos de validación en orden.
     * Al primer fallo, aborta y registra un warning. Solo si pasan todos,
     * delega la escritura al Módulo 3.
     */
    public void validateAndProcess(Block block) {
        Block lastBlock = blockchain.getLatestBlock();

        // ── PASO 1: Prueba de Trabajo (PoW) ─────────────────────────────────
        if (!validatePoW(block)) {
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 1 (PoW): " + block.getHash());
            return;
        }

        // ── PASO 2: Continuidad (índice y previousHash) ──────────────────────
        if (lastBlock != null && !validateContinuity(block, lastBlock)) {
            // Puede ser huérfano: padre no encontrado aún
            handlePotentialOrphan(block);
            return;
        }

        // ── PASO 3: Timestamp ────────────────────────────────────────────────
        if (lastBlock != null && !validateTimestamp(block, lastBlock)) {
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 3 (Timestamp): " + block.getHash());
            return;
        }

        // ── PASO 4: Merkle Root ──────────────────────────────────────────────
        if (!validateMerkleRoot(block)) {
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 4 (MerkleRoot): " + block.getHash());
            return;
        }

        // ── PASO 5: Estructura Coinbase ──────────────────────────────────────
        if (!validateCoinbase(block)) {
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 5 (Coinbase): " + block.getHash());
            return;
        }

        // ── PASOS 6-7: Validación de cada transacción (delega en Módulo 5) ───
        if (!validateTransactions(block)) {
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 6-7 (Transacciones): " + block.getHash());
            return;
        }

        // ── PASO 8: TODO CORRECTO → Delegar escritura al Módulo 3 ────────────
        commitBlock(block);
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 1 — Proof of Work
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Recalcula el hash independientemente y verifica que cumple la dificultad.
     * No confiamos en el hash que trae el bloque: lo calculamos nosotros.
     */
    public boolean validatePoW(Block block) {
        // 1. El hash que calculamos nosotros debe coincidir con el que declara el bloque
        String recalculatedHash = block.calculateHash();
        if (!recalculatedHash.equals(block.getHash())) {
            System.err.println("   PoW: Hash declarado no coincide con el recalculado.");
            System.err.println("   Declarado:   " + block.getHash());
            System.err.println("   Recalculado: " + recalculatedHash);
            return false;
        }

        // 2. El hash debe empezar por tantos ceros como exige la dificultad
        int difficulty = block.getHeader().getDifficulty();
        String target = "0".repeat(difficulty);
        if (!block.getHash().startsWith(target)) {
            System.err.println("   PoW: El hash no cumple dificultad " + difficulty);
            return false;
        }

        System.out.println("   ✅ Paso 1 OK — PoW válida (dificultad " + difficulty + ")");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 2 — Continuidad
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Verifica que el bloque encaja matemáticamente con el último de la cadena:
     * - previousHash del nuevo == hash del último bloque
     * - index del nuevo == index del último + 1
     */
    public boolean validateContinuity(Block block, Block lastBlock) {
        long expectedIndex = lastBlock.getHeader().getIndex() + 1;
        long actualIndex   = block.getHeader().getIndex();

        if (actualIndex != expectedIndex) {
            System.err.println("   Continuidad: Índice esperado " + expectedIndex + ", recibido " + actualIndex);
            return false;
        }

        if (!block.getHeader().getPreviousHash().equals(lastBlock.getHash())) {
            System.err.println("   Continuidad: previousHash no coincide con el hash del último bloque.");
            return false;
        }

        System.out.println("   ✅ Paso 2 OK — Continuidad correcta (índice " + actualIndex + ")");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 3 — Timestamp
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * El timestamp del bloque debe:
     * - Ser >= al timestamp del bloque anterior (no puede ir hacia atrás en el tiempo)
     * - No estar más de 2 horas en el futuro (protección contra manipulación)
     */
    public boolean validateTimestamp(Block block, Block lastBlock) {
        long blockTimestamp    = block.getHeader().getTimestamp();
        long previousTimestamp = lastBlock.getHeader().getTimestamp();
        long now               = System.currentTimeMillis();
        long twoHoursMs        = 2L * 60 * 60 * 1000;

        if (blockTimestamp < previousTimestamp) {
            System.err.println("   Timestamp: El bloque va hacia atrás en el tiempo.");
            return false;
        }

        if (blockTimestamp > now + twoHoursMs) {
            System.err.println("   Timestamp: El bloque está más de 2 horas en el futuro.");
            return false;
        }

        System.out.println("   ✅ Paso 3 OK — Timestamp válido");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 4 — Merkle Root
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Recalcula el árbol de Merkle desde las transacciones del Body
     * y lo compara con el merkleRoot declarado en el Header.
     */
    public boolean validateMerkleRoot(Block block) {
        String declaredMerkleRoot    = block.getHeader().getMerkleRoot();
        String recalculatedMerkleRoot = block.getBody().calculateMerkleRoot();

        if (!recalculatedMerkleRoot.equals(declaredMerkleRoot)) {
            System.err.println("   MerkleRoot: No coincide.");
            System.err.println("   Declarado:   " + declaredMerkleRoot);
            System.err.println("   Recalculado: " + recalculatedMerkleRoot);
            return false;
        }

        System.out.println("   ✅ Paso 4 OK — Merkle Root correcto");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 5 — Estructura Coinbase
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Reglas de la Coinbase:
     * 1. La primera transacción del bloque DEBE ser una CoinbaseTransaction.
     * 2. No puede haber ninguna otra CoinbaseTransaction en el resto del bloque.
     */
    public boolean validateCoinbase(Block block) {
        List<Transaction> txs = block.getBody().getTransactions();

        if (txs == null || txs.isEmpty()) {
            System.err.println("   Coinbase: El bloque no tiene transacciones.");
            return false;
        }

        // La primera TX debe ser Coinbase
        if (!(txs.get(0) instanceof CoinbaseTransaction)) {
            System.err.println("   Coinbase: La primera TX no es una CoinbaseTransaction.");
            return false;
        }

        // No puede haber más Coinbase en el resto
        for (int i = 1; i < txs.size(); i++) {
            if (txs.get(i) instanceof CoinbaseTransaction) {
                System.err.println("   Coinbase: Se encontró una CoinbaseTransaction en posición " + i + " (solo puede estar en posición 0).");
                return false;
            }
        }

        System.out.println("   ✅ Paso 5 OK — Estructura Coinbase correcta");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASOS 6-7 — Validación de Transacciones (delega en Módulo 5)
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Itera sobre todas las transacciones NO-coinbase del bloque
     * y delega la validación completa en el TransactionValidator (Módulo 5).
     * Si UNA sola falla, el bloque entero es rechazado.
     */
    private boolean validateTransactions(Block block) {
        List<Transaction> txs = block.getBody().getTransactions();

        // Saltamos la primera (Coinbase, ya validada en Paso 5)
        for (int i = 1; i < txs.size(); i++) {
            Transaction tx = txs.get(i);
            String failReason = transactionValidator.validateForBlock(tx);

            if (failReason != null) {
                System.err.println("   TX[" + i + "] RECHAZADA: " + failReason);
                System.err.println("   TX ID: " + tx.getTransactionId());
                return false; // Política estricta: un fallo = bloque rechazado entero
            }
        }

        System.out.println("   ✅ Pasos 6-7 OK — Todas las transacciones son válidas");
        return true;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 8 — Commit al Módulo 3
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Todos los pasos han pasado. Añadimos el bloque a la cadena
     * y actualizamos el estado de balances en el Módulo 5.
     */
    private void commitBlock(Block block) {
        try {
            blockchain.addBlock(block);

            // Notificamos al Módulo 5 para que actualice los saldos
            transactionValidator.updateState(block);

            System.out.println("✅ [Validator] Bloque #" + block.getHeader().getIndex() + " ACEPTADO y añadido a la cadena.");

            // Publicamos evento para que el Módulo 7 (Minero) cancele su trabajo actual
            vertx.eventBus().publish(BusAddresses.INCOMING_BLOCK, block.toJson());

            // Comprobamos si algún bloque huérfano puede ahora ser procesado
            resolveOrphans(block.getHash());

        } catch (Exception e) {
            System.err.println("❌ [Validator] Error al añadir bloque a la cadena: " + e.getMessage());
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // BLOQUE HUÉRFANO — El padre aún no existe localmente
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Si la continuidad falla porque el padre no existe (no por índice incorrecto),
     * guardamos el bloque como huérfano para procesarlo cuando llegue su padre.
     */
    private void handlePotentialOrphan(Block block) {
        String neededParentHash = block.getHeader().getPreviousHash();

        // Comprobamos si la cadena tiene algún bloque con ese hash
        boolean parentExistsInChain = blockchain.getChain().stream()
                .anyMatch(b -> b.getHash().equals(neededParentHash));

        if (!parentExistsInChain) {
            orphanBlocks.put(neededParentHash, block);
            System.out.println("👻 [Validator] Bloque huérfano guardado. Esperando padre: " + neededParentHash.substring(0, 8) + "...");
        } else {
            // El padre existe pero el índice era incorrecto → rechazo definitivo
            System.err.println("⚠️  [Validator] RECHAZADO en Paso 2 (Continuidad): índice incorrecto.");
        }
    }

    /**
     * Cuando se añade un nuevo bloque, comprobamos si algún huérfano
     * estaba esperando exactamente ese hash como padre.
     */
    private void resolveOrphans(String newBlockHash) {
        Block orphan = orphanBlocks.remove(newBlockHash);
        if (orphan != null) {
            System.out.println("👻 [Validator] Resolviendo bloque huérfano: " + orphan.getHash().substring(0, 8) + "...");
            validateAndProcess(orphan); // Reintentamos la validación completa
        }
    }
}