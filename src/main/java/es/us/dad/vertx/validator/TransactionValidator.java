package es.us.dad.vertx.validator;

import es.us.dad.vertx.entities.Block;
import es.us.dad.vertx.entities.CoinbaseTransaction;
import es.us.dad.vertx.entities.Transaction;
import es.us.dad.vertx.utils.SecurityUtils;
import es.us.dad.vertx.utils.SecurityUtils;
import java.security.PublicKey;
import java.util.Base64;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Módulo 5: Transaction Validator — "El Notario"
 *
 * Responsabilidad: Validar transacciones individuales tanto para bloques
 * entrantes (validateForBlock) como para la Mempool (validateForMempool).
 *
 * Mantiene en memoria el estado de saldos confirmados y los nonces
 * usados (anti-replay). No accede a disco directamente.
 *
 * Es llamado por el Módulo 4 (BlockValidator) para auditar cada TX
 * de un bloque. Si una sola falla, el bloque entero es rechazado.
 */
public class TransactionValidator {

    // ── ESTADO DE SALDOS CONFIRMADOS ────────────────────────────────────────
    // Mapea dirección (clave pública) → saldo confirmado en la cadena
    // Se actualiza SOLO cuando un bloque es aceptado definitivamente (updateState)
    private Map<String, Long> confirmedBalances = new HashMap<>();

    // ── SALDOS PENDIENTES (MEMPOOL) ──────────────────────────────────────────
    // Saldos que tienen en cuenta las TX en cola pero aún no confirmadas
    // Se resetea parcialmente cuando se confirma un bloque
    private Map<String, Long> pendingBalances = new HashMap<>();

    // ── ANTI-REPLAY: Nonces / TXIDs usados ──────────────────────────────────
    // Guardamos los IDs de transacciones ya confirmadas para evitar doble gasto
    private Set<String> usedTransactionIds = new HashSet<>();

    // ── IDs EN MEMPOOL (pendientes) ──────────────────────────────────────────
    private Set<String> mempoolTransactionIds = new HashSet<>();


    // ═══════════════════════════════════════════════════════════════════════════
    // API PÚBLICA — Llamada por el Módulo 4
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Validación completa para bloques entrantes.
     * Ejecuta todos los controles en orden.
     *
     * @return null si la TX es válida, o String con el motivo de rechazo.
     */
    public String validateForBlock(Transaction tx) {

        // 1. Formato básico
        String formatError = validateFormat(tx);
        if (formatError != null) return "Formato: " + formatError;

        // 2. Integridad del ID (el hash coincide con los datos)
        String idError = validateId(tx);
        if (idError != null) return "ID: " + idError;

        // 3. Anti-replay (¿ya hemos visto este ID?)
        if (usedTransactionIds.contains(tx.getTransactionId())) {
            return "Anti-replay: transacción ya confirmada anteriormente (ID duplicado)";
        }

        // 4. Autenticidad de la firma ECDSA
        String authError = validateAuthenticity(tx);
        if (authError != null) return "Firma: " + authError;

        // 5. Fondos suficientes (estado confirmado)
        String fundsError = checkFunds(tx, confirmedBalances);
        if (fundsError != null) return "Fondos: " + fundsError;

        return null; // null = válida
    }

    /**
     * Validación para la Mempool: usa saldos pendientes en lugar de confirmados.
     * Más estricta en el sentido de que descuenta lo que ya está en cola.
     *
     * @return null si la TX puede entrar a la Mempool, String con el motivo si no.
     */
    public String validateForMempool(Transaction tx) {

        // Mismos pasos que para bloque...
        String formatError = validateFormat(tx);
        if (formatError != null) return "Formato: " + formatError;

        String idError = validateId(tx);
        if (idError != null) return "ID: " + idError;

        // Anti-replay: ni confirmadas ni ya en mempool
        if (usedTransactionIds.contains(tx.getTransactionId())) {
            return "Anti-replay: TX ya confirmada en la cadena";
        }
        if (mempoolTransactionIds.contains(tx.getTransactionId())) {
            return "Duplicado: TX ya está en la Mempool";
        }

        String authError = validateAuthenticity(tx);
        if (authError != null) return "Firma: " + authError;

        // Usa saldos PENDIENTES (confirmados - lo que ya está en cola)
        String fundsError = checkFunds(tx, pendingBalances);
        if (fundsError != null) return "Fondos pendientes: " + fundsError;

        // Si pasa, registramos en mempool y descontamos del balance pendiente
        mempoolTransactionIds.add(tx.getTransactionId());
        pendingBalances.merge(tx.getSender(), -tx.getAmount(), Long::sum);

        return null;
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 1 — Validación de Formato
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Reglas de formato básicas que no requieren criptografía:
     * - amount > 0
     * - sender != receiver
     * - campos obligatorios no nulos
     */
    public String validateFormat(Transaction tx) {
        if (tx.getSender() == null || tx.getSender().isBlank()) {
            return "sender es nulo o vacío";
        }
        if (tx.getReceiver() == null || tx.getReceiver().isBlank()) {
            return "receiver es nulo o vacío";
        }
        if (tx.getAmount() <= 0) {
            return "amount debe ser > 0 (recibido: " + tx.getAmount() + ")";
        }
        if (tx.getSender().equals(tx.getReceiver())) {
            return "sender y receiver no pueden ser la misma dirección";
        }
        if (tx.getTransactionId() == null || tx.getTransactionId().isBlank()) {
            return "transactionId es nulo o vacío";
        }
        return null;
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 2 — Validación del ID (Integridad del hash)
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Recalcula el hash SHA-256 de los datos originales de la TX
     * y lo compara con el transactionId declarado.
     * Detecta modificaciones en los campos después de firmar.
     */
    public String validateId(Transaction tx) {
        String recalculated = tx.calculateHash();
        if (!recalculated.equals(tx.getTransactionId())) {
            return "El transactionId no coincide con el hash recalculado. "
                    + "Declarado: " + tx.getTransactionId().substring(0, 8)
                    + " / Calculado: " + recalculated.substring(0, 8);
        }
        return null;
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 3 — Validación de Autenticidad (Firma ECDSA)
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Caja negra de verificación ECDSA.
     * Ningún otro módulo accede a las claves directamente: toda verificación
     * pasa por aquí.
     *
     * La clave pública del emisor ES su dirección (getAddress() devuelve la pubKey en Base64).
     */
    public String validateAuthenticity(Transaction tx) {
        // Las CoinbaseTransactions no se verifican por ECDSA
        if (tx.getSender().equals("COINBASE_SYSTEM")) {
            return null; // válida por definición
        }

        if (tx.getSignature() == null || tx.getSignature().isEmpty()) {
            return "La transacción no tiene firma";
        }

        try {
            // Usamos SecurityUtils.decodePublicKey() que ya sabe reconstruir
            // la PublicKey desde el String Base64 del sender
            PublicKey pubKey = SecurityUtils.decodePublicKey(tx.getSender());
            byte[] sigBytes = Base64.getDecoder().decode(tx.getSignature());

            boolean valid = SecurityUtils.verifyECDSASig(pubKey, tx.getTransactionId(), sigBytes);

            if (!valid) {
                return "La firma ECDSA no es válida para esta transacción";
            }
            return null; // OK

        } catch (Exception e) {
            return "Error en verificación ECDSA: " + e.getMessage();
        }
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // PASO 4 — Verificación de Fondos
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Comprueba que el emisor tiene saldo >= amount en el estado dado.
     * Se usa tanto con confirmedBalances (bloques) como pendingBalances (mempool).
     */
    public String checkFunds(Transaction tx, Map<String, Long> balances) {
        // Las CoinbaseTransaction no necesitan fondos previos (las crea el sistema)
        if (tx instanceof CoinbaseTransaction) {
            return null;
        }

        long senderBalance = balances.getOrDefault(tx.getSender(), 0L);

        if (senderBalance < tx.getAmount()) {
            return "Saldo insuficiente. Tiene: " + senderBalance + ", necesita: " + tx.getAmount();
        }

        return null;
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // ACTUALIZACIÓN DE ESTADO — Llamada por el Módulo 4 al confirmar un bloque
    // ═══════════════════════════════════════════════════════════════════════════

    /**
     * Una vez que el Módulo 4 acepta un bloque definitivamente,
     * actualizamos los saldos confirmados y marcamos los IDs como usados.
     *
     * Llamar SIEMPRE después de blockchain.addBlock() con éxito.
     */
    public void updateState(Block block) {
        List<Transaction> txs = block.getBody().getTransactions();

        for (Transaction tx : txs) {
            // Descontamos del sender (excepto Coinbase, que no tiene sender real)
            if (!(tx instanceof CoinbaseTransaction)) {
                confirmedBalances.merge(tx.getSender(), -tx.getAmount(), Long::sum);
                pendingBalances.merge(tx.getSender(), tx.getAmount(), Long::sum); // revertimos el descuento pendiente
            }

            // Sumamos al receiver
            confirmedBalances.merge(tx.getReceiver(), tx.getAmount(), Long::sum);
            pendingBalances.merge(tx.getReceiver(), tx.getAmount(), Long::sum);

            // Registramos el ID como ya usado (anti-replay)
            usedTransactionIds.add(tx.getTransactionId());

            // Lo quitamos de la mempool pendiente si estaba ahí
            mempoolTransactionIds.remove(tx.getTransactionId());
        }

        System.out.println("💰 [TransactionValidator] Estado actualizado tras bloque #"
                + block.getHeader().getIndex()
                + " (" + txs.size() + " TXs procesadas)");
    }


    // ═══════════════════════════════════════════════════════════════════════════
    // HELPERS — Consulta de estado
    // ═══════════════════════════════════════════════════════════════════════════

    public long getConfirmedBalance(String address) {
        return confirmedBalances.getOrDefault(address, 0L);
    }

    public long getPendingBalance(String address) {
        return pendingBalances.getOrDefault(address, 0L);
    }
}