package es.us.dad.vertx.entities;

import javax.net.ssl.KeyManager;

public class TransactionBuilder {


    //Apartado 1


    private String sender;
    private String receiver;
    private long amount;
    private long fee;
    private KeyManager keyManager;
    private long totalInput;

    // 2. Métodos del Builder (Devuelven 'this' para permitir el encadenamiento(Devolvemos el propio builder))
    
    public TransactionBuilder from(String sender) {
        this.sender = sender;
        return this; 
    }

    public TransactionBuilder to(String receiver) {
        this.receiver = receiver;
        return this;
    }

    public TransactionBuilder amount(long amount) {
        this.amount = amount;
        return this;
    }

    //Apartado 5

    public TransactionBuilder fee(long fee) {
        this.fee = fee;
        return this;
    }

   
    public TransactionBuilder signWith(KeyManager keyManager) {
        this.keyManager = keyManager;
        return this;
    }

    //Apartado 6 -> método para que el usuario pueda meter dinero:
    public TransactionBuilder payWith(long totalInput) {
        this.totalInput = totalInput;
        return this;
    }
    // 3. Método final que instancia el objeto

    //Apartado5: El Builder debe comprobar estáticamente que la cantidad no es negativa o nula.
    //Apartado6

    public Transaction build() {

        //Aparatado5: Validacion 
        if (this.amount <= 0) {
         throw new IllegalArgumentException("La cantidad debe ser mayor que cero.");
        }

        // Apartado 6: el Builder debe autogenerar una salida de 8 de vuelta al  emisor
        long calculatedChange = this.totalInput - this.amount - this.fee;

        if (calculatedChange < 0) {
            throw new IllegalArgumentException("Fondos insuficientes para realizar la transacción.");
        }

        return new Transaction(this.sender, this.receiver, this.amount, this.fee, calculatedChange, this.keyManager);
    }

}