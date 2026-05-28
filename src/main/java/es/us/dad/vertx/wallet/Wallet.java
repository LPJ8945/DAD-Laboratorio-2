package es.us.dad.vertx.wallet;

import es.us.dad.vertx.entities.SHA256;
import es.us.dad.vertx.entities.Transaction;
import es.us.dad.vertx.utils.KeyManager;
import es.us.dad.vertx.utils.SecurityUtils;

import java.security.*;
import java.util.Arrays;
import java.util.Base64;
import java.io.FileOutputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.math.BigInteger;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECPrivateKeySpec;
import java.security.spec.ECParameterSpec;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.spec.KeySpec;

public class Wallet {

    private final KeyManager keyManager;
    private PrivateKey privateKey;
    private PublicKey publicKey;

    public Wallet() {

        this.keyManager = new KeyManager();

        java.io.File file = new java.io.File("wallet.dat");

        if (file.exists()) {
            // Cargar claves desde disco
            loadEncryptedWallet("wallet.dat");
        } else {
            // Generar claves nuevas desde KeyManager
            this.privateKey = keyManager.getPrivateKey();
            this.publicKey  = keyManager.getPublicKey();

            saveEncryptedWallet("wallet.dat");
        }
    }

    public PublicKey getPublicKey() {
        return this.publicKey;
    }

    public PrivateKey getPrivateKey() {
        return this.privateKey;
    }

    public void regenerateKeys() {
        // Regenerar claves en KeyManager
        keyManager.regenerateKeys();

        // Actualizar Wallet
        this.privateKey = keyManager.getPrivateKey();
        this.publicKey  = keyManager.getPublicKey();

        // Guardar nuevas claves cifradas
        saveEncryptedWallet("wallet.dat");
    }

    // PASO 6
    // SHA256 -> compresión 20 bytes -> Base58

    public String getAddress() {

        byte[] pubKeyBytes =
                publicKey.getEncoded();

        String pubKeyString =
                Base64.getEncoder()
                        .encodeToString(
                                pubKeyBytes
                        );

        String sha256Hex =
                SHA256.applySha256(
                        pubKeyString
                );

        String hash160Hex =
                sha256Hex.substring(
                        0,
                        40
                );

        byte[] hash160Bytes =
                new byte[20];

        for(int i=0;i<20;i++){

            hash160Bytes[i] =

                    (byte) Integer.parseInt(

                            hash160Hex.substring(
                                    i*2,
                                    i*2+2
                            ),

                            16
                    );
        }

        return base58Encode(
                hash160Bytes
        );
    }

    public Transaction sendFunds(
            String receiver,
            long amount
    ) {

        Transaction newTx =
                new Transaction(
                        this.getAddress(),
                        receiver,
                        amount
                );

        byte[] signature =
                sign(
                        Arrays.toString(newTx
                                .getTransactionId()
                                .getBytes())
                );

        newTx.setSignature(
                Base64.getEncoder()
                        .encodeToString(
                                signature
                        )
        );

        return newTx;
    }

    public void loadEncryptedWallet(
            String path
    ) {

        String password =
                System.getenv(
                        "WALLET_PASSWORD"
                );

        if(password == null
                || password.isEmpty()) {

            throw new RuntimeException(
                    "WALLET_PASSWORD no definida."
            );
        }

        try {

            byte[] fileContent =
                    Files.readAllBytes(
                            Paths.get(path)
                    );

            byte[] iv =
                    new byte[16];

            byte[] encrypted =
                    new byte[
                            fileContent.length-16
                            ];

            System.arraycopy(
                    fileContent,
                    0,
                    iv,
                    0,
                    16
            );

            System.arraycopy(
                    fileContent,
                    16,
                    encrypted,
                    0,
                    encrypted.length
            );

            SecretKey key =
                    deriveKey(password);

            Cipher cipher =
                    Cipher.getInstance(
                            "AES/CBC/PKCS5Padding"
                    );

            cipher.init(
                    Cipher.DECRYPT_MODE,
                    key,
                    new IvParameterSpec(iv)
            );

            byte[] decrypted =
                    cipher.doFinal(
                            encrypted
                    );

            String payload =
                    new String(
                            decrypted
                    );

            String[] parts =
                    payload.split(
                            "::SEP::"
                    );

            byte[] sValueBytes =
                    Base64.getDecoder()
                            .decode(
                                    parts[0]
                            );

            BigInteger x =
                    new BigInteger(
                            parts[1]
                    );

            BigInteger y =
                    new BigInteger(
                            parts[2]
                    );

            reconstructPrivateKey(
                    sValueBytes
            );

            reconstructPublicKey(
                    x,
                    y
            );

            System.out.println(
                    "Wallet cargada correctamente."
            );

        }
        catch(Exception e){

            throw new RuntimeException(
                    "Error carga wallet: "
                            + e.getMessage()
            );
        }
    }

    private SecretKey deriveKey(
            String password
    ) throws Exception {

        SecretKeyFactory factory =
                SecretKeyFactory
                        .getInstance(
                                "PBKDF2WithHmacSHA256"
                        );

        byte[] salt =
                "DAD-SALT-12345"
                        .getBytes();

        KeySpec spec =
                new PBEKeySpec(
                        password.toCharArray(),
                        salt,
                        65536,
                        256
                );

        return new SecretKeySpec(
                factory.generateSecret(spec)
                        .getEncoded(),
                "AES"
        );
    }

    public void saveEncryptedWallet(
            String path
    ) {

        String password =
                System.getenv(
                        "WALLET_PASSWORD"
                );

        if(password == null){

            throw new RuntimeException(
                    "Variable WALLET_PASSWORD no configurada"
            );
        }

        try {

            SecretKey key =
                    deriveKey(password);

            Cipher cipher =
                    Cipher.getInstance(
                            "AES/CBC/PKCS5Padding"
                    );

            cipher.init(
                    Cipher.ENCRYPT_MODE,
                    key
            );

            byte[] iv =
                    cipher.getIV();

            byte[] sValue =
                    ((ECPrivateKey)
                            this.privateKey)
                            .getS()
                            .toByteArray();

            java.security.interfaces
                    .ECPublicKey ecPublic =

                    (java.security.interfaces
                            .ECPublicKey)
                            this.publicKey;

            BigInteger x =
                    ecPublic.getW()
                            .getAffineX();

            BigInteger y =
                    ecPublic.getW()
                            .getAffineY();

            String payload =

                    Base64.getEncoder()
                            .encodeToString(
                                    sValue
                            )

                            + "::SEP::"

                            + x.toString()

                            + "::SEP::"

                            + y.toString();

            byte[] encrypted =
                    cipher.doFinal(
                            payload.getBytes()
                    );

            try(FileOutputStream fos =
                        new FileOutputStream(
                                path
                        )) {

                fos.write(iv);
                fos.write(encrypted);

            }

            System.out.println(
                    "Wallet cifrada y guardada."
            );

        }
        catch(Exception e){

            throw new RuntimeException(
                    "Error en cifrado: "
                            + e.getMessage()
            );
        }
    }

    private void reconstructPrivateKey(
            byte[] sValueBytes
    ) throws Exception {

        BigInteger sValue =
                new BigInteger(
                        1,
                        sValueBytes
                );

        AlgorithmParameters parameters =
                AlgorithmParameters
                        .getInstance("EC");

        parameters.init(
                new java.security.spec
                        .ECGenParameterSpec(
                        "secp256r1"
                )
        );

        ECParameterSpec ecParameters =
                parameters
                        .getParameterSpec(
                                ECParameterSpec.class
                        );

        ECPrivateKeySpec ecSpec =
                new ECPrivateKeySpec(
                        sValue,
                        ecParameters
                );

        KeyFactory kf =
                KeyFactory.getInstance(
                        "EC"
                );

        this.privateKey =
                kf.generatePrivate(
                        ecSpec
                );
    }

    private void reconstructPublicKey(
            BigInteger x,
            BigInteger y
    ) throws Exception {

        AlgorithmParameters parameters =
                AlgorithmParameters
                        .getInstance("EC");

        parameters.init(
                new java.security.spec
                        .ECGenParameterSpec(
                        "secp256r1"
                )
        );

        ECParameterSpec ecParameters =
                parameters
                        .getParameterSpec(
                                ECParameterSpec.class
                        );

        java.security.spec.ECPoint point =
                new java.security.spec
                        .ECPoint(
                        x,
                        y
                );

        java.security.spec.ECPublicKeySpec
                pubSpec =

                new java.security.spec
                        .ECPublicKeySpec(
                        point,
                        ecParameters
                );

        KeyFactory kf =
                KeyFactory.getInstance(
                        "EC"
                );

        this.publicKey =
                kf.generatePublic(
                        pubSpec
                );
    }

    private byte[] sign(String dataHash) {

        try {

            Signature dsa =
                    Signature.getInstance(
                            "SHA256withECDSA"
                    );

            dsa.initSign(
                    this.privateKey
            );

            dsa.update(
                    dataHash.getBytes()
            );

            return dsa.sign();

        }
        catch(Exception e){

            throw new RuntimeException(
                    e
            );
        }
    }

    // Base58 propia (sin imports nuevos)

    private String base58Encode(
            byte[] input
    ) {

        final String alphabet =
                "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

        BigInteger num =
                new BigInteger(
                        1,
                        input
                );

        StringBuilder sb =
                new StringBuilder();

        while(
                num.compareTo(
                        BigInteger.ZERO
                ) > 0
        ){

            BigInteger[] divmod =
                    num.divideAndRemainder(
                            BigInteger.valueOf(
                                    58
                            )
                    );

            num = divmod[0];

            sb.append(
                    alphabet.charAt(
                            divmod[1]
                                    .intValue()
                    )
            );
        }

        return sb.reverse()
                .toString();
    }

}