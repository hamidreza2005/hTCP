import os
import base64
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.exceptions import InvalidTag
from utils.Exceptions import *
from utils.logger import logger


class Obfuscator:
    NO_OBFUSCATION = 0
    B64_ENCODING = 1
    HYBRID_ENCRYPTION = 2

    STATE_INSECURE = 0
    STATE_HANDSHAKE_STARTED = 1
    STATE_SECURE = 2

    def __init__(self, obfuscation_code: int, is_server: bool = False):
        if obfuscation_code not in [self.NO_OBFUSCATION, self.HYBRID_ENCRYPTION, self.B64_ENCODING]:
            raise ObfuscationErr("Unsupported Obfuscation Code")

        self._obfuscation_code = obfuscation_code
        self.is_server = is_server
        self.state = self.STATE_INSECURE

        self._symmetric_key = None
        self._server_private_key = None

        if self._obfuscation_code == self.HYBRID_ENCRYPTION:
            self.state = self.STATE_HANDSHAKE_STARTED
            if self.is_server:
                self._generate_rsa_keys()

    def _generate_rsa_keys(self):
        logger.debug("Obfuscator: Generating new RSA key pair...")
        self._server_private_key = rsa.generate_private_key(
            public_exponent=65537, key_size=2048
        )

    def get_public_key_payload(self) -> bytes | None:
        if not self.is_server or not self._server_private_key:
            return None

        public_key = self._server_private_key.public_key()
        return public_key.public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo
        )

    def process_server_public_key(self, key_bytes: bytes) -> bytes:
        """Client-side method to process the server's public key and return an encrypted AES key."""
        if self.is_server: raise ObfuscationErr("Server cannot process its own public key.")

        logger.debug("Obfuscator (Client): Received server's public key. Generating and sending AES key.")
        aes_key = os.urandom(32)
        server_public_key = serialization.load_pem_public_key(key_bytes)

        encrypted_aes_key = server_public_key.encrypt(
            aes_key,
            padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
        )
        self._initialize_cipher(aes_key)
        return encrypted_aes_key

    def process_encrypted_aes_key(self, encrypted_key: bytes):
        """Server-side method to decrypt the AES key from the client."""
        if not self.is_server: raise ObfuscationErr("Client cannot process an encrypted AES key.")

        logger.debug("Obfuscator (Server): Received encrypted AES key. Decrypting...")
        aes_key = self._server_private_key.decrypt(
            encrypted_key,
            padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
        )
        self._initialize_cipher(aes_key)

    def _initialize_cipher(self, key: bytes):
        """Sets the symmetric key and moves the state to SECURE."""
        logger.debug("Obfuscator: Symmetric key established.")
        self._symmetric_key = key
        self.state = self.STATE_SECURE
        logger.info("✅ Obfuscator is now in SECURE state.")

    def encrypt(self, plaintext: bytes) -> bytes:
        """Encrypts or obfuscates data based on the configured mode."""
        if self._obfuscation_code == self.NO_OBFUSCATION:
            return plaintext
        elif self._obfuscation_code == self.B64_ENCODING:
            return base64.b64encode(plaintext)
        elif self._obfuscation_code == self.HYBRID_ENCRYPTION:
            if self.state != self.STATE_SECURE:
                raise ObfuscationErr("Cannot encrypt: secure handshake is not complete.")

            # AES-GCM requires a unique nonce for every encryption.
            nonce = os.urandom(12)
            cipher = Cipher(algorithms.AES(self._symmetric_key), modes.GCM(nonce))
            encryptor = cipher.encryptor()
            ciphertext = encryptor.update(plaintext) + encryptor.finalize()
            return nonce + encryptor.tag + ciphertext
        else:
            raise ObfuscationErr("Invalid obfuscation code.")

    def decrypt(self, ciphertext_blob: bytes) -> bytes:
        """Decrypts or clarifies data based on the configured mode."""
        if self._obfuscation_code == self.NO_OBFUSCATION:
            return ciphertext_blob
        elif self._obfuscation_code == self.B64_ENCODING:
            return base64.b64decode(ciphertext_blob)
        elif self._obfuscation_code == self.HYBRID_ENCRYPTION:
            if self.state != self.STATE_SECURE:
                raise ObfuscationErr("Cannot decrypt: secure handshake is not complete.")

            # Extract the nonce, tag, and ciphertext.
            nonce = ciphertext_blob[:12]
            tag = ciphertext_blob[12:28]
            ciphertext = ciphertext_blob[28:]

            cipher = Cipher(algorithms.AES(self._symmetric_key), modes.GCM(nonce, tag))
            decryptor = cipher.decryptor()

            try:
                return decryptor.update(ciphertext) + decryptor.finalize()
            except InvalidTag:
                raise ObfuscationErr("Decryption failed: Authentication tag is invalid!")
        else:
            raise ObfuscationErr("Invalid obfuscation code.")

    def is_hybrid(self) -> bool:
        return self._obfuscation_code == self.HYBRID_ENCRYPTION