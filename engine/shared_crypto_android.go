//go:build android && goexperiment.systemcrypto && goexperiment.opensslcrypto

package kubernetes

/*
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdint.h>

typedef struct {
    const char *path;
    const char *version;
    uintptr_t digest;
} boostssh_crypto_info;

static boostssh_crypto_info boostssh_loaded_crypto(void) {
    boostssh_crypto_info result = {0};
    // Require the Go backend to have loaded it already; do not load a missing library.
    void *handle = dlopen("libcrypto_boostssh.so", RTLD_NOW | RTLD_NOLOAD);
    if (!handle) return result;
    void *digest = dlsym(handle, "EVP_Digest");
    const char *(*version)(int) = (const char *(*)(int))dlsym(handle, "OpenSSL_version");
    Dl_info info;
    if (digest && version && dladdr(digest, &info)) {
        result.path = info.dli_fname;
        result.version = version(0);
        result.digest = (uintptr_t)digest;
    }
    dlclose(handle);
    return result;
}
*/
import "C"

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/fips140"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
)

// SharedCryptoDiagnostics validates the prototype backend without exposing user data.
// It is used by Android instrumentation, and is not part of a product UI.
func SharedCryptoDiagnostics() (string, error) {
	info := C.boostssh_loaded_crypto()
	if info.digest == 0 {
		return "", errors.New("Go did not load the APK-owned OpenSSL backend")
	}
	key := make([]byte, 32)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	message := []byte("BoostSSH shared OpenSSL prototype")
	encrypted := gcm.Seal(nil, nonce, message, nil)
	plaintext, err := gcm.Open(nil, nonce, encrypted, nil)
	if err != nil || !bytes.Equal(plaintext, message) {
		return "", errors.New("OpenSSL AES-GCM round trip failed")
	}
	encrypted[0] ^= 1
	if _, err := gcm.Open(nil, nonce, encrypted, nil); err == nil {
		return "", errors.New("OpenSSL accepted modified AES-GCM ciphertext")
	}
	digest := sha256.Sum256(message)
	result, err := json.Marshal(map[string]any{
		"library":   C.GoString(info.path),
		"version":   C.GoString(info.version),
		"evpDigest": strconv.FormatUint(uint64(info.digest), 10),
		"fips":      fips140.Enabled(),
		"sha256":    hex.EncodeToString(digest[:]),
		"aesGcm":    true,
	})
	return string(result), err
}
