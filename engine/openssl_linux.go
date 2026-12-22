//go:build linux && !android && goexperiment.systemcrypto && goexperiment.opensslcrypto

package kubernetes

/*
#define _GNU_SOURCE
#include <dlfcn.h>
static const char *boostssh_host_openssl_version(void) {
    void *library = dlopen("libcrypto.so.3", RTLD_NOW | RTLD_NOLOAD);
    if (!library) return "not loaded";
    const char *(*version)(int) = (const char *(*)(int))dlsym(library, "OpenSSL_version");
    const char *result = version ? version(0) : "missing version";
    dlclose(library);
    return result;
}
*/
import "C"

func hostOpenSSLVersion() string { return C.GoString(C.boostssh_host_openssl_version()) }
