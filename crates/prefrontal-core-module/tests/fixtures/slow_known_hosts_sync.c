#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdarg.h>
#include <sys/syscall.h>

/* Interpose Darwin's durability operations, not writes or reads. The control
 * file proves that Rust's File::sync_all reaches this hook on the running OS. */
static void slow_known_hosts_sync(int fd) {
    char path[4096] = {0};
    const char *log = getenv("PREFRONTAL_KNOWN_HOSTS_SYNC_LOG");
    if (log && syscall(SYS_fcntl, fd, F_GETPATH, path) == 0 &&
        strstr(path, ".alfonso-known-hosts-")) {
        FILE *file = fopen(log, "a");
        if (file) {
            fprintf(file, "sync %s\n", path);
            fclose(file);
        }
        usleep(50000);
    }
}

static int intercepted_fsync(int fd) {
    slow_known_hosts_sync(fd);
    return (int)syscall(SYS_fsync, fd);
}

static int intercepted_fcntl(int fd, int command, ...) {
    intptr_t argument = 0;
    if (command == F_FULLFSYNC) {
        slow_known_hosts_sync(fd);
    } else if (command != F_GETFD && command != F_GETFL && command != F_GETOWN) {
        va_list args;
        va_start(args, command);
        argument = va_arg(args, intptr_t);
        va_end(args);
    }
    return (int)syscall(SYS_fcntl, fd, command, argument);
}

__attribute__((used)) static struct {
    const void *replacement;
    const void *replacee;
} interpose[] __attribute__((section("__DATA,__interpose"))) = {
    {(const void *)intercepted_fsync, (const void *)fsync},
    {(const void *)intercepted_fcntl, (const void *)fcntl},
};
