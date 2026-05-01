#define _POSIX_C_SOURCE 200809L
#include "wal.h"

/* -------- Globals (defined here, declared extern in wal.h) ------------- */

int             wal_fd   = -1;
pthread_mutex_t wal_lock = PTHREAD_MUTEX_INITIALIZER;

/* -------- Internal helpers --------------------------------------------- */

/*
 * Write the full contents of buf to fd, retrying on short writes.
 * Returns 0 on success, -1 on error.
 */
static int write_all(int fd, const char *buf, size_t len) {
    size_t written = 0;
    while (written < len) {
        ssize_t n = write(fd, buf + written, len - written);
        if (n <= 0) return -1;
        written += (size_t)n;
    }
    return 0;
}

/* -------- Public API --------------------------------------------------- */

int wal_open(const char *path) {
    wal_fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (wal_fd < 0) {
        perror("wal_open");
        return -1;
    }
    return 0;
}

void wal_append_put(const char *key, const char *value, int ttl, time_t put_time) {
    if (wal_fd < 0) return;

    char buf[1024];
    /*
     * Log format:
     *   PUT <key> <value> <ttl> <put_time_epoch>\n
     *
     * ttl == 0 means no expiration. put_time lets replay determine
     * whether a TTL'd entry has already expired.
     */
    int len = snprintf(buf, sizeof(buf), "PUT %s %s %d %ld\n",
                       key, value, ttl, (long)put_time);
    if (len <= 0 || (size_t)len >= sizeof(buf)) return; /* silently drop oversized */

    pthread_mutex_lock(&wal_lock);
    write_all(wal_fd, buf, (size_t)len);
    pthread_mutex_unlock(&wal_lock);
}

void wal_append_del(const char *key) {
    if (wal_fd < 0) return;

    char buf[512];
    /*
     * Log format:
     *   DEL <key>\n
     */
    int len = snprintf(buf, sizeof(buf), "DEL %s\n", key);
    if (len <= 0 || (size_t)len >= sizeof(buf)) return;

    pthread_mutex_lock(&wal_lock);
    write_all(wal_fd, buf, (size_t)len);
    pthread_mutex_unlock(&wal_lock);
}

int wal_replay(const char *path, kv_table_t *t) {
    FILE *f = fopen(path, "r");
    if (!f) {
        /* No log yet — first run, nothing to replay */
        return 0;
    }

    int replayed = 0;
    char line[1024];
    time_t now = time(NULL);

    while (fgets(line, sizeof(line), f)) {
        /* Strip trailing newline */
        line[strcspn(line, "\r\n")] = '\0';

        char op[8];
        if (sscanf(line, "%7s", op) != 1) continue;

        if (strcmp(op, "PUT") == 0) {
            char key[257], value[257];
            int  ttl;
            long put_time_l;

            if (sscanf(line, "%*s %256s %256s %d %ld",
                       key, value, &ttl, &put_time_l) != 4) continue;

            time_t put_time = (time_t)put_time_l;

            /* Drop entries whose TTL has already elapsed */
            if (ttl > 0 && (put_time + ttl) <= now) continue;

            /*
             * kv_put with ttl=0 means "no expiry".
             * For entries that still have time left we reconstruct the
             * original ttl string so kv_put sets expiration_time correctly.
             *
             * We pass the *remaining* ttl so expiration_time is relative
             * to NOW (replay time), which is the safest approximation.
             */
            int remaining_ttl = 0;
            if (ttl > 0) {
                remaining_ttl = (int)((put_time + ttl) - now);
                if (remaining_ttl <= 0) continue; /* expired between check and here */
            }

            char ttl_str[32];
            if (remaining_ttl > 0)
                snprintf(ttl_str, sizeof(ttl_str), "%d", remaining_ttl);
            else
                ttl_str[0] = '\0'; /* no TTL */

            kv_put(t, key, value, remaining_ttl > 0 ? ttl_str : NULL);
            replayed++;

        } else if (strcmp(op, "DEL") == 0) {
            char key[257];
            if (sscanf(line, "%*s %256s", key) != 1) continue;
            kv_del(t, key); /* ignore return — key may not exist */
            replayed++;
        }
        /* Unknown ops are silently skipped for forward compatibility */
    }
    

    fclose(f);
    fprintf(stderr, "wal_replay: replayed %d entries from %s\n", replayed, path);
    return replayed;
}

void wal_close(void) {
    if (wal_fd >= 0) {
        close(wal_fd);
        wal_fd = -1;
    }
}