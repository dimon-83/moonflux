#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <fcntl.h>
#include <string.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <sys/file.h>

/*
 * Mode mapping (host-agnostic, translated here):
 *   0 = read-only                     -> O_RDONLY
 *   1 = create-or-truncate, write     -> O_WRONLY | O_CREAT | O_TRUNC
 *   2 = create-or-append, write       -> O_WRONLY | O_CREAT | O_APPEND
 *   3 = create-or-open, read/write    -> O_RDWR   | O_CREAT
 * Every open creates missing parent-independent path components with
 * mode 0644; use mf_fs_mkdirs for directories.
 */
int mf_fs_open(const uint8_t *buf, int len, int mode) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  int flags;
  switch (mode) {
    case 0: flags = O_RDONLY; break;
    case 1: flags = O_WRONLY | O_CREAT | O_TRUNC; break;
    case 2: flags = O_WRONLY | O_CREAT | O_APPEND; break;
    case 3: flags = O_RDWR | O_CREAT; break;
    case 4: flags = O_RDWR | O_CREAT | O_APPEND; break;
    default: return -EINVAL;
  }
  return open(path, flags, 0644);
}

ssize_t mf_fs_pread(int fd, uint8_t *buf, int len, int offset) {
  return pread(fd, buf, len, (off_t)offset);
}

int mf_fs_write(int fd, const uint8_t *buf, int len) {
  return (int)write(fd, buf, len);
}

int mf_fs_close(int fd) { return close(fd); }

/* Sequential read from a descriptor (fd 0 = stdin for P1's stdin
 * source). Returns bytes read, 0 at EOF, negative -errno. */
int mf_fs_read(int fd, uint8_t *buf, int len) {
  return (int)read(fd, buf, len);
}

int mf_fs_filesize(int fd) {
  struct stat st;
  if (fstat(fd, &st) != 0) return -errno;
  return (int)st.st_size;
}

/*
 * Making a write durable (P34).
 *
 * On Linux, fsync() is the barrier: it returns once the data is with the
 * device. On macOS it is NOT — fsync() only pushes the data to the drive's
 * own cache, and a power loss can still lose it. F_FULLFSYNC is the call
 * that asks the device to flush that cache, and it is what "ack means
 * durable" has always assumed. The difference was a footnote in
 * docs/production-readiness.md §3; it is a syscall here.
 *
 * Some filesystems answer F_FULLFSYNC with ENOTSUP/EINVAL (network mounts,
 * for instance). Falling back to fsync() is the honest degradation — the
 * write is at least as durable as it was before this function existed — but
 * it is NOT silent about the platform it is running on: `mf_fs_flush_mode`
 * reports which path this build takes, and the storage gate asserts it.
 */
#ifdef __APPLE__
int mf_fs_flush(int fd) {
  if (fcntl(fd, F_FULLFSYNC) == 0) {
    return 0;
  }
  if (errno == ENOTSUP || errno == EINVAL) {
    return fsync(fd);
  }
  return -1;
}

int mf_fs_flush_mode(void) { return 1; }   /* 1 = F_FULLFSYNC */
#else
int mf_fs_flush(int fd) { return fsync(fd); }

int mf_fs_flush_mode(void) { return 0; }   /* 0 = fsync */
#endif

/* mkdir -p semantics: create every path prefix, ignoring EEXIST. */
int mf_fs_mkdirs(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  for (int i = 1; i < len; i++) {
    if (path[i] == '/') {
      path[i] = 0;
      if (mkdir(path, 0755) != 0 && errno != EEXIST) return -errno;
      path[i] = '/';
    }
  }
  if (mkdir(path, 0755) != 0 && errno != EEXIST) return -errno;
  return 0;
}

/*
 * Atomically replaces `to` with `from`. Callers write a temporary
 * file and rename it into place, so a reader never observes a
 * half-written document.
 */

/*
 * Lists a directory's entries into `out` as NUL-separated names
 * (excluding "." and ".."). Returns the total bytes written, or -errno.
 * The caller sizes the buffer; 256 KiB is plenty for a build tree.
 */
int mf_fs_list_dir(const uint8_t *path, int path_len, uint8_t *out,
                   int out_len) {
  char pathz[1024];
  if (path_len < 0 || path_len >= 1024) return -EINVAL;
  memcpy(pathz, path, path_len);
  pathz[path_len] = 0;
  DIR *dir = opendir(pathz);
  if (dir == NULL) return -errno;
  int written = 0;
  struct dirent *entry;
  while ((entry = readdir(dir)) != NULL) {
    const char *name = entry->d_name;
    if (name[0] == '.' && (name[1] == 0 || (name[1] == '.' && name[2] == 0))) {
      continue;
    }
    int len = 0;
    while (name[len] != 0) len++;
    if (written + len + 1 > out_len) {
      closedir(dir);
      return -ENOSPC;
    }
    memcpy(out + written, name, len);
    written += len;
    out[written] = 0;
    written += 1;
  }
  closedir(dir);
  return written;
}
int mf_fs_rename(const uint8_t *from, int from_len, const uint8_t *to,
                 int to_len) {
  char fromz[1024];
  char toz[1024];
  if (from_len < 0 || from_len >= 1024 || to_len < 0 || to_len >= 1024) {
    return -EINVAL;
  }
  memcpy(fromz, from, from_len);
  fromz[from_len] = 0;
  memcpy(toz, to, to_len);
  toz[to_len] = 0;
  if (rename(fromz, toz) < 0) {
    return -errno;
  }
  return 0;
}

int mf_fs_remove(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  return unlink(path);
}

/* Recursively removes a directory tree — a standalone broker's topic
 * delete. The caller owns the decision and has already evicted its
 * cached log handles: this is the fs adapter's only recursive
 * mutation. Returns 0, or -errno of the first failure. */
static int remove_tree(const char *path) {
  DIR *dir = opendir(path);
  if (dir == NULL) {
    /* not a directory (or gone): a plain file, or the caller's error */
    return unlink(path);
  }
  struct dirent *entry;
  int rc = 0;
  while (rc == 0 && (entry = readdir(dir)) != NULL) {
    const char *name = entry->d_name;
    if (name[0] == '.' &&
        (name[1] == 0 || (name[1] == '.' && name[2] == 0))) {
      continue;
    }
    char child[4096];
    if (snprintf(child, sizeof(child), "%s/%s", path, name) >=
        (int)sizeof(child)) {
      rc = -ENAMETOOLONG;
      break;
    }
    rc = remove_tree(child);
  }
  closedir(dir);
  if (rc == 0) rc = rmdir(path);
  return rc;
}

int mf_fs_remove_dir_all(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  return remove_tree(path);
}

/* Nanosecond mtime for change detection: second granularity aliases
 * rapid apply+reload cycles. Returns ns since epoch, or -errno.
 *
 * struct stat is one of the few places macOS and Linux disagree in the
 * field NAME rather than the semantics (st_mtimespec vs st_mtim), and
 * the nanosecond field this function exists for is only reachable
 * through it — CI's first Linux build is what surfaced this. */
#ifdef __APPLE__
#define MF_ST_MTIM_NS(st)                                    \
  ((int64_t)(st).st_mtimespec.tv_sec * 1000000000LL +        \
   (int64_t)(st).st_mtimespec.tv_nsec)
#else
#define MF_ST_MTIM_NS(st)                                    \
  ((int64_t)(st).st_mtim.tv_sec * 1000000000LL +             \
   (int64_t)(st).st_mtim.tv_nsec)
#endif

int64_t mf_fs_mtime(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  struct stat st;
  if (stat(path, &st) != 0) return -errno;
  return MF_ST_MTIM_NS(st);
}

int mf_fs_truncate(int fd, int new_size) {
  if (ftruncate(fd, (off_t)new_size) != 0) return -errno;
  return 0;
}

int mf_fs_exists(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  struct stat st;
  if (stat(path, &st) != 0) {
    if (errno == ENOENT) return 0;
    return -errno;
  }
  return 1;
}

/* Non-blocking exclusive advisory lock (flock) on a lock file. The returned
 * descriptor holds the lock until it is closed; process death releases it.
 * Returns fd, or -errno (EWOULDBLOCK/EAGAIN when another holder has it). */
int mf_fs_lock_exclusive(const uint8_t *buf, int len) {
  char path[4096];
  if (len < 0 || len >= 4096) return -EINVAL;
  memcpy(path, buf, len);
  path[len] = 0;
  int fd = open(path, O_RDWR | O_CREAT, 0644);
  if (fd < 0) return -errno;
  if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
    int e = errno;
    close(fd);
    return -e;
  }
  return fd;
}
