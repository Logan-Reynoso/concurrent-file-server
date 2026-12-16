#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

enum { QUEUE_CAP=64, STRIPES=67, MAX_HEADER=4096, MAX_BODY=1024*1024 };
static int sockets[QUEUE_CAP], directory;
static size_t head, count;
static pthread_mutex_t queue_mutex=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t queued=PTHREAD_COND_INITIALIZER, available=PTHREAD_COND_INITIALIZER;
static pthread_rwlock_t stripes[STRIPES];

static int send_all(int fd, const void *ptr, size_t len) {
    const char *p = ptr;
    while (len != 0) {
        ssize_t n = write(fd, p, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n;
        len -= (size_t)n;
    }
    return 0;
}
static int header(int fd, int status, const char *why, size_t len) {
    char out[256];
    int n = snprintf(out, sizeof out, "HTTP/1.1 %d %s\r\nContent-Length: %zu\r\n"
       "Content-Type: application/octet-stream\r\nConnection: close\r\n\r\n", status, why, len);
    return n > 0 && (size_t)n < sizeof out ? send_all(fd, out, (size_t)n) : -1;
}
static void finish(int fd, int status, const char *why) {
    (void)header(fd, status, why, 0);
}
static ssize_t read_again(int fd, char *dst, size_t n) {
    ssize_t got;
    do { got = read(fd, dst, n); } while (got < 0 && errno == EINTR);
    return got;
}
static bool safe_name(const char *s) {
    size_t n = strlen(s);
    if (!n || n > 80 || s[0] == '.') return false;
    for (size_t i=0; i<n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_')) return false;
    }
    return true;
}
static bool decimal(const char *s, size_t max, size_t *out) {
    if (!*s) return false;
    size_t v=0;
    for (; *s; s++) {
        if (*s < '0' || *s > '9') return false;
        unsigned d = (unsigned)(*s - '0');
        if (d > max || v > (max - d)/10) return false;
        v = v*10 + d;
    }
    *out = v;
    return true;
}
typedef struct { bool put; char name[81]; size_t size; } Request;
static int parse(char *headbuf, Request *r) {
    char *line_end = strstr(headbuf,"\r\n");
    if (!line_end) return 400;
    *line_end = 0;
    char method[16], path[82], version[16], extra[2];
    if (sscanf(headbuf,"%15s %81s %15s %1s",method,path,version,extra) != 3 ||
        strcmp(version,"HTTP/1.1") || path[0] != '/' || !safe_name(path+1)) return 400;
    if (strcmp(method,"PUT") && strcmp(method,"GET")) return 405;
    r->put = strcmp(method,"PUT") == 0;
    strcpy(r->name,path+1);
    bool length=false;
    for (char *line=line_end+2; *line; line=line_end+2) {
        line_end = strstr(line,"\r\n");
        if (!line_end) return 400;
        if (line == line_end) break;
        *line_end=0;
        char *colon=strchr(line,':');
        if (!colon || colon == line) return 400;
        for (char *c=line; c<colon; c++) {
            if (!( (*c >= 'A' && *c <= 'Z') || (*c >= 'a' && *c <= 'z') ||
                  (*c >= '0' && *c <= '9') || *c == '-')) return 400;
        }
        *colon++=0;
        while (*colon==' ' || *colon=='\t') colon++;
        if (!strcasecmp(line,"Transfer-Encoding")) return 400;
        if (!strcasecmp(line,"Content-Length")) {
            if (length || !decimal(colon,MAX_BODY,&r->size)) return 400;
            length=true;
        }
    }
    if ((r->put && !length) || (!r->put && r->size)) return 400;
    return 0;
}
static pthread_rwlock_t *entry(const char *name) {
    unsigned n = 0;
    for (; *name; name++) n = (n*33 + (unsigned char)*name) % STRIPES;
    return &stripes[n];
}
static void get_file(int fd, const char *name) {
    pthread_rwlock_t *lock=entry(name);
    pthread_rwlock_rdlock(lock);
    int in=openat(directory,name,O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
    struct stat st;
    int status=200;
    if (in < 0) {
        status=errno==ENOENT ? 404 : 403;
    } else if (fstat(in,&st) || !S_ISREG(st.st_mode) || st.st_size < 0) {
        status=403;
    }
    /* The open descriptor pins the chosen version across atomic renames. */
    fprintf(stderr,"GET %s %d\n",name,status);
    pthread_rwlock_unlock(lock);
    if (status!=200) finish(fd,status,status==404 ? "Not Found":"Forbidden");
    else if (header(fd,200,"OK",(size_t)st.st_size)==0) {
        char buf[8192];
        size_t remaining=(size_t)st.st_size;
        while (remaining) {
            ssize_t n=read_again(in,buf,remaining<sizeof buf?remaining:sizeof buf);
            if (n<=0 || send_all(fd,buf,(size_t)n)) break;
            remaining-=(size_t)n;
        }
    }
    if (in >= 0) close(in);
}
static void put_file(int fd, const Request *r, const char *first, size_t first_size) {
    char temp[48], buf[8192];
    int out=-1, status=500;
    const char *why="Internal Server Error";
    static pthread_mutex_t serial_mutex=PTHREAD_MUTEX_INITIALIZER;
    static unsigned long serial;
    if (first_size > r->size) { finish(fd,400,"Bad Request"); return; }
    for (unsigned attempt=0; attempt<16; attempt++) {
        pthread_mutex_lock(&serial_mutex);
        unsigned long ticket=serial++;
        pthread_mutex_unlock(&serial_mutex);
        snprintf(temp,sizeof temp,".upload-%ld-%lu",(long)getpid(),ticket);
        out=openat(directory,temp,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW,0600);
        if (out >= 0 || errno!=EEXIST) break;
    }
    if (out < 0) { finish(fd,status,why); return; }
    bool ok = send_all(out,first,first_size)==0;
    size_t left=r->size-first_size;
    while (ok && left) {
        ssize_t n=read_again(fd,buf,left < sizeof buf ? left : sizeof buf);
        if (n <= 0) { status=400; why="Incomplete Body"; ok=false; break; }
        ok=send_all(out,buf,(size_t)n)==0;
        left-=(size_t)n;
    }
    if (close(out) != 0) ok=false;
    pthread_rwlock_t *lock=entry(r->name);
    pthread_rwlock_wrlock(lock);
    if (ok) {
        struct stat st;
        int rc=fstatat(directory,r->name,&st,AT_SYMLINK_NOFOLLOW);
        bool exists=rc==0;
        if (exists && !S_ISREG(st.st_mode)) { status=403; why="Forbidden"; }
        else if ((exists || errno==ENOENT) && renameat(directory,temp,directory,r->name)==0) {
            status=exists?200:201; why=exists?"OK":"Created";
        }
    }
    if (status!=200 && status!=201) (void)unlinkat(directory,temp,0);
    fprintf(stderr,"PUT %s %d\n",r->name,status);
    pthread_rwlock_unlock(lock);
    finish(fd,status,why);
}
static void serve(int fd) {
    struct timeval limit={ .tv_sec=2 };
    if (setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&limit,sizeof limit) ||
        setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&limit,sizeof limit)) return;
    char input[MAX_HEADER+1];
    size_t loaded=0, hlen=0;
    while (loaded<MAX_HEADER) {
        ssize_t n=read_again(fd,input+loaded,MAX_HEADER-loaded);
        if (n<=0) return;
        size_t start=loaded>3?loaded-3:0;
        loaded+=(size_t)n;
        for (size_t i=start;i+3<loaded;i++) {
            if (!memcmp(input+i,"\r\n\r\n",4)) { hlen=i+4; break; }
        }
        if (hlen) break;
    }
    if (!hlen) { finish(fd,431,"Request Header Fields Too Large"); return; }
    if (memchr(input,0,hlen)) { finish(fd,400,"Bad Request"); return; }
    char saved=hlen<loaded ? input[hlen] : 0;
    input[hlen]=0;
    Request r={0};
    int status=parse(input,&r);
    if (hlen<loaded) input[hlen]=saved;
    if (status==405) {
        const char *reply="HTTP/1.1 405 Method Not Allowed\r\nAllow: GET, PUT\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        (void)send_all(fd,reply,strlen(reply));
    } else if (status) finish(fd,status,"Bad Request");
    else if (r.put) put_file(fd,&r,input+hlen,loaded-hlen);
    else get_file(fd,r.name);
}
static void *worker(void *unused) {
    (void)unused;
    for (;;) {
        pthread_mutex_lock(&queue_mutex);
        while (!count) pthread_cond_wait(&queued,&queue_mutex);
        int fd=sockets[head];
        head=(head+1)%QUEUE_CAP;
        count--;
        pthread_cond_signal(&available);
        pthread_mutex_unlock(&queue_mutex);
        serve(fd); close(fd);
    }
    return NULL;
}
int main(int argc, char **argv) {
    size_t port=0, workers=0;
    if (argc!=4 || !decimal(argv[2],65535,&port) || !decimal(argv[3],64,&workers) || !workers) {
        fprintf(stderr,"Usage: filed DIRECTORY PORT WORKERS (port 0 chooses an available port)\n"); return 2;
    }
    signal(SIGPIPE,SIG_IGN);
    directory=open(argv[1],O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    int listener=socket(AF_INET,SOCK_STREAM,0);
    if (directory<0 || listener<0) { perror("startup"); return 1; }
    struct sockaddr_in addr={ .sin_family=AF_INET, .sin_port=htons((unsigned short)port), .sin_addr={htonl(INADDR_LOOPBACK)} };
    socklen_t len=sizeof addr;
    if (bind(listener,(struct sockaddr*)&addr,sizeof addr) || listen(listener,64) ||
        getsockname(listener,(struct sockaddr*)&addr,&len)) { perror("listen"); return 1; }
    for (size_t i=0;i<STRIPES;i++) if (pthread_rwlock_init(&stripes[i],NULL)) return 1;
    for (size_t i=0;i<workers;i++) {
        pthread_t t;
        if (pthread_create(&t,NULL,worker,NULL) || pthread_detach(t)) return 1;
    }
    printf("%u\n",(unsigned)ntohs(addr.sin_port)); fflush(stdout);
    for (;;) {
        int fd=accept(listener,NULL,NULL);
        if (fd<0) { if (errno==EINTR) continue; perror("accept"); return 1; }
        pthread_mutex_lock(&queue_mutex);
        while (count==QUEUE_CAP) pthread_cond_wait(&available,&queue_mutex);
        sockets[(head+count)%QUEUE_CAP]=fd; count++;
        pthread_cond_signal(&queued);
        pthread_mutex_unlock(&queue_mutex);
    }
}
