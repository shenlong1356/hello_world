/* ringbuf_logger.c
 *
 * 一个简单的日志读取器：
 * - 从指定文件循环读取数据放入环形缓冲区
 * - 一个消费者线程把环形缓冲区的内容写到 stdout
 *
 * 编译：gcc -O2 -pthread ringbuf_logger.c -o logger
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>

#define RB_SIZE 1024

struct ringbuf {
    char buf[RB_SIZE];
    int head;
    int tail;
    int count;
    pthread_mutex_t lock;
};

static struct ringbuf *g_rb;
static volatile int g_running = 1;
static pthread_t g_consumer;

/* 把数据放入环形缓冲区 */
int rb_put(struct ringbuf *rb, const char *data, int len)
{
    pthread_mutex_lock(&rb->lock);
    int written = 0;
    for (int i = 0; i < len; i++) {
        if (rb->count >= RB_SIZE)
            break;
        rb->buf[rb->head] = data[i];
        rb->head = (rb->head + 1) % RB_SIZE;
        rb->count++;
        written++;
    }
    pthread_mutex_unlock(&rb->lock);
    return written;
}

/* 从环形缓冲区取出数据 */
int rb_get(struct ringbuf *rb, char *out, int max_len)
{
    pthread_mutex_lock(&rb->lock);
    int n = rb->count < max_len ? rb->count : max_len;
    for (int i = 0; i < n; i++) {
        out[i] = rb->buf[rb->tail];
        rb->tail = (rb->tail + 1) % RB_SIZE;
        rb->count--;
    }
    pthread_mutex_unlock(&rb->lock);
    return n;
}

void *consumer_thread(void *arg)
{
    char tmp[257];
    while (g_running) {
        int n = rb_get(g_rb, tmp, 256);  /* 最多读 256 字节 */
        if (n > 0) {
            tmp[n] = '\0';
            printf("%s", tmp);
        }
        usleep(1000);
    }
    return NULL;
}

void sig_handler(int sig)
{
    g_running = 0;
}

int read_and_feed(const char *path)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        perror("open");
        return -1;
    }

    char *buf = malloc(4096);
    if (!buf) {
        close(fd);
        return -1;
    }

    int total = 0;

    while (1) {
        int n = read(fd, buf, 4096);
        if (n <= 0) break;
        rb_put(g_rb, buf, n);
        total += n;
    }

    free(buf);
    close(fd);

    printf("read %d bytes total\n", total);
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "usage: %s <file> [file2] ...\n", argv[0]);
        return 1;
    }

    g_rb = malloc(sizeof(struct ringbuf));
    if (!g_rb) {
        fprintf(stderr, "malloc failed\n");
        return 1;
    }
    memset(g_rb, 0, sizeof(*g_rb));
    pthread_mutex_init(&g_rb->lock, NULL);

    signal(SIGINT, sig_handler);

    pthread_create(&g_consumer, NULL, consumer_thread, NULL);

    for (int i = 1; i < argc; i++) {
        read_and_feed(argv[i]);
    }

    /* 等消费者把数据处理完 */
    sleep(1);
    g_running = 0;

    pthread_join(g_consumer, NULL);
    pthread_mutex_destroy(&g_rb->lock);
    free(g_rb);
    return 0;
}
