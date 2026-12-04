#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_PEERS 10
#define BUF_SIZE 1024
#define NAME_LEN 32
#define TIMEOUT 15
#define SHARED_FILE "shared_resource.txt"

typedef struct {
  char name[NAME_LEN];
  char ip[16];
  int port;
} Peer;

static char my_name[NAME_LEN];
static int my_port;

static Peer peers[MAX_PEERS];
static int peer_count = 0;
static pthread_mutex_t peer_mutex = PTHREAD_MUTEX_INITIALIZER;

static int lclock = 0;
static pthread_mutex_t clock_mutex = PTHREAD_MUTEX_INITIALIZER;

static int wanting = 0;
static int my_ts = 0;
static int reply_count = 0;
static int deferred[MAX_PEERS];
static pthread_mutex_t ra_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ra_cond = PTHREAD_COND_INITIALIZER;

static int clock_tick(void) {
  pthread_mutex_lock(&clock_mutex);
  lclock = lclock + 1;
  int ts = lclock;
  pthread_mutex_unlock(&clock_mutex);
  return ts;
}

static void clock_update(int received_ts) {
  pthread_mutex_lock(&clock_mutex);
  if (received_ts > lclock)
    lclock = received_ts;
  lclock = lclock + 1;
  pthread_mutex_unlock(&clock_mutex);
}

static int send_msg(const char *ip, int port, const char *type, int ts,
                    const char *payload) {

  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0)
    return -1;

  struct timeval tv = {.tv_sec = TIMEOUT, .tv_usec = 0};
  setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, ip, &addr.sin_addr);

  if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    close(sock);
    return -1;
  }

  char buf[BUF_SIZE];
  int len = snprintf(buf, sizeof(buf), "%s|%s|%d|%d|%s\n", type, my_name,
                     my_port, ts, payload ? payload : "");

  int result = (write(sock, buf, len) == len) ? 0 : -1;

  close(sock);
  return result;
}

static int send_all(const char *type, int ts, const char *payload) {

  Peer copy[MAX_PEERS];
  int count;

  pthread_mutex_lock(&peer_mutex);
  count = peer_count;
  memcpy(copy, peers, sizeof(peers));
  pthread_mutex_unlock(&peer_mutex);

  int reached = 0;
  for (int i = 0; i < count; i++) {
    if (send_msg(copy[i].ip, copy[i].port, type, ts, payload) == 0)
      reached++;
    else
      printf("  [!] %s (%s:%d) unreachable\n", copy[i].name, copy[i].ip,
             copy[i].port);
  }
  return reached;
}

static int add_peer_auto(const char *name, const char *ip, int port) {
  if (port == my_port)
    return 0;

  int newly_added = 0;
  pthread_mutex_lock(&peer_mutex);
  int exists = 0;
  for (int i = 0; i < peer_count; i++) {
    if (peers[i].port == port) {
      exists = 1;

      strncpy(peers[i].name, name, NAME_LEN - 1);
      peers[i].name[NAME_LEN - 1] = '\0';
      break;
    }
  }
  if (!exists && peer_count < MAX_PEERS) {
    strncpy(peers[peer_count].name, name, NAME_LEN - 1);
    peers[peer_count].name[NAME_LEN - 1] = '\0';
    strncpy(peers[peer_count].ip, ip, 15);
    peers[peer_count].ip[15] = '\0';
    peers[peer_count].port = port;
    peer_count++;
    newly_added = 1;
    printf("\n  [+] Connected to new peer: %s (%s:%d)\n> ", name, ip, port);
    fflush(stdout);
  }
  pthread_mutex_unlock(&peer_mutex);
  return newly_added;
}

static void introduce_peers(const char *new_name, const char *new_ip,
                            int new_port) {
  Peer copy[MAX_PEERS];
  int count;

  pthread_mutex_lock(&peer_mutex);
  count = peer_count;
  memcpy(copy, peers, sizeof(peers));
  pthread_mutex_unlock(&peer_mutex);

  for (int i = 0; i < count; i++) {
    if (copy[i].port != new_port && copy[i].port != my_port) {

      int s1 = socket(AF_INET, SOCK_STREAM, 0);
      if (s1 >= 0) {
        struct sockaddr_in a;
        memset(&a, 0, sizeof(a));
        a.sin_family = AF_INET;
        a.sin_port = htons(copy[i].port);
        inet_pton(AF_INET, copy[i].ip, &a.sin_addr);
        struct timeval tv = {.tv_sec = TIMEOUT, .tv_usec = 0};
        setsockopt(s1, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(s1, (struct sockaddr *)&a, sizeof(a)) == 0) {
          char b[BUF_SIZE];
          int len = snprintf(b, sizeof(b), "HELLO|%s|%d|%d|\n", new_name,
                             new_port, clock_tick());
          write(s1, b, len);
        }
        close(s1);
      }

      int s2 = socket(AF_INET, SOCK_STREAM, 0);
      if (s2 >= 0) {
        struct sockaddr_in a;
        memset(&a, 0, sizeof(a));
        a.sin_family = AF_INET;
        a.sin_port = htons(new_port);
        inet_pton(AF_INET, new_ip, &a.sin_addr);
        struct timeval tv = {.tv_sec = TIMEOUT, .tv_usec = 0};
        setsockopt(s2, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(s2, (struct sockaddr *)&a, sizeof(a)) == 0) {
          char b[BUF_SIZE];
          int len = snprintf(b, sizeof(b), "HELLO|%s|%d|%d|\n", copy[i].name,
                             copy[i].port, clock_tick());
          write(s2, b, len);
        }
        close(s2);
      }
    }
  }
}

static void handle_message(char *raw, const char *client_ip) {

  char *nl = strchr(raw, '\n');
  if (nl)
    *nl = '\0';

  char *save = NULL;
  char *type = strtok_r(raw, "|", &save);
  char *name = strtok_r(NULL, "|", &save);
  char *sp = strtok_r(NULL, "|", &save);
  char *sts = strtok_r(NULL, "|", &save);
  char *text = save;

  if (!type || !name || !sp || !sts)
    return;

  int sender_port = atoi(sp);
  int sender_ts = atoi(sts);

  int newly_added = add_peer_auto(name, client_ip, sender_port);

  if (newly_added) {
    introduce_peers(name, client_ip, sender_port);
  }

  clock_update(sender_ts);

  if (strcmp(type, "HELLO") == 0) {

    return;
  }

  if (strcmp(type, "CHAT") == 0) {
    printf("\n  [%s says]: %s\n> ", name, text ? text : "");
    fflush(stdout);
    return;
  }

  if (strcmp(type, "REQUEST") == 0) {
    printf("\n  [RA] REQUEST from %s (ts=%d)\n> ", name, sender_ts);
    fflush(stdout);

    int peer_idx = -1;
    char peer_ip[16] = "127.0.0.1";

    pthread_mutex_lock(&peer_mutex);
    for (int i = 0; i < peer_count; i++) {
      if (peers[i].port == sender_port) {
        peer_idx = i;
        strncpy(peer_ip, peers[i].ip, 15);
        break;
      }
    }
    pthread_mutex_unlock(&peer_mutex);

    if (peer_idx < 0)
      return;

    int should_defer = 0;

    pthread_mutex_lock(&ra_mutex);
    if (wanting) {

      if (my_ts < sender_ts) {
        should_defer = 1;
      } else if (my_ts == sender_ts && my_port < sender_port) {
        should_defer = 1;
      }

    }

    if (should_defer) {
      deferred[peer_idx] = 1;
      printf("  [RA] Deferred reply to %s\n> ", name);
      fflush(stdout);
    }
    pthread_mutex_unlock(&ra_mutex);

    if (!should_defer) {
      int ts = clock_tick();
      send_msg(peer_ip, sender_port, "REPLY", ts, "");
      printf("  [RA] Sent REPLY to %s\n> ", name);
      fflush(stdout);
    }
    return;
  }

  if (strcmp(type, "REPLY") == 0) {
    printf("\n  [RA] REPLY from %s\n> ", name);
    fflush(stdout);

    pthread_mutex_lock(&ra_mutex);
    if (wanting) {
      reply_count++;

      pthread_cond_signal(&ra_cond);
    }
    pthread_mutex_unlock(&ra_mutex);
    return;
  }
}

static void *client_handler(void *arg) {
  int fd = *(int *)arg;
  free(arg);

  char client_ip[16] = "127.0.0.1";
  struct sockaddr_in addr;
  socklen_t addr_len = sizeof(addr);
  if (getpeername(fd, (struct sockaddr *)&addr, &addr_len) == 0) {
    inet_ntop(AF_INET, &addr.sin_addr, client_ip, sizeof(client_ip));
  }

  char buf[BUF_SIZE];
  int n = read(fd, buf, sizeof(buf) - 1);
  if (n > 0) {
    buf[n] = '\0';
    handle_message(buf, client_ip);
  }

  close(fd);
  return NULL;
}

static void *server_thread(void *arg) {
  int server_fd = *(int *)arg;

  while (1) {

    struct sockaddr_in client_addr;
    socklen_t addr_len = sizeof(client_addr);
    int client_fd =
        accept(server_fd, (struct sockaddr *)&client_addr, &addr_len);
    if (client_fd < 0)
      continue;

    int *fd_copy = malloc(sizeof(int));
    if (!fd_copy) {
      close(client_fd);
      continue;
    }
    *fd_copy = client_fd;

    pthread_t tid;
    if (pthread_create(&tid, NULL, client_handler, fd_copy) == 0) {
      pthread_detach(tid);
    } else {
      free(fd_copy);
      close(client_fd);
    }
  }
  return NULL;
}

static void do_ricart_agrawala(void) {

  pthread_mutex_lock(&peer_mutex);
  int total = peer_count;
  pthread_mutex_unlock(&peer_mutex);

  if (total == 0) {
    printf("  No peers known. Entering CS directly.\n");
    goto enter_cs;
  }

  int ts = clock_tick();

  pthread_mutex_lock(&ra_mutex);
  wanting = 1;
  my_ts = ts;
  reply_count = 0;
  memset(deferred, 0, sizeof(deferred));
  pthread_mutex_unlock(&ra_mutex);

  printf("  Sending REQUEST (ts=%d) to %d peer(s)...\n", ts, total);

  int reached = send_all("REQUEST", ts, "");
  int missed = total - reached;

  pthread_mutex_lock(&ra_mutex);
  reply_count += missed;

  while (reply_count < total) {

    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 30;

    int ret = pthread_cond_timedwait(&ra_cond, &ra_mutex, &deadline);
    if (ret == ETIMEDOUT) {
      printf("  Timeout! Got %d/%d replies. Going ahead.\n", reply_count,
             total);
      break;
    }
  }
  if (reply_count >= total)
    printf("  All %d REPLY(s) received!\n", total);
  pthread_mutex_unlock(&ra_mutex);

enter_cs:
  printf("\n  *** ENTERING CRITICAL SECTION ***\n");

  FILE *f = fopen(SHARED_FILE, "a");
  if (f) {
    time_t now = time(NULL);
    char timebuf[32];
    strftime(timebuf, sizeof(timebuf), "%H:%M:%S", localtime(&now));

    fprintf(f, "[%s] %s (port %d) wrote here (ts=%d)\n", timebuf, my_name,
            my_port, my_ts);
    fclose(f);
    printf("  Wrote to %s\n", SHARED_FILE);
  } else {
    printf("  Error: cannot open %s\n", SHARED_FILE);
  }

  printf("  (Holding CS for 2 seconds...)\n");
  sleep(2);

  printf("  *** LEAVING CRITICAL SECTION ***\n");

  pthread_mutex_lock(&ra_mutex);
  wanting = 0;
  pthread_mutex_unlock(&ra_mutex);

  Peer to_reply[MAX_PEERS];
  int num_deferred = 0;

  pthread_mutex_lock(&peer_mutex);
  pthread_mutex_lock(&ra_mutex);
  for (int i = 0; i < peer_count; i++) {
    if (deferred[i]) {
      to_reply[num_deferred] = peers[i];
      num_deferred++;
      deferred[i] = 0;
    }
  }
  pthread_mutex_unlock(&ra_mutex);
  pthread_mutex_unlock(&peer_mutex);

  for (int i = 0; i < num_deferred; i++) {
    int rts = clock_tick();
    send_msg(to_reply[i].ip, to_reply[i].port, "REPLY", rts, "");
    printf("  Sent deferred REPLY to %s\n", to_reply[i].name);
  }
}

int main(void) {

  signal(SIGPIPE, SIG_IGN);

  printf("====================================\n");
  printf("  P2P Chat + Ricart-Agrawala\n");
  printf("====================================\n\n");

  char line[256];

  printf("Enter your username: ");
  fflush(stdout);
  if (!fgets(my_name, sizeof(my_name), stdin))
    return 1;
  my_name[strcspn(my_name, "\n")] = '\0';
  if (my_name[0] == '\0') {
    printf("Username cannot be empty!\n");
    return 1;
  }

  printf("Enter your port: ");
  fflush(stdout);
  if (!fgets(line, sizeof(line), stdin))
    return 1;
  my_port = atoi(line);
  if (my_port < 1 || my_port > 65535) {
    printf("Port must be between 1 and 65535!\n");
    return 1;
  }

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    perror("socket");
    return 1;
  }

  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(my_port);

  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("bind failed");
    return 1;
  }

  if (listen(server_fd, 10) < 0) {
    perror("listen failed");
    return 1;
  }

  pthread_t srv_tid;
  pthread_create(&srv_tid, NULL, server_thread, &server_fd);
  pthread_detach(srv_tid);

  printf("\nListening on port %d. Ready!\n", my_port);

  while (1) {
    printf("\n--- MENU ---\n");
    printf("1. Add peer\n");
    printf("2. Show peers\n");
    printf("3. Send message\n");
    printf("4. Request shared file (Ricart-Agrawala)\n");
    printf("5. Show Lamport clock\n");
    printf("6. View shared file\n");
    printf("7. Exit\n");
    printf("> ");
    fflush(stdout);

    if (!fgets(line, sizeof(line), stdin))
      break;
    int choice = atoi(line);

    switch (choice) {

    case 1: {
      if (peer_count >= MAX_PEERS) {
        printf("Peer list is full!\n");
        break;
      }

      char name[NAME_LEN], ip[16];
      int port;

      printf("Peer name: ");
      fflush(stdout);
      if (!fgets(name, sizeof(name), stdin))
        break;
      name[strcspn(name, "\n")] = '\0';

      printf("Peer IP [127.0.0.1]: ");
      fflush(stdout);
      if (!fgets(ip, sizeof(ip), stdin))
        break;
      ip[strcspn(ip, "\n")] = '\0';
      if (ip[0] == '\0')
        strcpy(ip, "127.0.0.1");

      printf("Peer port: ");
      fflush(stdout);
      if (!fgets(line, sizeof(line), stdin))
        break;
      port = atoi(line);

      if (port < 1 || port > 65535) {
        printf("Invalid port!\n");
        break;
      }

      pthread_mutex_lock(&peer_mutex);

      int exists = 0;
      for (int i = 0; i < peer_count; i++) {
        if (peers[i].port == port && strcmp(peers[i].ip, ip) == 0) {
          exists = 1;
          break;
        }
      }

      if (exists) {
        printf("This peer is already added!\n");
      } else {
        strncpy(peers[peer_count].name, name, NAME_LEN - 1);
        strncpy(peers[peer_count].ip, ip, 15);
        peers[peer_count].port = port;
        peer_count++;
        printf("Added %s (%s:%d)\n", name, ip, port);
      }
      pthread_mutex_unlock(&peer_mutex);

      int ts = clock_tick();
      if (send_msg(ip, port, "HELLO", ts, "") == 0) {
        printf("Handshake sent! %s connected back.\n", name);

        introduce_peers(name, ip, port);
      } else {
        printf("(Note: %s is not online yet, but will connect once active)\n",
               name);
      }
      break;
    }

    case 2:
      pthread_mutex_lock(&peer_mutex);
      if (peer_count == 0) {
        printf("No peers added yet.\n");
      } else {
        for (int i = 0; i < peer_count; i++)
          printf("  [%d] %s  (%s:%d)\n", i, peers[i].name, peers[i].ip,
                 peers[i].port);
      }
      pthread_mutex_unlock(&peer_mutex);
      break;

    case 3: {
      pthread_mutex_lock(&peer_mutex);
      if (peer_count == 0) {
        printf("No peers to chat with!\n");
        pthread_mutex_unlock(&peer_mutex);
        break;
      }
      for (int i = 0; i < peer_count; i++)
        printf("  [%d] %s\n", i, peers[i].name);
      pthread_mutex_unlock(&peer_mutex);

      printf("Peer number (-1 to send to all): ");
      fflush(stdout);
      if (!fgets(line, sizeof(line), stdin))
        break;
      int idx = atoi(line);

      printf("Message: ");
      fflush(stdout);
      if (!fgets(line, sizeof(line), stdin))
        break;
      line[strcspn(line, "\n")] = '\0';
      if (line[0] == '\0') {
        printf("Empty message!\n");
        break;
      }

      int ts = clock_tick();

      if (idx == -1) {

        int r = send_all("CHAT", ts, line);
        printf("Sent to %d peer(s), ts=%d\n", r, ts);
      } else {

        pthread_mutex_lock(&peer_mutex);
        if (idx < 0 || idx >= peer_count) {
          printf("Invalid peer number!\n");
          pthread_mutex_unlock(&peer_mutex);
          break;
        }
        Peer p = peers[idx];
        pthread_mutex_unlock(&peer_mutex);

        if (send_msg(p.ip, p.port, "CHAT", ts, line) < 0)
          printf("%s is unreachable!\n", p.name);
        else
          printf("Sent to %s, ts=%d\n", p.name, ts);
      }
      break;
    }

    case 4:
      do_ricart_agrawala();
      break;

    case 5:
      pthread_mutex_lock(&clock_mutex);
      printf("Lamport clock = %d\n", lclock);
      pthread_mutex_unlock(&clock_mutex);
      break;

    case 6: {
      FILE *f = fopen(SHARED_FILE, "r");
      if (!f) {
        printf("File doesn't exist yet.\n");
      } else {
        printf("--- %s ---\n", SHARED_FILE);
        char fbuf[256];
        while (fgets(fbuf, sizeof(fbuf), f))
          printf("  %s", fbuf);
        printf("--- end ---\n");
        fclose(f);
      }
      break;
    }

    case 7:
      printf("Goodbye!\n");
      exit(0);

    default:
      printf("Please enter 1-7.\n");
    }
  }
  return 0;
}
