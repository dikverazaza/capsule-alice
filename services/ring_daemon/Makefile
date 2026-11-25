CC ?= zig cc -target aarch64-linux-musl
CFLAGS ?= -O2 -Wall

all: ring_daemon ring_daemon_base

ring_daemon: ring_daemon.c
	$(CC) $(CFLAGS) ring_daemon.c -o ring_daemon -lpthread -lm

ring_daemon_base: ring_daemon.c
	$(CC) $(CFLAGS) -DBASE_CAPSULE ring_daemon.c -o ring_daemon_base -lpthread -lm

clean:
	rm -f ring_daemon ring_daemon_base
