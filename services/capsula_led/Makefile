CC ?= zig cc -target aarch64-linux-musl
CFLAGS ?= -O2 -Wall -s

all: capsula-led

capsula-led: ledctl.c
	$(CC) $(CFLAGS) ledctl.c -o capsula-led

clean:
	rm -f capsula-led
