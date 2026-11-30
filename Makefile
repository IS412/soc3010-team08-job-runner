CC ?= cc
CFLAGS ?= -O2 -g -Wall -Wextra -Wpedantic
THREADS = -pthread

.PHONY: all clean check
all: server worker client

server: src/server.c src/net.c src/net.h src/journal.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(THREADS) $(LDFLAGS) -o $@ src/server.c src/net.c $(LDLIBS)
worker: src/worker.c src/net.c src/net.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(THREADS) $(LDFLAGS) -o $@ src/worker.c src/net.c $(LDLIBS)
client: src/client.c src/net.c src/net.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/client.c src/net.c $(LDLIBS)

check: all
	bash tests/check.sh

clean:
	rm -f server worker client
