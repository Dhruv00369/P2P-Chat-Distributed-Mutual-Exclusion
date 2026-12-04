CFLAGS ?= -O2 -Wall -Wextra

.PHONY: all clean

all: socket_programming

socket_programming: socket_programming.c
	$(CC) $(CPPFLAGS) $(CFLAGS) -pthread $(LDFLAGS) -o $@ $< $(LDLIBS)

clean:
	$(RM) socket_programming
