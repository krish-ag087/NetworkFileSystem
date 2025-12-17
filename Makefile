# Makefile for LangOS Project (Both Members)

# Compiler
CC = gcc

# Compiler flags:
# -g: Add debug information
# -Wall: Enable all warnings
# -pthread: Link the pthreads library
CFLAGS = -g -Wall -pthread

# List of all executables to build
TARGETS = name_server storage_server client

# Default rule: build all targets
all: $(TARGETS)

# Rule to build Member A's Name Server
name_server: name_server.c common.h
	$(CC) $(CFLAGS) -o name_server name_server.c

# Rule to build Member B's Storage Server
storage_server: storage_server.c common.h
	$(CC) $(CFLAGS) -o storage_server storage_server.c

# Rule to build Member B's Client
client: client.c common.h
	$(CC) $(CFLAGS) -o client client.c

# Rule to clean up build files
clean:
	rm -f $(TARGETS) *.o