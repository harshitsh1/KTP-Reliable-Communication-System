# Mini Project 1 — KTP Socket
# Member 1: Harshit Singhal  23CS10025

SHELL  := /bin/sh
CC     := gcc
CFLAGS := -Wall -g -I.
LFLAGS := -L. -lksocket -lpthread

LIB    := libksocket.a
OBJ    := ksocket.o

# Default IPs and ports for quick testing
SRC_IP  := 127.0.0.1
DST_IP  := 127.0.0.1
PORT1   := 5000
PORT2   := 5001




all: library init users

# Build the static library from ksocket.c
library: $(LIB)

$(LIB): $(OBJ)
	ar rcs $@ $^

$(OBJ): ksocket.c ksocket.h
	$(CC) $(CFLAGS) -c ksocket.c -o $(OBJ)

# Build the init daemon
init: library initksocket.c ksocket.h
	$(CC) $(CFLAGS) -o initk initksocket.c $(LFLAGS)

# Build user1 (sender) and user2 (receiver)
users: library user1.c user2.c ksocket.h
	$(CC) $(CFLAGS) -o user1 user1.c $(LFLAGS)
	$(CC) $(CFLAGS) -o user2 user2.c $(LFLAGS)


# Convenience run targets 
runinit: init
	./initk

runusers: users
	@echo "Run these in separate terminals:"
	@echo "  ./user2 output.txt $(DST_IP) $(PORT2) $(SRC_IP) $(PORT1)"
	@echo "  ./user1 input.txt  $(SRC_IP) $(PORT1) $(DST_IP) $(PORT2)"

clean:
	$(RM) $(OBJ) initk user1 user2 received*.txt output.txt

deepclean: clean
	$(RM) $(LIB)

