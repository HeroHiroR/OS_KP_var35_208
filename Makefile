CC      = gcc
CFLAGS  = -Wall -Wextra -g
LDFLAGS = -pthread
LDLIBS  = -lcjson

TARGET  = KP
SRCS    = main.c parser.c engine.c
OBJS    = $(SRCS:.c=.o)
HDRS    = dag.h

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(LDFLAGS) $(OBJS) -o $(TARGET) $(LDLIBS)

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c $< -o $@

clean:
	rm -f $(OBJS) $(TARGET)

.PHONY: all clean