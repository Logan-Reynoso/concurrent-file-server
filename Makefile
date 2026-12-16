CFLAGS ?= -O2 -g
.PHONY: test clean
filed: filed.c
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra -Werror -pthread $(LDFLAGS) $< -o $@
test: filed
	python3 test_http.py
clean:
	rm -f filed
