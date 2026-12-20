CXXFLAGS = -std=c++11 -Wall -Wextra -pedantic -g
BUILD_DIR = build
COMMON_SRC = socket_io.cpp file_transfer.cpp
COMMON_HDR = socket_io.h file_transfer.h
export FILE OUT

.PHONY: all run-server run-client send-file download

all: $(BUILD_DIR)/server $(BUILD_DIR)/client

$(BUILD_DIR):
	mkdir -p "$@"

$(BUILD_DIR)/server: server.cpp thread_pool.cpp thread_pool.h $(COMMON_SRC) $(COMMON_HDR) | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) -pthread server.cpp thread_pool.cpp $(COMMON_SRC) -o "$@"

$(BUILD_DIR)/client: client.cpp $(COMMON_SRC) $(COMMON_HDR) | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) -pthread client.cpp $(COMMON_SRC) -o "$@"

run-server: $(BUILD_DIR)/server
	"$(BUILD_DIR)/server"

run-client: $(BUILD_DIR)/client
	"$(BUILD_DIR)/client"

send-file: $(BUILD_DIR)/server
	"$(BUILD_DIR)/server" --send-file "$$FILE"

download: $(BUILD_DIR)/client
	"$(BUILD_DIR)/client" --download "$$OUT"
