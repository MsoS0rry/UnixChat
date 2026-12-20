# UnixChat

UnixChat 是一个在 Linux 终端运行的多人聊天室。同一台 Ubuntu 机器上可以打开多个客户端一起聊天。

## 编译

在 Ubuntu 上安装 `g++` 和 `make`，然后进入包含 `Makefile` 的项目目录，执行：

```bash
make
```

## 运行和测试

打开三个终端，都进入项目目录。

1. 在第一个终端执行 `make run-server`，看到 `Listening on 127.0.0.1:9000` 后保持服务器运行。
2. 在第二、第三个终端各执行一次 `make run-client`，等两个客户端都显示 `Connected as user...`。
3. 在第二个终端输入 `hello` 并回车，第三个终端应收到这条消息。再从第三个终端发一条，检查第二个终端能否收到。

客户端输入 `/quit` 退出。测试结束后，在服务器终端按 `Ctrl+C` 停止服务。
