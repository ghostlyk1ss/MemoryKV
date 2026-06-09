#include <iostream>
#include <sys/socket.h> // Socket库
#include <netinet/in.h> // 互联网地址族
#include <unistd.h>     // 系统调用库

int main() {
   
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);

    // 2. 给大门挂个牌子（绑定 IP 和 端口：127.0.0.1:8888）
    struct sockaddr_in address;
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY; // 监听所有网卡
    address.sin_port = htons(8888);      // 端口号

    bind(server_fd, (struct sockaddr*)&address, sizeof(address));

    // 3. 开始营业 (Listen)
    listen(server_fd, 5);
    std::cout << "服务器已启动，等待连接（端口 8888）..." << std::endl;

    // 4. 等待客人推门 (Accept) —— 这一行会卡住，直到有人连接
    int addrlen = sizeof(address);
    int new_socket = accept(server_fd, (struct sockaddr*)&address, (socklen_t*)&addrlen);

    std::cout << "有新客人连进来了！" << std::endl;

    // 5. 简单回一句招呼
    char buffer[1024] = {0};
    read(new_socket, buffer, 1024);
    std::cout << "收到消息: " << buffer << std::endl;

    send(new_socket, "Hello from C++ KV DB", 20, 0);

    close(new_socket);
    close(server_fd);
    return 0;
}