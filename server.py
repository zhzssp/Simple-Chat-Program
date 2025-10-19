"""使用线程池处理多个客户端连接的情况"""
import socket
from concurrent.futures import ThreadPoolExecutor
import time
import signal
import threading

MAX_WORKERS = 5  # 最大线程数
MAX_CONNECTIONS = 6  # 最大连接数

class Server:
    def __init__(self):
        self.clients = {}
        self.isActive = {}
        self.running = True
        self.conn_num = 0
        self.executor = None
        
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # 0.0.0.0 --> 绑定到可用的网络接口
        self.server.bind(("0.0.0.0", 8888))  
        self.server.listen(MAX_CONNECTIONS)  
        self.server.settimeout(0.5)
        
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        print(f"\n[服务器] 接收到中断信号{signum}")
        self.running = False
        self.shutdown()
        
    # 处理客户端请求的线程
    def handle_client(self, client_socket, client_address, username):
        self.isActive[username] = True
        print(f"[新客户端连接] {client_address} (用户名：{username})")
        self.clients[username] = client_socket
        client_socket.send(f"用户 {username} 成功登录".encode("utf-8"))
        # 设置客户端socket超时
        client_socket.settimeout(1.0)  
            
        try:
            while self.running:  
                try:
                    message = client_socket.recv(1024).decode("utf-8")
                    # 客户端关闭连接
                    if not message:
                        break  
                    if(message == "__ping__"):
                        continue
                    print(f"[接收到来自 {client_address} 的信息] {message}")
                    
                    if ":" in message:
                        target_username, msg = message.split(":", 1)
                        if target_username.lower() == 'all':
                            print(f"[用户 {username} 发送全体通知] {msg}")
                            self.broadcast_message(msg, username)
                        else:
                            if target_username in self.clients:
                                print(f"[{username} 向 {target_username} 发送消息] {msg}")
                                self.send_message_to_user(target_username, msg, username)
                            else:
                                self.clients[username].send(f"发送目标 {target_username} 不存在".encode("utf-8"))
                    else:
                        print(f"[错误] {username} 消息格式错误，应为 receiver:message")
                        self.clients[username].send(f"消息格式错误，应为 receiver:message")
                except socket.timeout:
                    continue
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            print("[错误] 与客户端的连接中断")
            pass
        finally:
            print(f"[断开连接] 客户端 {client_address} (用户名：{username}) 连接中断")
            # 清理连接
            if username in self.clients:
                del self.clients[username]
            self.conn_num = max(0, self.conn_num - 1)  # 减少连接计数
            client_socket.close()
            self.isActive[username] = False
            
    # 发送消息给指定的客户端
    def send_message_to_user(self, target_username, message, sender_username):
        try:
            msg_to_send = f"[{sender_username} 说] {message}"
            self.clients[target_username].send(msg_to_send.encode("utf-8"))
        except:
            print(f"[错误] 无法发送消息给 {target_username}")
            
    def broadcast_message(self, message, sender_username):
        for username, socket in self.clients.items():
            if username != sender_username:
                try:
                    socket.send(f"[{sender_username} 发出公告] {message}".encode("utf-8"))
                except:
                    print(f"[错误] {username} 公告发出失败")

    def start_server(self):
        print("服务器启动，等待客户端连接...")
        print("按 CTRL+C 可以退出服务器")

        try:
            # 不使用with
            self.executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
            while self.running:
                try:
                    # 阻塞式系统调用 --> 设置timeout以检测键盘中断
                    client_socket, client_address = self.server.accept() 
                    username = client_socket.recv(1024).decode("utf-8")
                    if username in self.isActive and self.isActive[username]:
                        client_socket.send("------------- 用户已登录，断开连接 -------------".encode("utf-8"))
                        client_socket.close()
                        print(f"[拒绝连接] 用户 {username} 已登录")
                        continue
                    if self.conn_num >= MAX_WORKERS:
                        client_socket.send("------------- 服务器繁忙，断开连接 --------------".encode("utf-8"))
                        client_socket.close()
                        print(f"[拒绝连接] 服务器繁忙，无法接受用户 {username} 新连接")
                        continue
                    client_socket.send("连接成功，可以输入消息进行聊天啦!".encode("utf-8"))
                    self.conn_num += 1
                    self.executor.submit(self.handle_client, client_socket, client_address, username)
                except socket.timeout:
                    continue
        except (ConnectionResetError, BrokenPipeError):
            print("\n[服务器] 与客户端连接中断，正在关闭服务器...")
        finally:
            print("------------ 服务器已安全退出 ------------")
                
    def shutdown(self):
        # 强制关闭所有连接
        for _, socket in list(self.clients.items()):
            try:
                socket.send("[服务器] 关闭连接...".encode("utf-8"))
                socket.close()
            except:
                pass
        self.clients.clear()

        # 关闭线程池 --> 非常重要!!!
        if self.executor:
            print("[服务器] 正在关闭线程池...")
            self.executor.shutdown(wait=False)  
            
        # 关闭服务器socket
        if self.server:
            self.server.close()
            
        print("[服务器] 所有资源已释放")

if __name__ == "__main__":
    server_instance = Server()
    server_instance.start_server()
