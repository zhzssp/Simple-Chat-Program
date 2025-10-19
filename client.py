import socket
import threading 
import sys
import time
import os
import signal

class Client:
    def __init__(self):
        self.username = ""
        self.received_message_path = ""
        self.connected = True
        self.client = None
    
    def start_client(self):
        username = input("请输入您的用户名> ")
        self.username = username
        self.received_message_path = f"{username}.txt"
        
        self.client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            # 此时已经算是登录了
            self.client.connect(("127.0.0.1", 8888)) 
        except ConnectionRefusedError:
            print("无法连接到服务器，请重新尝试!")
            return
        
        message = ""
        
        # --- 单开一个线程持续接收服务器消息 ---
        def receive_messages():
            if os.path.exists(self.received_message_path):
                self.received_message_path = self.received_message_path + ".second-loggin"
            # 清空旧文件
            with open(self.received_message_path, 'w', encoding="utf-8") as f:
                f.write("---------- 开始接收消息 -----------\n")
            with open(self.received_message_path, 'a', encoding="utf-8") as f:
                while True:
                    try:
                        response = self.client.recv(1024).decode("utf-8")
                        if not response:
                            break
                        else:
                            f.write(f"[收到消息] {response}\n")
                            # 需要将缓冲区刷新才能够即时写入！！！
                            f.flush()
                    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
                        f.write("与服务器的连接已断开!\n")
                        f.write("----------- 客户端异常关闭 -----------")
                        f.flush()
                        break
            sys.exit(0)
        
        self.client.send(username.encode("utf-8"))
        loggin_message = self.client.recv(1024).decode("utf-8")
        if "成功" in loggin_message:
            time.sleep(0.5)
            print(loggin_message)
        else:
            time.sleep(0.5)
            print(loggin_message)
            self.connected = False
            self.client.close()
            return
        threading.Thread(target=receive_messages, daemon=True).start()
        threading.Thread(target=self.connection_test, daemon=True).start()
        print("可以使用 CTRL+C 或者输入 exit 退出客户端...")

        while self.connected:
            try:
                message = input("请输入内容> ")
                # 如果输入"exit"，退出聊天
                if message.lower() == "exit":
                    print("---------- 客户端已成功退出 -----------")  
                    break

                recipient = input("请输入接收者> ")
                message_to_send = f"{recipient}:{message}"
                
                self.client.send(message_to_send.encode("utf-8"))
                print("------------ 消息发送成功 -------------")
                    
            except KeyboardInterrupt:
                print("\n---------- 客户端已成功退出 -----------")  
                break

        self.client.close()
    
    def connection_test(self):
        while self.connected:
            try:
                self.client.send(b"__ping__")  
            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
                print("\n--------- 与服务端连接中断, 客户端异常关闭 ----------")
                self.connected = False
                os.kill(os.getpid(), signal.SIGINT)
                break
            time.sleep(2)
        sys.exit(0)

if __name__ == "__main__":
    client = Client()
    client.start_client()
