import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.bind(("127.0.0.1", 9005))
server_socket.listen(5)

print("[TCP SERVER] server is listening on 127.0.0.1:9005")

while True:
    client_socket, client_address = server_socket.accept()
    print(f"[TCP SERVER] connection accepted from {client_address}")

    data = client_socket.recv(1024)
    if data:
        message = data.decode('utf-8')
        print(f"[TCP SERVER] Received message: {message}")
    client_socket.close()
    print("[TCP SERVER] Connection closed. Waiting for next message...\n")