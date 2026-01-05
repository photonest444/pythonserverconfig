#!/usr/bin/env python3
"""
=============================================================================
TCP Socket Communication Module
=============================================================================
A simple yet powerful module for TCP socket communication.

Features:
- Create and manage TCP server
- Connect to server as client  
- Send/receive messages
- Support multiple client connections
- Callback-based event handling
- Thread-safe operations

Author: Assistant
Version: 1.0.0
=============================================================================
"""

import socket
import threading
import time
from typing import Callable, Optional, Dict, List, Tuple
from datetime import datetime


# =============================================================================
# SERVER CLASS
# =============================================================================

class TCPServer:
    """
    TCP Server class for handling multiple client connections.
    
    Usage:
        server = TCPServer(host='localhost', port=5000)
        server.on_message = lambda client_id, msg: print(f"Got: {msg}")
        server.start()
    """
    
    def __init__(self, host: str = 'localhost', port: int = 5000, 
                 max_connections: int = 10, buffer_size: int = 4096):
        """
        Initialize the TCP Server.
        
        Args:
            host: Server host address
            port: Server port number
            max_connections: Maximum number of pending connections
            buffer_size: Buffer size for receiving data
        """
        self.host = host
        self.port = port
        self.max_connections = max_connections
        self.buffer_size = buffer_size
        
        # Socket and state
        self._socket: Optional[socket.socket] = None
        self._running = False
        self._clients: Dict[int, Tuple[socket.socket, Tuple[str, int]]] = {}
        self._client_counter = 0
        self._lock = threading.Lock()
        
        # Callbacks (user can set these)
        self.on_message: Optional[Callable[[int, str], None]] = None
        self.on_connect: Optional[Callable[[int, Tuple[str, int]], None]] = None
        self.on_disconnect: Optional[Callable[[int], None]] = None
        self.on_error: Optional[Callable[[Exception], None]] = None
    
    def start(self) -> bool:
        """
        Start the server and begin accepting connections.
        
        Returns:
            True if server started successfully, False otherwise
        """
        try:
            self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._socket.bind((self.host, self.port))
            self._socket.listen(self.max_connections)
            self._running = True
            
            # Start acceptor thread
            acceptor = threading.Thread(target=self._accept_loop, daemon=True)
            acceptor.start()
            
            self._log(f"Server started on {self.host}:{self.port}")
            return True
            
        except Exception as e:
            self._handle_error(e)
            return False
    
    def stop(self):
        """Stop the server and disconnect all clients."""
        self._running = False
        
        # Close all client connections
        with self._lock:
            for client_id in list(self._clients.keys()):
                self._close_client(client_id)
        
        # Close server socket
        if self._socket:
            try:
                self._socket.close()
            except:
                pass
            self._socket = None
        
        self._log("Server stopped")
    
    def send_to_client(self, client_id: int, message: str) -> bool:
        """
        Send a message to a specific client.
        
        Args:
            client_id: Target client ID
            message: Message to send
            
        Returns:
            True if sent successfully, False otherwise
        """
        with self._lock:
            if client_id not in self._clients:
                return False
            
            try:
                client_socket = self._clients[client_id][0]
                data = (message + '\n').encode('utf-8')
                client_socket.sendall(data)
                self._log(f"Sent to client {client_id}: {message[:50]}...")
                return True
            except Exception as e:
                self._handle_error(e)
                return False
    
    def broadcast(self, message: str, exclude: Optional[List[int]] = None):
        """
        Send a message to all connected clients.
        
        Args:
            message: Message to broadcast
            exclude: List of client IDs to exclude
        """
        exclude = exclude or []
        with self._lock:
            client_ids = list(self._clients.keys())
        
        for client_id in client_ids:
            if client_id not in exclude:
                self.send_to_client(client_id, message)
    
    def get_clients(self) -> Dict[int, Tuple[str, int]]:
        """
        Get dictionary of connected clients.
        
        Returns:
            Dict mapping client_id to (host, port) tuple
        """
        with self._lock:
            return {
                cid: addr 
                for cid, (_, addr) in self._clients.items()
            }
    
    def disconnect_client(self, client_id: int):
        """Forcefully disconnect a client."""
        with self._lock:
            self._close_client(client_id)
    
    @property
    def is_running(self) -> bool:
        """Check if server is running."""
        return self._running
    
    @property
    def client_count(self) -> int:
        """Get number of connected clients."""
        with self._lock:
            return len(self._clients)
    
    # -------------------------------------------------------------------------
    # Private Methods
    # -------------------------------------------------------------------------
    
    def _accept_loop(self):
        """Accept incoming connections in a loop."""
        while self._running:
            try:
                self._socket.settimeout(1.0)
                try:
                    client_socket, address = self._socket.accept()
                except socket.timeout:
                    continue
                
                # Register new client
                with self._lock:
                    self._client_counter += 1
                    client_id = self._client_counter
                    self._clients[client_id] = (client_socket, address)
                
                self._log(f"Client {client_id} connected from {address}")
                
                # Notify callback
                if self.on_connect:
                    try:
                        self.on_connect(client_id, address)
                    except Exception as e:
                        self._handle_error(e)
                
                # Start handler thread for this client
                handler = threading.Thread(
                    target=self._client_handler,
                    args=(client_id, client_socket),
                    daemon=True
                )
                handler.start()
                
            except Exception as e:
                if self._running:
                    self._handle_error(e)
    
    def _client_handler(self, client_id: int, client_socket: socket.socket):
        """Handle messages from a specific client."""
        buffer = ""
        
        while self._running:
            try:
                client_socket.settimeout(1.0)
                try:
                    data = client_socket.recv(self.buffer_size)
                except socket.timeout:
                    continue
                
                if not data:
                    break  # Client disconnected
                
                buffer += data.decode('utf-8')
                
                # Process complete messages (newline-delimited)
                while '\n' in buffer:
                    message, buffer = buffer.split('\n', 1)
                    if message:
                        self._log(f"Received from client {client_id}: {message[:50]}...")
                        if self.on_message:
                            try:
                                self.on_message(client_id, message)
                            except Exception as e:
                                self._handle_error(e)
                                
            except Exception as e:
                if self._running:
                    self._handle_error(e)
                break
        
        # Client disconnected
        with self._lock:
            self._close_client(client_id)
    
    def _close_client(self, client_id: int):
        """Close a client connection (must be called with lock held)."""
        if client_id in self._clients:
            client_socket, _ = self._clients[client_id]
            try:
                client_socket.close()
            except:
                pass
            del self._clients[client_id]
            
            self._log(f"Client {client_id} disconnected")
            
            if self.on_disconnect:
                try:
                    self.on_disconnect(client_id)
                except Exception as e:
                    self._handle_error(e)
    
    def _handle_error(self, error: Exception):
        """Handle an error."""
        if self.on_error:
            self.on_error(error)
        else:
            self._log(f"ERROR: {error}")
    
    def _log(self, message: str):
        """Log a message with timestamp."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        print(f"[{timestamp}] [SERVER] {message}")


# =============================================================================
# CLIENT CLASS
# =============================================================================

class TCPClient:
    """
    TCP Client class for connecting to a server.
    
    Usage:
        client = TCPClient(host='localhost', port=5000)
        client.on_message = lambda msg: print(f"Got: {msg}")
        client.connect()
        client.send("Hello!")
    """
    
    def __init__(self, host: str = 'localhost', port: int = 5000,
                 buffer_size: int = 4096, auto_reconnect: bool = False):
        """
        Initialize the TCP Client.
        
        Args:
            host: Server host address
            port: Server port number
            buffer_size: Buffer size for receiving data
            auto_reconnect: Whether to auto-reconnect on disconnect
        """
        self.host = host
        self.port = port
        self.buffer_size = buffer_size
        self.auto_reconnect = auto_reconnect
        self.reconnect_delay = 5.0
        
        # Socket and state
        self._socket: Optional[socket.socket] = None
        self._connected = False
        self._lock = threading.Lock()
        
        # Callbacks
        self.on_message: Optional[Callable[[str], None]] = None
        self.on_connect: Optional[Callable[[], None]] = None
        self.on_disconnect: Optional[Callable[[], None]] = None
        self.on_error: Optional[Callable[[Exception], None]] = None
    
    def connect(self, timeout: float = 10.0) -> bool:
        """
        Connect to the server.
        
        Args:
            timeout: Connection timeout in seconds
            
        Returns:
            True if connected successfully, False otherwise
        """
        try:
            self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._socket.settimeout(timeout)
            self._socket.connect((self.host, self.port))
            self._connected = True
            
            # Start receiver thread
            receiver = threading.Thread(target=self._receive_loop, daemon=True)
            receiver.start()
            
            self._log(f"Connected to {self.host}:{self.port}")
            
            if self.on_connect:
                try:
                    self.on_connect()
                except Exception as e:
                    self._handle_error(e)
            
            return True
            
        except Exception as e:
            self._handle_error(e)
            return False
    
    def disconnect(self):
        """Disconnect from the server."""
        self._connected = False
        
        if self._socket:
            try:
                self._socket.close()
            except:
                pass
            self._socket = None
        
        self._log("Disconnected")
    
    def send(self, message: str) -> bool:
        """
        Send a message to the server.
        
        Args:
            message: Message to send
            
        Returns:
            True if sent successfully, False otherwise
        """
        if not self._connected or not self._socket:
            self._log("Cannot send: not connected")
            return False
        
        try:
            with self._lock:
                data = (message + '\n').encode('utf-8')
                self._socket.sendall(data)
            self._log(f"Sent: {message[:50]}...")
            return True
        except Exception as e:
            self._handle_error(e)
            return False
    
    @property
    def is_connected(self) -> bool:
        """Check if connected to server."""
        return self._connected
    
    # -------------------------------------------------------------------------
    # Private Methods
    # -------------------------------------------------------------------------
    
    def _receive_loop(self):
        """Receive messages from server in a loop."""
        buffer = ""
        
        while self._connected:
            try:
                self._socket.settimeout(1.0)
                try:
                    data = self._socket.recv(self.buffer_size)
                except socket.timeout:
                    continue
                
                if not data:
                    break  # Server disconnected
                
                buffer += data.decode('utf-8')
                
                # Process complete messages
                while '\n' in buffer:
                    message, buffer = buffer.split('\n', 1)
                    if message:
                        self._log(f"Received: {message[:50]}...")
                        if self.on_message:
                            try:
                                self.on_message(message)
                            except Exception as e:
                                self._handle_error(e)
                                
            except Exception as e:
                if self._connected:
                    self._handle_error(e)
                break
        
        # Disconnected
        was_connected = self._connected
        self._connected = False
        
        if self._socket:
            try:
                self._socket.close()
            except:
                pass
            self._socket = None
        
        if was_connected:
            self._log("Lost connection to server")
            if self.on_disconnect:
                try:
                    self.on_disconnect()
                except Exception as e:
                    self._handle_error(e)
            
            # Auto-reconnect if enabled
            if self.auto_reconnect:
                self._reconnect_loop()
    
    def _reconnect_loop(self):
        """Try to reconnect to server."""
        while self.auto_reconnect and not self._connected:
            self._log(f"Reconnecting in {self.reconnect_delay} seconds...")
            time.sleep(self.reconnect_delay)
            if self.connect():
                break
    
    def _handle_error(self, error: Exception):
        """Handle an error."""
        if self.on_error:
            self.on_error(error)
        else:
            self._log(f"ERROR: {error}")
    
    def _log(self, message: str):
        """Log a message with timestamp."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        print(f"[{timestamp}] [CLIENT] {message}")


# =============================================================================
# EXAMPLE USAGE
# =============================================================================

def run_server_example():
    """
    Example: Run a simple chat server.
    """
    print("=" * 60)
    print("CHAT SERVER EXAMPLE")
    print("=" * 60)
    
    # Create server
    server = TCPServer(host='127.0.0.1', port=5555)
    
    # Define event handlers
    def on_client_connected(client_id: int, address: Tuple[str, int]):
        print(f"\n>>> Client #{client_id} joined from {address}")
        server.send_to_client(client_id, f"Welcome! You are client #{client_id}")
        server.broadcast(f"[SYSTEM] Client #{client_id} has joined the chat!", 
                        exclude=[client_id])
    
    def on_message_received(client_id: int, message: str):
        print(f"\n>>> Client #{client_id}: {message}")
        # Echo back to sender
        server.send_to_client(client_id, f"[ECHO] {message}")
        # Broadcast to others
        server.broadcast(f"[Client #{client_id}] {message}", exclude=[client_id])
    
    def on_client_disconnected(client_id: int):
        print(f"\n>>> Client #{client_id} left")
        server.broadcast(f"[SYSTEM] Client #{client_id} has left the chat")
    
    # Set callbacks
    server.on_connect = on_client_connected
    server.on_message = on_message_received
    server.on_disconnect = on_client_disconnected
    
    # Start server
    if not server.start():
        print("Failed to start server!")
        return
    
    # Command interface
    print("\n" + "-" * 40)
    print("SERVER COMMANDS:")
    print("  send <id> <msg>  - Send to specific client")
    print("  broadcast <msg>  - Send to all clients")
    print("  list             - Show connected clients")
    print("  kick <id>        - Disconnect client")
    print("  quit             - Stop server")
    print("-" * 40 + "\n")
    
    try:
        while server.is_running:
            try:
                cmd_input = input()
            except EOFError:
                break
                
            parts = cmd_input.strip().split(' ', 2)
            command = parts[0].lower() if parts else ''
            
            if command == 'quit':
                break
                
            elif command == 'list':
                clients = server.get_clients()
                if clients:
                    print("\nConnected clients:")
                    for cid, addr in clients.items():
                        print(f"  #{cid}: {addr}")
                else:
                    print("\nNo clients connected")
                    
            elif command == 'send' and len(parts) >= 3:
                try:
                    client_id = int(parts[1])
                    message = parts[2]
                    if server.send_to_client(client_id, f"[SERVER] {message}"):
                        print(f"Message sent to client #{client_id}")
                    else:
                        print(f"Client #{client_id} not found")
                except ValueError:
                    print("Invalid client ID")
                    
            elif command == 'broadcast' and len(parts) >= 2:
                message = ' '.join(parts[1:])
                server.broadcast(f"[SERVER] {message}")
                print("Message broadcasted to all clients")
                
            elif command == 'kick' and len(parts) >= 2:
                try:
                    client_id = int(parts[1])
                    server.send_to_client(client_id, "[SERVER] You have been kicked!")
                    server.disconnect_client(client_id)
                    print(f"Client #{client_id} kicked")
                except ValueError:
                    print("Invalid client ID")
                    
            elif command:
                print("Unknown command. Type 'quit' to exit.")
                
    except KeyboardInterrupt:
        print("\nInterrupted")
    
    server.stop()
    print("Server shutdown complete.")


def run_client_example():
    """
    Example: Run a simple chat client.
    """
    print("=" * 60)
    print("CHAT CLIENT EXAMPLE")
    print("=" * 60)
    
    # Create client
    client = TCPClient(host='127.0.0.1', port=5555)
    
    # Define event handlers
    def on_connected():
        print("\n>>> Connected to server!")
    
    def on_message_received(message: str):
        print(f"\n<<< {message}")
    
    def on_disconnected():
        print("\n>>> Disconnected from server!")
    
    def on_error(error: Exception):
        print(f"\n>>> Error: {error}")
    
    # Set callbacks
    client.on_connect = on_connected
    client.on_message = on_message_received
    client.on_disconnect = on_disconnected
    client.on_error = on_error
    
    # Connect to server
    print(f"\nConnecting to 127.0.0.1:5555...")
    if not client.connect():
        print("Failed to connect!")
        return
    
    # Message interface
    print("\n" + "-" * 40)
    print("Type messages to send to server")
    print("Type 'quit' to disconnect")
    print("-" * 40 + "\n")
    
    try:
        while client.is_connected:
            try:
                message = input()
            except EOFError:
                break
            
            if message.lower() == 'quit':
                break
            
            if message:
                client.send(message)
                
    except KeyboardInterrupt:
        print("\nInterrupted")
    
    client.disconnect()
    print("Client shutdown complete.")


def run_demo():
    """
    Run a quick demo with both server and client in same process.
    """
    print("=" * 60)
    print("QUICK DEMO - Server & Client in one process")
    print("=" * 60)
    
    # Create and start server
    server = TCPServer(host='127.0.0.1', port=5556)
    
    messages_received = []
    
    def server_on_message(client_id, message):
        print(f"[Server] Got from client {client_id}: {message}")
        server.send_to_client(client_id, f"Pong: {message}")
    
    server.on_message = server_on_message
    server.start()
    
    time.sleep(0.5)  # Let server start
    
    # Create and connect client
    client = TCPClient(host='127.0.0.1', port=5556)
    
    def client_on_message(message):
        print(f"[Client] Got from server: {message}")
        messages_received.append(message)
    
    client.on_message = client_on_message
    client.connect()
    
    time.sleep(0.5)  # Let connection establish
    
    # Send some messages
    print("\n--- Sending test messages ---\n")
    
    for i in range(3):
        msg = f"Hello #{i+1}"
        print(f"[Client] Sending: {msg}")
        client.send(msg)
        time.sleep(0.3)
    
    time.sleep(1)  # Wait for responses
    
    # Cleanup
    print("\n--- Demo complete ---")
    print(f"Messages received by client: {len(messages_received)}")
    
    client.disconnect()
    server.stop()


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == '__main__':
    import sys
    
    print("""
╔══════════════════════════════════════════════════════════════╗
║            TCP SOCKET COMMUNICATION MODULE                  ║
╠══════════════════════════════════════════════════════════════╣
║  Usage:                                                      ║
║    python network.py server  - Start as server               ║
║    python network.py client  - Start as client               ║
║    python network.py demo    - Run quick demo                ║
╚══════════════════════════════════════════════════════════════╝
""")
    
    if len(sys.argv) < 2:
        print("Please specify a mode: server, client, or demo")
        print("\nExample:")
        print("  Terminal 1: python network.py server")
        print("  Terminal 2: python network.py client")
        sys.exit(1)
    
    mode = sys.argv[1].lower()
    
    if mode == 'server':
        run_server_example()
    elif mode == 'client':
        run_client_example()
    elif mode == 'demo':
        run_demo()
    else:
        print(f"Unknown mode: {mode}")
        print("Valid modes: server, client, demo")
        sys.exit(1)
