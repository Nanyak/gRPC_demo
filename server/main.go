package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"
	"context"
	"crypto/x509"
	"crypto/tls"
	"os"
	pb "demo/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

type chatServer struct {
	pb.UnimplementedChatServiceServer
	clients map[string]chan *pb.ChatMessage
	mu      sync.RWMutex
}

func newChatServer() *chatServer {
	return &chatServer{
		clients: make(map[string]chan *pb.ChatMessage),
	}
}
func peerFromContext(ctx context.Context) (*peer.Peer, bool) {
	p, ok := peer.FromContext(ctx)
	return p, ok
}
func (s *chatServer) JoinChat(ctx context.Context, req *pb.JoinRequest) (*pb.JoinResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if _, exists := s.clients[req.Username]; exists {
		return &pb.JoinResponse{
			Success: false,
			Message: "Username already taken",
		}, nil
	}
	
	log.Printf("User %s joined the chat", req.Username)
	return &pb.JoinResponse{
		Success: true,
		Message: "Successfully joined the chat",
	}, nil
}

func (s *chatServer) Chat(stream pb.ChatService_ChatServer) error {
	// Step 1: Extract TLS info from connection
	p, ok := peer.FromContext(stream.Context())
	if !ok {
		return fmt.Errorf("failed to get peer info")
	}

	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return fmt.Errorf("connection is not using TLS")
	}

	// Verify certificate chain
	if len(tlsInfo.State.VerifiedChains) == 0 {
		return fmt.Errorf("client certificate not verified by CA")
	}

	clientCert := tlsInfo.State.VerifiedChains[0][0]
	log.Printf("Verified client certificate CN=%s, Issuer=%s",
		clientCert.Subject.CommonName, clientCert.Issuer.CommonName)
	msgChan := make(chan *pb.ChatMessage, 100)
	var username string
	
	// Goroutine to receive messages from client
	go func() {
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				log.Printf("Error receiving message: %v", err)
				return
			}
			
			if username == "" {
				username = msg.Username
				s.mu.Lock()
				s.clients[username] = msgChan
				s.mu.Unlock()
				
				// Broadcast join message
				joinMsg := &pb.ChatMessage{
					Username:  "System",
					Message:   fmt.Sprintf("%s joined the chat", username),
					Timestamp: time.Now().Unix(),
				}
				s.broadcast(joinMsg, "")
			} else {
				// Broadcast message to all clients
				msg.Timestamp = time.Now().Unix()
				log.Printf("Received message from %s: %s", username, msg.Message)
				s.broadcast(msg, username)
			}
		}
	}()
	
	// Send messages to client
	for msg := range msgChan {
		if err := stream.Send(msg); err != nil {
			log.Printf("Error sending message to %s: %v", username, err)
			break
		}
	}
	
	// Cleanup on disconnect
	if username != "" {
		s.mu.Lock()
		delete(s.clients, username)
		close(msgChan)
		s.mu.Unlock()
		
		leaveMsg := &pb.ChatMessage{
			Username:  "System",
			Message:   fmt.Sprintf("%s left the chat", username),
			Timestamp: time.Now().Unix(),
		}
		s.broadcast(leaveMsg, "")
		log.Printf("User %s left the chat", username)
	}
	
	return nil
}

func (s *chatServer) broadcast(msg *pb.ChatMessage, sender string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	for username, ch := range s.clients {
		// Don't send message back to sender (optional)
		// if username == sender {
		// 	continue
		// }
		
		select {
		case ch <- msg:
		default:
			log.Printf("Failed to send message to %s (channel full)", username)
		}
	}
}

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	//Load TLS certificate
	serverCert, err := tls.LoadX509KeyPair("certs/server.crt", "certs/server.key")
	if err != nil {
        log.Fatalf("Failed to load TLS credentials: %v", err)
    }
	caCert, err := os.ReadFile("certs/ca.crt")
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caCert)
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	creds := credentials.NewTLS(tlsConfig)
	//Create server with tls
	grpcServer := grpc.NewServer(grpc.Creds(creds))
	//Create server with no tls
	// serverCert, err := credentials.NewServerTLSFromFile("certs/server.crt", "certs/server.key")
	// grpcServer := grpc.NewServer()
	pb.RegisterChatServiceServer(grpcServer, newChatServer())
	
	log.Println("gRPC Chat Server is running on port 50051...")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}