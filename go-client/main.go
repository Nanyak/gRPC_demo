package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"
	"crypto/x509"
	"crypto/tls"
	pb "demo/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	// Connect to server
	//Load server tls
	clientCert, err := tls.LoadX509KeyPair("certs/client.crt", "certs/client.key")
	if err != nil {
		log.Fatalf("Failed to load client key pair: %v", err)
	}
	caCert, err := os.ReadFile("certs/ca.crt")
	if err != nil {
		log.Fatalf("Failed to read CA cert: %v", err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caCert)

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      caPool,
		ServerName:   "localhost", // Must match CN in server cert
	}
	//connect to mTLS
	creds := credentials.NewTLS(tlsConfig)
	conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(creds))
	// creds, err := credentials.NewClientTLSFromFile("certs/server.crt", "localhost")
	// if err != nil {
	// 	log.Fatalf("Failed to load TLS cert: %v", err)
	// }
	//Connect to server-side tls
	// conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(creds))
	//Connect to server with no tls
	// conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()
	
	client := pb.NewChatServiceClient(conn)
	
	
	
	// Start chat stream
	ctx := context.Background()
	stream, err := client.Chat(ctx)
	if err != nil {
		log.Fatalf("Failed to start chat: %v", err)
	}
	// Get username
	reader := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your username: ")
	username, _ := reader.ReadString('\n')
	username = strings.TrimSpace(username)
	
	if username == "" {
		log.Fatal("Username cannot be empty")
	}
	// Send join message
	joinMsg := &pb.ChatMessage{
		Username:  username,
		Message:   "",
		Timestamp: time.Now().Unix(),
	}
	if err := stream.Send(joinMsg); err != nil {
		log.Fatalf("Failed to join: %v", err)
	}
	
	// Goroutine to receive messages
	go func() {
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				log.Println("Server closed the connection")
				os.Exit(0)
			}
			if err != nil {
				log.Printf("Error receiving message: %v", err)
				os.Exit(1)
			}
			
			timestamp := time.Unix(msg.Timestamp, 0).Format("15:04:05")
			fmt.Printf("[%s] %s: %s\n", timestamp, msg.Username, msg.Message)
		}
	}()
	
	// Send messages
	fmt.Println("\n=== Chat Room ===")
	fmt.Println("Type your messages (or 'quit' to exit):")
	
	for {
		text, _ := reader.ReadString('\n')
		text = strings.TrimSpace(text)
		
		if text == "" {
			continue
		}
		
		if text == "quit" || text == "exit" {
			fmt.Println("Leaving chat...")
			stream.CloseSend()
			time.Sleep(time.Second)
			os.Exit(0)
		}
		
		msg := &pb.ChatMessage{
			Username:  username,
			Message:   text,
			Timestamp: time.Now().Unix(),
		}
		
		if err := stream.Send(msg); err != nil {
			log.Printf("Failed to send message: %v", err)
			break
		}
	}
}