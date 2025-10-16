package com.example.chat;

import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import java.io.File;
import java.net.InetSocketAddress;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.text.SimpleDateFormat;
import java.util.Date;

public class ChatClient {
    private final ManagedChannel channel;
    private final ChatServiceGrpc.ChatServiceStub asyncStub;
    private StreamObserver<ChatMessage> requestObserver;
    private final CountDownLatch finishLatch = new CountDownLatch(1);
    private String username;

    public ChatClient(String host, int port) throws Exception {
        // Load client certificate and CA
        File clientCert = new File("certs/client.crt");
        File clientKey = new File("certs/client.key");
        File caCert = new File("certs/ca.crt");

        // Build SSL Context for mutual TLS
        SslContext sslContext = GrpcSslContexts.forClient()
                .keyManager(clientCert, clientKey)     // Client cert and key
                .trustManager(caCert)                  // CA to verify server
                .build();

        this.channel = NettyChannelBuilder.forAddress(
                        new InetSocketAddress("127.0.0.1", port))
                .sslContext(sslContext)
                .overrideAuthority("localhost")
                .build();

        this.asyncStub = ChatServiceGrpc.newStub(channel);
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    public void startChat(String username) {
        this.username = username;

        // Response observer to receive messages from server
        StreamObserver<ChatMessage> responseObserver = new StreamObserver<ChatMessage>() {
            @Override
            public void onNext(ChatMessage message) {
                SimpleDateFormat sdf = new SimpleDateFormat("HH:mm:ss");
                String time = sdf.format(new Date(message.getTimestamp() * 1000));
                System.out.println("[" + time + "] " + message.getUsername() + ": " + message.getMessage());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Chat error: " + t.getMessage());
                t.printStackTrace();  // Added for better debugging
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Server closed the connection");
                finishLatch.countDown();
            }
        };

        // Request observer to send messages to server
        requestObserver = asyncStub.chat(responseObserver);

        try {
            // Send join message
            ChatMessage joinMsg = ChatMessage.newBuilder()
                    .setUsername(username)
                    .setMessage("")
                    .setTimestamp(System.currentTimeMillis() / 1000)
                    .build();
            requestObserver.onNext(joinMsg);

            System.out.println("\n=== Chat Room ===");
            System.out.println("Type your messages (or 'quit' to exit):");

            // Read messages from console and send to server
            Scanner scanner = new Scanner(System.in);
            while (scanner.hasNextLine()) {
                String text = scanner.nextLine().trim();

                if (text.isEmpty()) {
                    continue;
                }

                if (text.equalsIgnoreCase("quit") || text.equalsIgnoreCase("exit")) {
                    System.out.println("Leaving chat...");
                    break;
                }

                ChatMessage message = ChatMessage.newBuilder()
                        .setUsername(username)
                        .setMessage(text)
                        .setTimestamp(System.currentTimeMillis() / 1000)
                        .build();

                requestObserver.onNext(message);
            }

            scanner.close();
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            requestObserver.onCompleted();

            try {
                finishLatch.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);
        System.out.print("Enter your username: ");
        String username = scanner.nextLine().trim();

        if (username.isEmpty()) {
            System.err.println("Username cannot be empty");
            System.exit(1);
        }

        ChatClient client;
        try {
            client = new ChatClient("localhost", 50051);
        } catch (Exception e) {
            System.err.println("Failed to initialize client: " + e.getMessage());
            e.printStackTrace();
            return;
        }

        try {
            client.startChat(username);
        } finally {
            try {
                client.shutdown();
            } catch (InterruptedException e) {
                System.err.println("Error shutting down: " + e.getMessage());
            }
        }
    }
}