package org.example.service;

import org.springframework.stereotype.Service;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;

@Service
public class WebSocketNotificationService extends TextWebSocketHandler {
    private final Set<WebSocketSession> sessions = new CopyOnWriteArraySet<>();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        sessions.add(session);
        System.out.println("WebSocket connected: " + session.getId() + " - Total sessions: " + sessions.size());
        sendJsonUpdate(session, "connection-status", "Connected to updates stream!");
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        sessions.remove(session);
        System.out.println("WebSocket disconnected: " + session.getId() + " - Total sessions: " + sessions.size());
    }

public void sendToAllClients(String eventType, String jsonData) {
    ObjectNode rootNode = objectMapper.createObjectNode();
    rootNode.put("type", eventType);
    rootNode.put("data", jsonData);

    String messagePayload;
    messagePayload = objectMapper.writeValueAsString(rootNode);

    TextMessage message = new TextMessage(messagePayload);
    for (WebSocketSession session : sessions) {
        if (session.isOpen()) {
            try {
                session.sendMessage(message);
            } catch (IOException e) {
                System.err.println("Error sending message to WebSocket session " + session.getId() + ": " + e.getMessage());
            }
        }
    }
}

    private void sendJsonUpdate(WebSocketSession session, String eventType, String messageContent) throws IOException {
        ObjectNode rootNode = objectMapper.createObjectNode();
        rootNode.put("type", eventType);
        rootNode.put("data", messageContent);
        if (session.isOpen()) {
            session.sendMessage(new TextMessage(objectMapper.writeValueAsString(rootNode)));
        }
    }
}
