package org.example;

import org.json.JSONObject;

import javax.websocket.ClientEndpoint;
import javax.websocket.ContainerProvider;
import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnMessage;
import javax.websocket.OnOpen;
import javax.websocket.Session;
import javax.websocket.WebSocketContainer;
import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@ClientEndpoint // Это аннотация для клиента
public class SimpleWebSocketClient { // Переименовал, чтобы не путать

    private static CountDownLatch latch;
    private Session session;
    private TransactionProducer dlvr;

    @OnOpen
    public void onOpen(Session session) {
        this.session = session;
        System.out.println("WebSocket opened: " + session.getId());
    }

    @OnMessage
    public void onMessage(String message) {
        System.out.println("Received message: " + message);
        String type = "";
        String data = "";
        String transnaction_id = "";
        dlvr = new TransactionProducer();
        try {
            JSONObject jsonMessage = new JSONObject(message);
            type = jsonMessage.getString("type");
            data = jsonMessage.getString("data");

            System.out.println("  Message Type: " + type);
            if ("transactions-update".equals(type)) {
                JSONObject value = new JSONObject(jsonMessage.getString("data"));
                transnaction_id = value.getString("transactionId");
                System.out.println("  Deliveries data received: " + data.substring(0, Math.min(data.length(), 200)) + "...");
                System.out.println(transnaction_id);
                dlvr.send(transnaction_id, data, type);
           } else if ("connection-status".equals(type)) {
                System.out.println("  Initial connection status: " + data);
            }
        } catch (Exception e) {
            System.err.println("Error parsing message: " + e.getMessage() + " - Message: " + message);
        }
    }

    @OnError
    public void onError(Session session, Throwable throwable) {
        System.err.println("WebSocket error for session " + session.getId() + ": " + throwable.getMessage());
        throwable.printStackTrace();
    }

    public static void main(String[] args) {
        latch = new CountDownLatch(1);
        WebSocketContainer container = ContainerProvider.getWebSocketContainer();
        String uri = "ws://host.docker.internal:6060/ws-updates";//"ws://localhost:8090/ws-updates";
        try {
            container.connectToServer(SimpleWebSocketClient.class, URI.create(uri));
            System.out.println("Connected to WebSocket server: " + uri);
            //latch.await(5, TimeUnit.MINUTES);
            while (true) {
                Thread.sleep(100); // Задержка для снижения нагрузки на процессор
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
