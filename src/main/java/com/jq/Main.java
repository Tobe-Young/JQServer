package com.jq;

import com.jq.lobby.WsServer;

import java.net.InetSocketAddress;

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    public static void main(String[] args) {
        int port = Integer.parseInt(System.getProperty("port", "8080"));
        WsServer server = new WsServer(new InetSocketAddress("0.0.0.0", port));
        server.start();
        System.out.println("WebSocket server started at ws://localhost:" + port + "/ (binary only)");
    }
}