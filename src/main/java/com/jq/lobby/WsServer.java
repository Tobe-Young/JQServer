package com.jq.lobby;
import com.google.protobuf.MessageLite;
import com.jq.proto.*;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
public class WsServer extends WebSocketServer{
    // 会话 & 房间
    private final Map<WebSocket, SessionInfo> sessions = new ConcurrentHashMap<WebSocket, SessionInfo>();
    private final Map<Integer, Room> rooms = new ConcurrentHashMap<Integer, Room>();

    public WsServer(InetSocketAddress address) { super(address); }

    @Override public void onOpen(WebSocket conn, ClientHandshake handshake) {
        sessions.put(conn, new SessionInfo(conn));
        // 新协议不主动发欢迎包；等待 MSG_AUTH
    }

    @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        SessionInfo s = sessions.remove(conn);
        if (s != null) leaveCurrentRoom(s, true);
    }

    @Override public void onMessage(WebSocket conn, String message) { /* ignore text frames */ }

    @Override public void onMessage(WebSocket conn, ByteBuffer data) {
        data.order(ByteOrder.LITTLE_ENDIAN);
        if (data.remaining() < 6) return;
        int msgId = Short.toUnsignedInt(data.getShort());
        int len = data.getInt();
        if (len < 0 || data.remaining() < len) return;
        byte[] payload = new byte[len];
        data.get(payload);

        SessionInfo s = sessions.get(conn);
        if (s == null) return;

        try {
            switch (msgId) {
                case MsgId.MSG_AUTH_VALUE:
                    handleAuth(s, Auth.parseFrom(payload));
                    break;
                case MsgId.MSG_JOIN_ROOM_VALUE:
                    handleJoinRoom(s, JoinRoom.parseFrom(payload));
                    break;
                case MsgId.MSG_LEAVE_ROOM_VALUE:
                    handleLeaveRoom(s, LeaveRoom.parseFrom(payload));
                    break;
                case MsgId.MSG_PLAYER_INFO_VALUE:
                    handlePlayerInfo(s, PlayerInfo.parseFrom(payload));
                    break;
                case MsgId.MSG_TRANSFORM_VALUE:
                    handleTransform(s, TransformUpdate.parseFrom(payload));
                    break;
                case MsgId.MSG_BULK_TRANSFORMS_VALUE:
                    handleBulkTransforms(s, BulkTransformUpdate.parseFrom(payload));
                    break;
                case MsgId.MSG_PING_VALUE:
                    handlePing(s, Ping.parseFrom(payload));
                    break;
                // 客户端不应主动发 SNAPSHOT/ACK/ERROR/PONG，忽略
                default:
                    break;
            }
        } catch (Exception e) {
            sendError(conn, 400, "Bad payload: " + e.getMessage());
        }
    }

    @Override public void onError(WebSocket conn, Exception ex) {
        if (conn != null) conn.close(1011, "server error");
        ex.printStackTrace();
    }

    @Override public void onStart() {
        setConnectionLostTimeout(30); // ping/pong keepalive（底层）
        System.out.println("Server started; using little-endian frame header");
    }

    // ===== Handlers =====
    private void handleAuth(SessionInfo s, Auth msg) {
        s.playerId = msg.getPlayerId();
        s.token = msg.getToken();
        sendAck(s.conn, 0, "ok");
    }

    private void handleJoinRoom(SessionInfo s, JoinRoom msg) {
        int rid = msg.getRoomId();
        Room room = rooms.get(rid);
        if (room == null) { room = new Room(rid); rooms.put(rid, room); }

        // 先离开旧房间
        leaveCurrentRoom(s, false);

        // 会话信息 & 房间成员
        s.roomId = rid;
        if (msg.hasInfo()) {
            s.displayName = msg.getInfo().getDisplayName();
            s.avatar = msg.getInfo().getAvatar();
            s.playerId = msg.getInfo().getPlayerId();
            room.players.put(s.playerId, msg.getInfo());
        } else if (!room.players.containsKey(s.playerId)) {
            room.players.put(s.playerId, PlayerInfo.newBuilder().setPlayerId(s.playerId).build());
        }
        room.members.add(s);

        // 广播玩家信息给其他人
        broadcastExcept(room, s.conn, MsgId.MSG_PLAYER_INFO_VALUE, room.players.get(s.playerId));

        // 补发房间快照给新加入者
        RoomSnapshot.Builder snap = RoomSnapshot.newBuilder().setRoomId(rid);
        for (PlayerInfo pi : room.players.values()) snap.addPlayers(pi);
        for (TransformUpdate tu : room.lastTransforms.values()) snap.addTransforms(tu);
        send(s.conn, MsgId.MSG_ROOM_SNAPSHOT_VALUE, snap.build());

        sendAck(s.conn, 0, "joined");
    }

    private void handleLeaveRoom(SessionInfo s, LeaveRoom msg) {
        leaveCurrentRoom(s, true);
    }

    private void handlePlayerInfo(SessionInfo s, PlayerInfo info) {
        s.displayName = info.getDisplayName();
        s.avatar = info.getAvatar();
        Room room = currentRoom(s);
        if (room == null) return;
        room.players.put(info.getPlayerId(), info);
        broadcastExcept(room, s.conn, MsgId.MSG_PLAYER_INFO_VALUE, info);
    }

    private void handleTransform(SessionInfo s, TransformUpdate tu) {
        Room room = currentRoom(s);
        if (room == null || s.roomId == null || tu.getRoomId() != s.roomId.intValue()) return;
        room.lastTransforms.put(tu.getPlayerId(), tu);
        broadcastExcept(room, s.conn, MsgId.MSG_TRANSFORM_VALUE, tu);
    }

    private void handleBulkTransforms(SessionInfo s, BulkTransformUpdate bulk) {
        Room room = currentRoom(s);
        if (room == null || s.roomId == null || bulk.getRoomId() != s.roomId.intValue()) return;
        for (TransformUpdate tu : bulk.getUpdatesList()) {
            room.lastTransforms.put(tu.getPlayerId(), tu);
        }
        broadcastExcept(room, s.conn, MsgId.MSG_BULK_TRANSFORMS_VALUE, bulk);
    }

    private void handlePing(SessionInfo s, Ping ping) {
        double serverTime = System.currentTimeMillis() / 1000.0;
        Pong pong = Pong.newBuilder().setNonce(ping.getNonce()).setServerTime(serverTime).build();
        send(s.conn, MsgId.MSG_PONG_VALUE, pong);
    }

    // ===== Helpers =====
    private Room currentRoom(SessionInfo s) { return s.roomId == null ? null : rooms.get(s.roomId); }

    private void leaveCurrentRoom(SessionInfo s, boolean broadcast) {
        if (s.roomId == null) return;
        Room room = rooms.get(s.roomId);
        if (room != null) {
            room.members.remove(s);
            if (broadcast) {
                LeaveRoom lr = LeaveRoom.newBuilder().setRoomId(room.id).setPlayerId(s.playerId).build();
                broadcastExcept(room, s.conn, MsgId.MSG_LEAVE_ROOM_VALUE, lr);
            }
            if (room.members.isEmpty()) rooms.remove(room.id);
        }
        s.roomId = null;
    }

    private void broadcastExcept(Room room, WebSocket except, int msgId, MessageLite msg) {
        byte[] frame = frame(msgId, msg.toByteArray());
        for (SessionInfo m : room.members) {
            if (m.conn != except && m.conn.isOpen()) m.conn.send(frame);
        }
    }

    private void send(WebSocket conn, int msgId, MessageLite msg) {
        if (conn != null && conn.isOpen()) conn.send(frame(msgId, msg.toByteArray()));
    }

    private void sendAck(WebSocket conn, int code, String text) {
        Ack ack = Ack.newBuilder().setCode(code).setMessage(text == null ? "" : text).build();
        send(conn, MsgId.MSG_ACK_VALUE, ack);
    }

    private void sendError(WebSocket conn, int code, String text) {
        com.jq.proto.Error err = com.jq.proto.Error.newBuilder().setCode(code).setMessage(text == null ? "" : text).build();
        send(conn, MsgId.MSG_ERROR_VALUE, err);
    }

    private static byte[] frame(int msgId, byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(6 + payload.length).order(ByteOrder.LITTLE_ENDIAN);
        buf.putShort((short) msgId);
        buf.putInt(payload.length);
        buf.put(payload);
        return buf.array();
    }

    // ===== Models =====
    private static class SessionInfo {
        final WebSocket conn;
        volatile Long playerId;      // int64
        volatile Integer roomId;     // int32
        volatile String displayName; // string
        volatile String avatar;      // string
        volatile String token;       // 鉴权令牌（未校验示例）
        SessionInfo(WebSocket conn) { this.conn = conn; }
    }

    private static class Room {
        final int id;
        final Set<SessionInfo> members = ConcurrentHashMap.newKeySet();
        final Map<Long, PlayerInfo> players = new ConcurrentHashMap<Long, PlayerInfo>();
        final Map<Long, TransformUpdate> lastTransforms = new ConcurrentHashMap<Long, TransformUpdate>();
        Room(int id) { this.id = id; }
    }
}
