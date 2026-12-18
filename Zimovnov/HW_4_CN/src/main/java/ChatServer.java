import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;

import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class ChatServer {

    private static final int PORT = 8080;
    private static final int MAX_MESSAGE_HISTORY = 50;
    private static final int MAX_USERS = 100;

    public static void main(String[] args) throws Exception {
        EventLoopGroup bossGroup = new NioEventLoopGroup(1);
        EventLoopGroup workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .handler(new LoggingHandler(LogLevel.INFO))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ChannelPipeline pipeline = ch.pipeline();
                            pipeline.addLast(new HttpServerCodec());
                            pipeline.addLast(new HttpObjectAggregator(65536));
                            pipeline.addLast(new WebSocketServerProtocolHandler("/"));
                            pipeline.addLast(new ChatServerHandler());
                        }
                    })
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.SO_KEEPALIVE, true);

            ChannelFuture f = b.bind(PORT).sync();
            System.out.println("WebSocket Chat Server started on port " + PORT);
            f.channel().closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }

    private static class ChatServerHandler extends SimpleChannelInboundHandler<TextWebSocketFrame> {

        // Thread-safe collections for connected channels and message history
        private static final ConcurrentHashMap<ChannelId, Channel> channels = new ConcurrentHashMap<>();
        private static final List<String> messageHistory = Collections.synchronizedList(new LinkedList<>());

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
            // Check if we've reached maximum users
            if (channels.size() >= MAX_USERS) {
                ctx.channel().writeAndFlush(new TextWebSocketFrame("ERROR: Server is full. Maximum users reached."));
                ctx.close();
                return;
            }

            // Add new channel
            channels.put(ctx.channel().id(), ctx.channel());
            System.out.println("Client connected: " + ctx.channel().id());

            // Send message history to new client
            if (!messageHistory.isEmpty()) {
                ctx.channel().writeAndFlush(new TextWebSocketFrame(String.join("\n", messageHistory)));
            }
        }

        @Override
        public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
            // Remove channel
            channels.remove(ctx.channel().id());
            System.out.println("Client disconnected: " + ctx.channel().id());
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, TextWebSocketFrame frame) throws Exception {
            String message = frame.text();
            System.out.println("Received message: " + message);

            // Add message to history (with FIFO eviction if needed)
            synchronized (messageHistory) {
                messageHistory.add(message);
                if (messageHistory.size() > MAX_MESSAGE_HISTORY) {
                    messageHistory.remove(0);
                }
            }

            // Broadcast message to all connected clients
            TextWebSocketFrame broadcastFrame = new TextWebSocketFrame(message);
            for (Channel channel : channels.values()) {
                if (channel.isActive()) {
                    channel.writeAndFlush(broadcastFrame.copy());
                }
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
            System.out.println("Exception occurred: " + cause.getMessage());
            ctx.close();
        }
    }
}
