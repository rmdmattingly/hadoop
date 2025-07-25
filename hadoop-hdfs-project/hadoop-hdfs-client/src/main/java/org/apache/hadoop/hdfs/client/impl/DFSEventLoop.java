package org.apache.hadoop.hdfs.client.impl;

import io.netty.channel.IoEventLoop;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.SingleThreadIoEventLoop;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.util.concurrent.ThreadFactory;

public class DFSEventLoop {

    private static volatile IoEventLoop ioUringEventLoop;

    public static IoEventLoop getEventLoop() {
        IoEventLoop eventLoop = ioUringEventLoop;
        if (eventLoop != null) {
            return eventLoop;
        }
        synchronized (DFSEventLoop.class) {
            eventLoop = ioUringEventLoop;
            if (eventLoop != null) {
                return eventLoop;
            }
            IoHandlerFactory handlerFactory = IoUringIoHandler.newFactory();
            ThreadFactory eventLoopThreadFactory = new DefaultThreadFactory(
                    "DFSClient-IoUringEventLoop",
                    true,
                    Thread.NORM_PRIORITY
            );
            eventLoop = new SingleThreadIoEventLoop(null, eventLoopThreadFactory, handlerFactory);
            ioUringEventLoop = eventLoop;
        }
        return eventLoop;
    }
}
