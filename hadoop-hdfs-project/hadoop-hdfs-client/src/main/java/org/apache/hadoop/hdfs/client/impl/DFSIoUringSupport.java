package org.apache.hadoop.hdfs.client.impl;

import io.netty.channel.IoEventLoop;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.SingleThreadIoEventLoop;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;

public class DFSIoUringSupport {

    private static volatile IoEventLoop ioUringEventLoop;

    public static IoEventLoop getEventLoop() {
        IoEventLoop eventLoop = ioUringEventLoop;
        if (eventLoop != null) {
            return eventLoop;
        }
        synchronized (DFSIoUringSupport.class) {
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

    private static volatile DFSIoUringHelper ioUringHelper;

    public static DFSIoUringHelper getHelper() throws ExecutionException, InterruptedException {
        DFSIoUringHelper helper = ioUringHelper;
        if (helper != null) {
            return helper;
        }
        synchronized (DFSIoUringSupport.class) {
            helper = ioUringHelper;
            if (helper != null) {
                return helper;
            }
            helper = new DFSIoUringHelper();
            ioUringHelper = helper;
        }
        return helper;
    }
}
