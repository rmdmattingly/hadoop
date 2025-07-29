package org.apache.hadoop.hdfs.client.impl;

import io.netty.channel.IoEventLoop;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.SingleThreadIoEventLoop;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.apache.hadoop.hdfs.client.impl.metrics.DFSIoUringHandle;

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

    private static volatile DFSIoUringHandle ioUringHandle;

    public static DFSIoUringHandle getHandle() throws ExecutionException, InterruptedException {
        DFSIoUringHandle handle = ioUringHandle;
        if (handle != null) {
            return handle;
        }
        synchronized (DFSIoUringSupport.class) {
            handle = ioUringHandle;
            if (handle != null) {
                return handle;
            }
            handle = new DFSIoUringHandle();
            ioUringHandle = handle;
        }
        return handle;
    }
}
